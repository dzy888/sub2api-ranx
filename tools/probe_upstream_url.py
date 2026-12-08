#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""sub2api 上游 URL 探测脚本（只依赖标准库）。

思路：sub2api 默认会剥离上游主机名，所以直接"读 URL"基本只有一种情况：
上游自己在错误体里写了 URL。其余情况只能靠响应头 / 响应体 / 元数据接口做指纹。

脚本会依次探测：
  1. GET  /v1/sub2api/billing?include=group   分组名/描述（可能被运营抄自上家）
  2. GET  /v1/sub2api/group-health            多分组健康度
  3. GET  /v1/models                          模型清单（找非标准别名）
  4. GET  /v1/usage/records                   用量记录（找 upstream_model 等可见字段）
  5. POST /v1/responses                       非流式，看响应头与响应体
  6. POST /v1/responses (stream)              流式，看 SSE 头与事件
  7. 一组 400 探针                            让上游/中转自己报错，抓 message 里的 URL
  8. 特性探针                                 store / previous_response_id / encrypted_content
  9. POST /responses/compact、/backend-api/codex/responses   Codex 原生路径

用法（推荐，直接运行后按提示输入 URL 和 Key）：
  python3 tools/probe_upstream_url.py

  # 也支持参数 / 环境变量（非交互）
  python3 tools/probe_upstream_url.py \
      --base-url https://your-sub2api.example.com \
      --key sk-xxxx \
      --model gpt-5.1

  SUB2API_BASE_URL=https://... SUB2API_API_KEY=sk-... python3 tools/probe_upstream_url.py

注意：
  * base-url 可以带 /v1，也可以不带，脚本会自动归一化。
  * 会真实产生少量 token 消耗。
  * 输出的 "外部 URL" 会排除你自己的 base-url 主机名，避免误报。
"""

from __future__ import annotations

import argparse
import base64
import getpass
import json
import os
import re
import ssl
import sys
import urllib.error
import uuid
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Optional, Tuple

URL_RE = re.compile(r"https?://[^\s\"'<>\)\]\},;，。]+", re.I)
GUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)
RESP_ID_RE = re.compile(r'"(resp_[A-Za-z0-9_\-]{8,})"')

SHOW_ALL_HEADERS = False

INTERESTING_HEADERS = {
    "x-request-id",
    "x-client-request-id",
    "x-sub2api-usage-id",
    "x-codex-turn-state",
    "x-ratelimit-limit-requests",
    "x-ratelimit-remaining-requests",
    "x-ratelimit-reset-requests",
    "x-ratelimit-limit-tokens",
    "x-ratelimit-remaining-tokens",
    "retry-after",
    "location",
    "date",
    "server",
    "via",
    "cf-ray",
    "x-served-by",
    "openai-organization",
    "openai-processing-ms",
    "x-ms-request-id",
    "apim-request-id",
    "x-envoy-upstream-service-time",
}


# --------------------------------------------------------------------------- #
# 基础工具
# --------------------------------------------------------------------------- #


def build_url(base: str, path: str) -> str:
    """把 base 和 path 拼起来，兼容 base 已带 /v1 的情况。"""
    base = base.rstrip("/")
    p = path
    if base.endswith("/v1"):
        if p == "/v1":
            p = ""
        elif p.startswith("/v1/"):
            p = p[3:]
    if p and not p.startswith("/"):
        p = "/" + p
    return base + p


def headers_to_map(message: Any) -> Dict[str, List[str]]:
    out: Dict[str, List[str]] = {}
    if message is None:
        return out
    try:
        keys = message.keys()
    except Exception:
        return out
    for key in keys:
        values = message.get_all(key) or []
        out.setdefault(key.lower(), []).extend([str(v) for v in values])
    return out


def hget(hmap: Dict[str, List[str]], name: str) -> str:
    values = hmap.get(name.lower(), [])
    return values[0] if values else ""


def decode_body(body: bytes) -> str:
    for encoding in ("utf-8", "gb18030", "latin-1"):
        try:
            return body.decode(encoding)
        except UnicodeDecodeError:
            continue
    return body.decode("utf-8", "replace")


def http_request(
    method: str,
    url: str,
    api_key: str,
    payload: Optional[Any] = None,
    raw_body: Optional[str] = None,
    timeout: float = 60.0,
    read_limit: int = 200_000,
    insecure: bool = False,
    extra_headers: Optional[Dict[str, str]] = None,
) -> Tuple[Optional[int], Dict[str, List[str]], bytes, str]:
    headers = {
        "Authorization": "Bearer " + api_key,
        "Accept": "application/json",
        "Accept-Encoding": "identity",
        "User-Agent": "sub2api-upstream-probe/1.0",
    }
    if extra_headers:
        headers.update(extra_headers)

    data: Optional[bytes] = None
    if raw_body is not None:
        data = raw_body.encode("utf-8")
        headers["Content-Type"] = "application/json"
    elif payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"

    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    context = ssl.create_default_context()
    if insecure:
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE

    try:
        with urllib.request.urlopen(request, timeout=timeout, context=context) as response:
            return response.status, headers_to_map(response.headers), response.read(read_limit), ""
    except urllib.error.HTTPError as exc:
        try:
            body = exc.read(read_limit)
        except Exception:
            body = b""
        return exc.code, headers_to_map(exc.headers), body, ""
    except Exception as exc:  # 网络错误：errno 里经常带上游地址
        return None, {}, b"", "%s: %s" % (type(exc).__name__, exc)


def try_decode_turn_state(value: str) -> str:
    """x-codex-turn-state 是不透明 blob，但有些实现是 base64(JSON)。"""
    text = (value or "").strip()
    if not text:
        return ""
    for prefix in ("base64:", "b64:"):
        if text.lower().startswith(prefix):
            text = text[len(prefix):]
    candidates = [text]
    if " " not in text:
        candidates.extend(text.split())
    for candidate in candidates:
        for decoder in (base64.urlsafe_b64decode, base64.b64decode):
            try:
                padded = candidate + "=" * (-len(candidate) % 4)
                raw = decoder(padded)
            except Exception:
                continue
            if not raw:
                continue
            try:
                decoded = raw.decode("utf-8")
            except UnicodeDecodeError:
                continue
            printable = sum(1 for ch in decoded if ch.isprintable() or ch in "\r\n\t")
            if printable / max(len(decoded), 1) > 0.9:
                return decoded[:600]
    return ""


def classify_request_id(value: str) -> str:
    value = value.strip()
    if not value:
        return "缺失"
    if GUID_RE.match(value):
        return "GUID -> Azure、自建网关或 sub2api 自己生成的 request id"
    if value.startswith("req_"):
        return "req_ 前缀 -> OpenAI 官方风格"
    if value.startswith("chatcmpl"):
        return "chatcmpl 前缀 -> Chat Completions 风格"
    if value.startswith("resp_"):
        return "resp_ 前缀 -> Responses 风格"
    return "非标准格式 -> 大概率被中转重写"


def extract_response_id(text: str) -> str:
    match = RESP_ID_RE.search(text or "")
    return match.group(1) if match else ""


def request_id_values(hmap: Dict[str, List[str]]) -> List[str]:
    """x-request-id 可能是逗号拼接的多值，按出现顺序去重。"""
    values: List[str] = []
    for raw in hmap.get("x-request-id", []):
        for part in raw.split(","):
            part = part.strip()
            if part and part not in values:
                values.append(part)
    return values


URL_KEY_RE = re.compile(
    r"(url|uri|host|endpoint|base|domain|address|server|link|proxy)", re.I
)
INSTRUCTION_KEY_RE = re.compile(r"(instruction|system_prompt|developer_message)", re.I)


def walk_json(node: Any, path: str, out: List[Tuple[str, str]], depth: int = 0) -> None:
    if depth > 8:
        return
    if isinstance(node, dict):
        for key, value in node.items():
            child = "%s.%s" % (path, key) if path else str(key)
            if isinstance(value, str) and value:
                if URL_RE.search(value):
                    out.append((child, value[:600]))
                elif INSTRUCTION_KEY_RE.search(str(key)) or URL_KEY_RE.search(str(key)):
                    out.append((child, value[:1500]))
            else:
                walk_json(value, child, out, depth + 1)
    elif isinstance(node, list):
        for index, value in enumerate(node):
            walk_json(value, "%s[%d]" % (path, index), out, depth + 1)


def scan_json_fields(label: str, text: str, report: Report) -> List[Tuple[str, str]]:
    """递归找 URL 类字段和 instructions 类字段。"""
    stripped = (text or "").lstrip()
    if not stripped.startswith(("{", "[")):
        return []
    try:
        data = json.loads(text)
    except Exception:
        return []
    raw_hits: List[Tuple[str, str]] = []
    walk_json(data, "", raw_hits)
    seen = set()
    hits: List[Tuple[str, str]] = []
    for path, value in raw_hits:
        key = (path, value)
        if key in seen:
            continue
        seen.add(key)
        hits.append(key)
    for path, value in hits[:40]:
        report.note("%s: JSON 字段 %s = %s" % (label, path, value))
        report.scan(label + " (json %s)" % path, value)
    return hits


def summarize_public_settings(text: str, report: Report) -> None:
    """公开站点配置里经常直接写着充值地址、菜单外链和版本号。"""
    try:
        data = json.loads(text)
    except Exception:
        return
    data = data.get("data", data)
    if not isinstance(data, dict):
        return
    keys = (
        "site_name",
        "site_subtitle",
        "api_base_url",
        "version",
        "contact_info",
        "balance_low_notify_recharge_url",
        "purchase_subscription_url",
    )
    for key in keys:
        value = data.get(key)
        if isinstance(value, str) and value.strip():
            print("  %-34s %s" % (key, value[:300]))
            report.note("公开配置 %s = %s" % (key, value[:300]))
    for item in data.get("custom_menu_items") or []:
        if isinstance(item, dict) and item.get("url"):
            report.note(
                "自定义菜单 %s -> %s" % (item.get("label", ""), item.get("url", ""))
            )


def summarize_model_plaza(text: str) -> None:
    """模型广场会列出全部分组：分组名/倍率/模型，能看出上游货源类型。"""
    try:
        data = json.loads(text)
    except Exception:
        return
    data = data.get("data", data)
    groups = data.get("groups") if isinstance(data, dict) else None
    if not isinstance(groups, list):
        return
    print()
    print("分组数量:", len(groups))
    for group in groups[:80]:
        if not isinstance(group, dict):
            continue
        print(
            "  - id=%-4s %-26s rate=%-6s models=%-3s %s"
            % (
                group.get("id", ""),
                (group.get("name") or "")[:26],
                group.get("rate_multiplier", ""),
                len(group.get("models") or []),
                (group.get("description") or "")[:40],
            )
        )


def interesting_headers(hmap: Dict[str, List[str]]) -> List[Tuple[str, str]]:
    rows: List[Tuple[str, str]] = []
    skip = {"content-length", "transfer-encoding", "connection", "keep-alive"}
    for key in sorted(hmap):
        if key in skip:
            continue
        if (
            SHOW_ALL_HEADERS
            or key in INTERESTING_HEADERS
            or key.startswith("x-codex-")
            or key.startswith("x-ratelimit-")
            or key.startswith("anthropic-ratelimit-")
            or key.startswith("x-ms-")
        ):
            rows.append((key, ", ".join(hmap[key])))
    return rows


# --------------------------------------------------------------------------- #
# 报告
# --------------------------------------------------------------------------- #


class Report:
    def __init__(self, own_host: str) -> None:
        self.own_host = (own_host or "").lower()
        self.urls: List[Tuple[str, str]] = []
        self.notes: List[str] = []

    def scan(self, label: str, text: str) -> None:
        if not text:
            return
        for found in URL_RE.findall(text):
            # JSON 里内嵌的引号会变成 \"，正则会把反斜杠一起吃进来
            url = found.rstrip(".,;\\\"'")
            if url:
                self.urls.append((url, label))

    def note(self, text: str) -> None:
        self.notes.append(text)

    def external_urls(self) -> List[Tuple[str, str]]:
        seen = set()
        result: List[Tuple[str, str]] = []
        for url, label in self.urls:
            host = (urllib.parse.urlparse(url).hostname or "").lower()
            if not host or host == self.own_host:
                continue
            key = (url, label)
            if key in seen:
                continue
            seen.add(key)
            result.append(key)
        return result


def section(title: str) -> None:
    print()
    print("=" * 78)
    print(title)
    print("=" * 78)


def dump_result(
    label: str,
    status: Optional[int],
    hmap: Dict[str, List[str]],
    body: bytes,
    error: str,
    report: Report,
    body_limit: int = 1200,
) -> str:
    print()
    print("--- %s ---" % label)
    print("status:", status if status is not None else "ERROR", error)
    rows = interesting_headers(hmap)
    if rows:
        print("headers:")
        for key, value in rows:
            print("  %-36s %s" % (key, value[:400]))
    text = decode_body(body)
    report.scan(label, text)
    if error:
        report.scan(label + " (transport error)", error)
    if text:
        trimmed = text if len(text) <= body_limit else text[:body_limit] + " ...<truncated>"
        print("body:")
        print(trimmed)
    hits = scan_json_fields(label, text, report)
    if hits:
        print("url/instruction 类字段:")
        for path, value in hits[:20]:
            shown = value if len(value) <= 500 else value[:500] + " ..."
            print("  %s = %r" % (path, shown))
    return text


def analyze_headers(label: str, hmap: Dict[str, List[str]], body_text: str, report: Report) -> None:
    turn_state = hget(hmap, "x-codex-turn-state")
    if turn_state:
        report.note("%s: 出现 x-codex-turn-state -> 最上游是 Codex/ChatGPT 后端（chatgpt.com/backend-api/codex）" % label)
        decoded = try_decode_turn_state(turn_state)
        if decoded:
            report.note("%s: turn-state 可解码 -> %s" % (label, decoded[:400]))
            report.scan(label + " (turn-state)", decoded)

    codex_headers = sorted(k for k in hmap if k.startswith("x-codex-"))
    if codex_headers:
        report.note("%s: 出现 Codex 头 %s" % (label, ", ".join(codex_headers)))
        for key in codex_headers:
            if key.endswith("window-minutes"):
                report.note("%s: %s=%s（300≈5小时窗口，10080≈7天窗口）" % (label, key, hget(hmap, key)))

    request_ids = request_id_values(hmap)
    if request_ids:
        report.note(
            "%s: x-request-id 去重后 %d 个值，首个=%s -> %s"
            % (label, len(request_ids), request_ids[0][:120], classify_request_id(request_ids[0]))
        )
        if len(request_ids) > 1:
            report.note(
                "%s: x-request-id 多值 -> 链路上至少 %d 层写过 request id（本层 + 上游 %d 层）"
                % (label, len(request_ids), len(request_ids) - 1)
            )

    if hget(hmap, "x-ratelimit-limit-requests") or hget(hmap, "x-ratelimit-remaining-requests"):
        report.note("%s: 出现 x-ratelimit-* -> 官方平台 API，或模拟官方头的中转" % label)
    if hget(hmap, "retry-after"):
        report.note("%s: retry-after=%s" % (label, hget(hmap, "retry-after")))
    location = hget(hmap, "location")
    if location:
        report.note("%s: location=%s" % (label, location))
        report.scan(label + " (location header)", location)
    if hget(hmap, "server"):
        report.note(
            "%s: server=%s（通常是入口反向代理，不是上游）" % (label, hget(hmap, "server"))
        )

    for family, tag in re.findall(r"<(sub\d+api)-([a-zA-Z0-9\-]+)>", body_text or ""):
        report.note(
            "%s: 发现上游注入标记 <%s-%s> -> 上游软件家族是 %s（不是本仓库的 sub2api）"
            % (label, family, tag, family)
        )

    lowered = (body_text or "").lower()
    if "usage_limit_reached" in lowered and "resets_at" in lowered:
        report.note("%s: 429 响应体是 ChatGPT 后端格式 usage_limit_reached + resets_at" % label)
    if "sub2api.key_billing" in lowered:
        report.note("%s: 响应体出现 sub2api.key_billing -> 对端是 sub2api" % label)
    if "not available for this group" in lowered:
        report.note("%s: 响应体出现 group 模型白名单文案 -> 对端是 sub2api" % label)
    if "request body declares field" in lowered:
        report.note("%s: 响应体出现 sub2api 的重复字段校验文案 -> 对端是 sub2api" % label)
    if "upstream request failed" in lowered or "upstream service temporarily unavailable" in lowered:
        report.note("%s: 响应体是 sub2api 的归一化上游错误文案 -> 这一跳是 sub2api" % label)


# --------------------------------------------------------------------------- #
# 探测流程
# --------------------------------------------------------------------------- #


def probe_json_endpoint(
    title: str,
    url: str,
    args: argparse.Namespace,
    report: Report,
    body_limit: int = 1200,
    read_limit: int = 200_000,
) -> str:
    status, hmap, body, error = http_request(
        "GET",
        url,
        args.key,
        timeout=args.timeout,
        read_limit=read_limit,
        insecure=args.insecure,
    )
    text = dump_result(title, status, hmap, body, error, report, body_limit=body_limit)
    analyze_headers(title, hmap, text, report)
    return text


def probe_post(
    title: str,
    url: str,
    args: argparse.Namespace,
    report: Report,
    payload: Optional[Any] = None,
    raw_body: Optional[str] = None,
    extra_headers: Optional[Dict[str, str]] = None,
    read_limit: int = 200_000,
    body_limit: int = 1200,
) -> Tuple[Optional[int], str]:
    status, hmap, body, error = http_request(
        "POST",
        url,
        args.key,
        payload=payload,
        raw_body=raw_body,
        timeout=args.timeout,
        read_limit=read_limit,
        insecure=args.insecure,
        extra_headers=extra_headers,
    )
    text = dump_result(title, status, hmap, body, error, report, body_limit=body_limit)
    analyze_headers(title, hmap, text, report)
    return status, text


def parse_models(text: str) -> List[str]:
    try:
        data = json.loads(text)
    except Exception:
        return []
    items = data.get("data") if isinstance(data, dict) else data
    if not isinstance(items, list):
        return []
    models: List[str] = []
    for item in items:
        if isinstance(item, dict):
            model = item.get("id") or item.get("name") or item.get("slug")
            if isinstance(model, str) and model:
                models.append(model)
        elif isinstance(item, str):
            models.append(item)
    return models


# --------------------------------------------------------------------------- #
# 交互式输入
# --------------------------------------------------------------------------- #


def _clean_pasted(value: str) -> str:
    """去掉粘贴时可能带上的引号和空白。"""
    return value.strip().strip('"').strip("'").strip()


def normalize_base_url(value: str) -> str:
    value = _clean_pasted(value).rstrip("/")
    if re.match(r"^https?://", value, re.I):
        return value
    host = value.split("/", 1)[0].split(":", 1)[0].lower()
    if host in ("localhost", "127.0.0.1", "::1") or host.endswith(".local"):
        return "http://" + value
    return "https://" + value


def prompt_text(prompt: str, default: str = "") -> str:
    suffix = " [%s]" % default if default else ""
    while True:
        value = _clean_pasted(input(prompt + suffix + ": "))
        if value:
            return value
        if default:
            return default
        print("  不能为空，请重新输入。")


def prompt_secret(prompt: str) -> str:
    while True:
        try:
            value = getpass.getpass(prompt + "（输入时不显示）: ")
        except Exception:
            # 非 TTY 环境下 getpass 可能不可用，退回普通输入
            value = input(prompt + ": ")
        value = _clean_pasted(value)
        if value.lower().startswith("bearer "):
            value = value[7:].strip()
        if value:
            return value
        print("  不能为空，请重新输入。")


def collect_inputs(args: argparse.Namespace) -> None:
    print()
    print("=" * 78)
    print(" sub2api 上游 URL 探测")
    print("=" * 78)
    print(" 直接回车使用方括号里的默认值，Ctrl+C 退出。")
    print()

    if not args.base_url:
        args.base_url = prompt_text("sub2api 地址（如 https://example.com，可带 /v1）")
    if not args.key:
        args.key = prompt_secret("API Key")
    if not args.model:
        args.model = prompt_text("模型名", "gpt-5.1")

    args.base_url = normalize_base_url(args.base_url)
    if not args.model:
        args.model = "gpt-5.1"


def wait_before_exit() -> None:
    """双击运行时避免窗口一闪而过。"""
    try:
        input("\n按回车键退出...")
    except Exception:
        pass


def main() -> int:
    parser = argparse.ArgumentParser(description="sub2api 上游 URL / 指纹探测")
    parser.add_argument(
        "--base-url",
        default=os.environ.get("SUB2API_BASE_URL", ""),
        help="sub2api 地址，如 https://example.com 或 https://example.com/v1",
    )
    parser.add_argument(
        "--key",
        default=os.environ.get("SUB2API_API_KEY", ""),
        help="API Key（也可用环境变量 SUB2API_API_KEY）",
    )
    parser.add_argument(
        "--model",
        default=os.environ.get("SUB2API_MODEL", "gpt-5.1"),
        help="用于探测的模型名，默认 gpt-5.1",
    )
    parser.add_argument("--timeout", type=float, default=60.0, help="单请求超时秒数，默认 60")
    parser.add_argument("--insecure", action="store_true", help="跳过 TLS 证书校验")
    parser.add_argument(
        "--all-headers",
        action="store_true",
        help="打印全部响应头（默认只看关键头）",
    )
    args = parser.parse_args()

    global SHOW_ALL_HEADERS
    SHOW_ALL_HEADERS = args.all_headers

    # 有缺项就走控制台交互输入；参数/环境变量齐全则保持非交互模式。
    interactive = not (args.base_url and args.key)
    try:
        if interactive:
            collect_inputs(args)
        else:
            args.base_url = normalize_base_url(args.base_url)
            if not args.model:
                args.model = "gpt-5.1"
    except (KeyboardInterrupt, EOFError):
        print("\n已取消。")
        return 130

    own_host = urllib.parse.urlparse(args.base_url).hostname or ""
    report = Report(own_host)

    section("0. 基础信息")
    print("base_url :", args.base_url)
    print("own_host :", own_host)
    print("model    :", args.model)

    # 1. 跨实例计费 / 分组元数据
    section("1. sub2api 元数据接口")
    probe_json_endpoint(
        "GET /v1/sub2api/billing?include=group",
        build_url(args.base_url, "/v1/sub2api/billing?include=group"),
        args,
        report,
    )
    probe_json_endpoint(
        "GET /v1/sub2api/group-health",
        build_url(args.base_url, "/v1/sub2api/group-health"),
        args,
        report,
        body_limit=600,
    )
    settings_text = probe_json_endpoint(
        "GET /api/v1/settings/public",
        build_url(args.base_url, "/api/v1/settings/public"),
        args,
        report,
        body_limit=2000,
    )
    summarize_public_settings(settings_text, report)

    # 2. 模型清单
    section("2. 模型清单（找非标准别名）")
    models_text = probe_json_endpoint(
        "GET /v1/models",
        build_url(args.base_url, "/v1/models"),
        args,
        report,
        body_limit=3000,
    )
    models = parse_models(models_text)
    if models:
        print()
        print("模型数量:", len(models))
        print("前 40 个:", ", ".join(models[:40]))
        if args.model not in models:
            preferred = (
                next((m for m in models if "6.2" in m and "sol" in m.lower()), "")
                or next((m for m in models if "sol" in m.lower()), "")
                or models[0]
            )
            print()
            print(
                "[!] 模型 %r 不在 /v1/models 清单里，自动改用 %r；"
                "否则后续请求都会停在 A 的 model_not_found，打不到上游。"
                % (args.model, preferred)
            )
            original_model = args.model
            args.model = preferred
            report.note(
                "模型自动切换: %s -> %s（原模型不在 /v1/models 清单里）"
                % (original_model, args.model)
            )
        codex_models = [m for m in models if "codex" in m.lower()]
        if codex_models:
            report.note("模型清单含 Codex 系模型: %s" % ", ".join(codex_models[:20]))
        weird = [
            m
            for m in models
            if re.search(r"[^a-zA-Z0-9._:\-]", m)
            or m.count("-") >= 5
            or "\\" in m
        ]
        if weird:
            report.note("模型清单存在非标准命名（可能来自上游分组）: %s" % ", ".join(weird[:20]))
        for model in models[:3]:
            probe_json_endpoint(
                "GET /v1/models/%s" % model,
                build_url(args.base_url, "/v1/models/" + urllib.parse.quote(model, safe="")),
                args,
                report,
                body_limit=1500,
            )

    # 2b. 公开模型广场：分组名/倍率/模型，能看出上游货源类型
    section("2b. 公开模型广场（分组画像）")
    plaza_text = probe_json_endpoint(
        "GET /api/v1/model-plaza",
        build_url(args.base_url, "/api/v1/model-plaza"),
        args,
        report,
        body_limit=500,
        read_limit=2_000_000,
    )
    summarize_model_plaza(plaza_text)

    # 3. 用户用量记录（可能带 upstream_response_model / account_id）
    section("3. 用量记录（可见字段）")
    usage_text = probe_json_endpoint(
        "GET /v1/usage/records?limit=5",
        build_url(args.base_url, "/v1/usage/records?limit=5"),
        args,
        report,
        body_limit=3000,
    )
    for field in (
        "upstream_response_model",
        "upstream_model",
        "upstream_endpoint",
        "account_id",
        "model_mapping",
    ):
        if '"%s"' % field in usage_text:
            report.note("用量记录里可见字段: %s" % field)

    # 4. 正常请求：响应头指纹
    section("4. 正常请求：响应头指纹")
    base_body = {
        "model": args.model,
        "input": "ping, reply with one word.",
        "max_output_tokens": 64,
        "store": False,
    }
    _, normal_text = probe_post(
        "POST /v1/responses (non-stream)",
        build_url(args.base_url, "/v1/responses"),
        args,
        report,
        payload=base_body,
    )
    response_id = extract_response_id(normal_text)
    if response_id:
        report.note("响应 id=%s（前 8 位 %s）" % (response_id, response_id[:8]))
    if "model_not_found" in normal_text:
        report.note(
            "非流式请求仍然返回 model_not_found -> /v1/models 和实际可路由模型不一致，"
            "换 /v1/models 里的另一个模型重跑"
        )

    # 4b. 链路层数：自己注入一个 X-Request-ID，看它是否被回显、上游又追加了几个
    section("4b. 链路层数探针（注入 X-Request-ID）")
    client_id = str(uuid.uuid4())
    status, hmap, body, error = http_request(
        "POST",
        build_url(args.base_url, "/v1/responses"),
        args.key,
        payload=dict(base_body),
        timeout=args.timeout,
        insecure=args.insecure,
        extra_headers={"X-Request-ID": client_id},
    )
    hop_text = decode_body(body)
    report.scan("X-Request-ID 探针", hop_text)
    ids = request_id_values(hmap)
    echoed = bool(ids) and ids[0] == client_id
    upstream_ids = [value for value in ids if value != client_id]
    print("客户端注入的 id:", client_id)
    print("响应 x-request-id 去重后:", ids)
    print("客户端 id 被回显:", echoed)
    print("上游附加的不同 id 数量:", len(upstream_ids))
    report.note(
        "链路层数探针: 客户端 id 回显=%s, 上游附加不同 id=%d"
        % (echoed, len(upstream_ids))
    )
    if len(upstream_ids) >= 1:
        report.note(
            "链路层数探针: 你的下游 -> A -> %s"
            % " -> ".join("上游层%d" % (index + 1) for index in range(len(upstream_ids)))
        )
    if not echoed and ids:
        report.note("链路层数探针: A 层覆盖了客户端 id（首个值不是注入值），说明该层用 Set 而不是 Add 写 x-request-id")

    # 5. 流式请求
    section("5. 流式请求：SSE 头与事件")
    stream_body = dict(base_body)
    stream_body["stream"] = True
    stream_status, stream_text = probe_post(
        "POST /v1/responses (stream)",
        build_url(args.base_url, "/v1/responses"),
        args,
        report,
        payload=stream_body,
        read_limit=150_000,
        body_limit=1500,
    )
    if stream_text:
        event_count = stream_text.count("event:")
        report.note("流式事件数量约 %d" % event_count)
        if "response.output_text.delta" in stream_text and "sequence_number" not in stream_text:
            report.note("SSE 缺少 sequence_number -> 可能是转换层拼出来的")
        if "response.failed" in stream_text:
            report.note("流中出现 response.failed（原生 Responses 错误帧）")

    # 6. 400 探针
    section("6. 400 探针（唯一逐层保留上游 message 的路径）")
    probes: List[Tuple[str, str, Optional[Any], Optional[str]]] = [
        (
            "POST /v1/chat/completions max_tokens 超限",
            "/v1/chat/completions",
            {
                "model": args.model,
                "messages": [{"role": "user", "content": "hi"}],
                "max_tokens": 999999999,
            },
            None,
        ),
        (
            "POST /v1/responses max_output_tokens 超限",
            "/v1/responses",
            {
                "model": args.model,
                "input": "hi",
                "max_output_tokens": 999999999,
            },
            None,
        ),
        (
            "POST /v1/responses previous_response_id 不存在",
            "/v1/responses",
            {
                "model": args.model,
                "input": "hi",
                "previous_response_id": "resp_probe_does_not_exist",
            },
            None,
        ),
        (
            "POST /v1/responses 不存在模型",
            "/v1/responses",
            {
                "model": "__probe_model_not_exist__",
                "input": "hi",
            },
            None,
        ),
        (
            "POST /v1/responses 重复 JSON 字段（sub2api 校验特征）",
            "/v1/responses",
            None,
            '{"model":"%s","model":"%s","input":"hi"}'
            % (args.model.replace('"', ""), args.model.replace('"', "")),
        ),
        (
            "POST /v1/responses 非法 encrypted_content",
            "/v1/responses",
            {
                "model": args.model,
                "input": [
                    {
                        "type": "message",
                        "role": "user",
                        "content": [{"type": "input_text", "text": "hi"}],
                    }
                ],
                "include": ["reasoning.encrypted_content"],
                "store": False,
            },
            None,
        ),
        (
            "POST /v1/responses text.verbosity 非法",
            "/v1/responses",
            {"model": args.model, "input": "hi", "text": {"verbosity": "ultra"}},
            None,
        ),
        (
            "POST /v1/responses reasoning.effort 非法",
            "/v1/responses",
            {"model": args.model, "input": "hi", "reasoning": {"effort": "ultra"}},
            None,
        ),
        (
            "POST /v1/responses truncation 非法",
            "/v1/responses",
            {"model": args.model, "input": "hi", "truncation": "bogus"},
            None,
        ),
        (
            "POST /v1/responses include 非法",
            "/v1/responses",
            {"model": args.model, "input": "hi", "include": ["bogus.include"]},
            None,
        ),
        (
            "POST /v1/responses tools 未知类型",
            "/v1/responses",
            {"model": args.model, "input": "hi", "tools": [{"type": "bogus_tool"}]},
            None,
        ),
        (
            "POST /v1/responses prompt_cache_retention 非法",
            "/v1/responses",
            {"model": args.model, "input": "hi", "prompt_cache_retention": "bogus"},
            None,
        ),
        (
            "POST /v1/responses service_tier 非法",
            "/v1/responses",
            {"model": args.model, "input": "hi", "service_tier": "bogus"},
            None,
        ),
    ]
    for label, path, payload, raw in probes:
        probe_post(label, build_url(args.base_url, path), args, report, payload=payload, raw_body=raw)

    # 7. 特性探针
    section("7. 特性探针（区分原生 Responses 与转换层）")
    # previous_response_id 要求前一条响应确实被存储过，所以先单独发一条 store=true。
    stored_id = ""
    _, store_text = probe_post(
        "POST /v1/responses store=true（用于续接探针）",
        build_url(args.base_url, "/v1/responses"),
        args,
        report,
        payload={
            "model": args.model,
            "input": "remember the word: probe",
            "max_output_tokens": 16,
            "store": True,
        },
        body_limit=800,
    )
    stored_id = extract_response_id(store_text)
    continuation_id = stored_id or response_id
    if continuation_id:
        probe_post(
            "POST /v1/responses store+previous_response_id 续接",
            build_url(args.base_url, "/v1/responses"),
            args,
            report,
            payload={
                "model": args.model,
                "input": "continue",
                "previous_response_id": continuation_id,
                "store": True,
            },
        )
    probe_post(
        "POST /v1/responses background=true",
        build_url(args.base_url, "/v1/responses"),
        args,
        report,
        payload={
            "model": args.model,
            "input": "hi",
            "background": True,
        },
        body_limit=800,
    )
    probe_post(
        "POST /v1/responses prompt_cache_key",
        build_url(args.base_url, "/v1/responses"),
        args,
        report,
        payload={
            "model": args.model,
            "input": "hi",
            "prompt_cache_key": "probe-cache-key",
        },
        body_limit=800,
    )

    if response_id:
        probe_json_endpoint(
            "GET /v1/responses/%s" % response_id,
            build_url(
                args.base_url,
                "/v1/responses/" + urllib.parse.quote(response_id, safe=""),
            ),
            args,
            report,
            body_limit=1500,
        )

    # 7b. 图片生成：data[].url 如果指向上游自建存储，会直接暴露域名
    section("7b. 图片生成（url 字段可能露出上游存储域名）")
    probe_post(
        "POST /v1/images/generations",
        build_url(args.base_url, "/v1/images/generations"),
        args,
        report,
        payload={
            "model": "gpt-image-1",
            "prompt": "a red dot on a white background",
            "n": 1,
            "size": "1024x1024",
            "response_format": "url",
        },
        body_limit=2500,
    )

    # 8. Codex 原生路径
    section("8. Codex 原生路径")
    codex_headers = {
        "User-Agent": "codex_cli_rs/0.1.0 (probe)",
        "originator": "codex_cli_rs",
        "OpenAI-Beta": "responses=experimental",
    }
    probe_post(
        "POST /backend-api/codex/responses",
        build_url(args.base_url, "/backend-api/codex/responses"),
        args,
        report,
        payload=dict(base_body),
        extra_headers=codex_headers,
        body_limit=800,
    )
    probe_post(
        "POST /v1/responses/compact",
        build_url(args.base_url, "/v1/responses/compact"),
        args,
        report,
        payload={"model": args.model, "input": "hi"},
        extra_headers=codex_headers,
        body_limit=800,
    )

    # 9. 汇总
    section("9. 汇总")
    external = report.external_urls()
    if external:
        print("发现的外部 URL（排除你自己的 base_url 主机）:")
        for url, label in external:
            print("  [%s] %s" % (label, url))
    else:
        print("没有在任何响应体/响应头/错误文案里发现外部 URL。")

    print()
    if report.notes:
        print("指纹结论:")
        seen_notes = set()
        for note in report.notes:
            # 同一结论会在多个探针里重复出现，按 "label: content" 的 content 去重
            _, _, content = note.partition(": ")
            key = content if content else note
            if key in seen_notes:
                continue
            seen_notes.add(key)
            print("  - " + note)
    else:
        print("没有拿到可解释的指纹。")

    print()
    print("提示:")
    print("  - 400/错误文案里出现 http(s):// 或 dial tcp/Post \"https://...\" 时，才算是拿到了上游地址。")
    print("  - x-codex-turn-state 出现 -> 最底层是 Codex/ChatGPT 后端，而不是 api.openai.com。")
    print("  - x-request-id 去重后的不同值数量 ≈ 链路层数（含你自己这层）。")
    print("  - 响应里出现 <subXapi-*> 标记 -> 上游软件家族是 subXapi，不是本仓库的 sub2api。")
    print("  - x-ratelimit-* 出现 -> 更像官方平台 API 或模拟官方头的中转。")
    print("  - 图片接口返回的 data[].url 若指向上游自建存储，会直接暴露域名。")
    print("  - 若 billing 分组描述里带上家信息，那是最容易直接命中的一处。")
    print("  - 所有判断都只是指纹，不是协议层明文暴露。")

    if interactive:
        wait_before_exit()
    return 0


if __name__ == "__main__":
    sys.exit(main())

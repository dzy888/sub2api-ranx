package service

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// openAIUpstreamSessionPoolKey 暂存本请求的会话哈希，供上游会话池收敛使用。
// 与并发闸门使用的 sessionHash 同源，保证「闸门分桶」与「出站 session_id」
// 永远是同一个桶；账号的会话数上限在解析时读取，failover 换号后不会沿用上一个
// 账号的上限。
const openAIUpstreamSessionPoolKey = "openai_upstream_session_pool"

type openAIUpstreamSessionPool struct {
	hash uint64
}

// StageOpenAIUpstreamSessionPool 记录本次请求的会话哈希（幂等）。
// 在准入阶段调用，先于 Forward/透传中的指纹解析。
func StageOpenAIUpstreamSessionPool(c *gin.Context, sessionHash string) {
	if c == nil {
		return
	}
	hash, ok := parseOpenAISessionHash(sessionHash)
	if !ok {
		c.Set(openAIUpstreamSessionPoolKey, (*openAIUpstreamSessionPool)(nil))
		return
	}
	c.Set(openAIUpstreamSessionPoolKey, &openAIUpstreamSessionPool{hash: hash})
}

func stagedOpenAIUpstreamSessionPool(c *gin.Context) *openAIUpstreamSessionPool {
	if c == nil {
		return nil
	}
	value, ok := c.Get(openAIUpstreamSessionPoolKey)
	if !ok {
		return nil
	}
	pool, _ := value.(*openAIUpstreamSessionPool)
	return pool
}

// parseOpenAISessionHash 接受 GenerateSessionHash 产出的 16 位十六进制哈希，
// 也接受任意非空标识（非十六进制时退化为 xxhash），保证桶位稳定。
func parseOpenAISessionHash(raw string) (uint64, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, false
	}
	if value, err := strconv.ParseUint(raw, 16, 64); err == nil {
		return value, true
	}
	return xxhash.Sum64String(raw), true
}

// OpenAIUpstreamSessionScope 返回会话并发闸门使用的 scope。
// 配置了并发会话数时，同一桶内的所有客户端会话共用一个闸门，上游每个会话的
// 并发上限才对得上；未配置时沿用客户端会话哈希（一对一）。
func OpenAIUpstreamSessionScope(account *Account, sessionHash string) string {
	if account == nil {
		return sessionHash
	}
	slots := account.OpenAISessionSlotCount()
	hash, ok := parseOpenAISessionHash(sessionHash)
	// 只有 mock 模式才会把出站会话分桶；其它模式下 session_id 仍按客户端透传，
	// 闸门也就不能提前合并，否则出站会话和闸门计数会各说各话。
	if slots <= 0 || !ok || account.GetCodexFingerprintMode() != codexFingerprintMock {
		return sessionHash
	}
	return fmt.Sprintf("pool:%d", hash%uint64(slots))
}

// resolveOpenAIUpstreamSessionPoolSlot 按账号配置的会话数把客户端会话映射到固定的
// mock 会话槽。未配置会话数时返回 false，调用方退回按客户端会话派生。
func resolveOpenAIUpstreamSessionPoolSlot(account *Account, pool *openAIUpstreamSessionPool) (uint64, bool) {
	if account == nil || pool == nil {
		return 0, false
	}
	slots := account.OpenAISessionSlotCount()
	if slots <= 0 {
		return 0, false
	}
	return pool.hash % uint64(slots), true
}

// dropNonCodexConvergedHeaders 删掉当前 Codex 不发、但网关历史遗留的两个出站头。
//
//   - session_id：真实客户端只发 session-id（codex-api/src/endpoint/responses.rs
//     的 build_session_headers），下划线形式是网关内部读写用的。
//   - x-codex-installation-id：当前 Codex 只把安装标识放进 client_metadata 与
//     turn metadata（responses_metadata.rs），不再作为请求头发送。
//
// 两者仍在 client_metadata / turn metadata 里，信息不丢。只在 mock 模式删除，
// 其它模式保持原样以免影响存量兼容。
func dropNonCodexConvergedHeaders(h http.Header, account *Account) {
	if h == nil || account == nil || account.GetCodexFingerprintMode() != codexFingerprintMock {
		return
	}
	h.Del("session_id")
	h.Del("x-codex-installation-id")
	// 当前 Codex 客户端不发送 Accept-Language（reqwest 不加默认值）；
	// 各 agent 自带的语言偏好是客户端特征，mock 出口不再透传。
	h.Del("accept-language")
	// 同样不发任何时区头：账号时区已经写进 prompt 的 environment_context，
	// 头只是额外的客户端特征。
	h.Del("Oai-Client-Timezone")
	h.Del("X-Openai-Timezone")
	h.Del("X-Timezone")
}

// openAIWSConnScope 返回 WS 连接粘性与池复用使用的 scope。
//
// 收敛账号按出站 mock 会话分桶，保证「连接所在的桶」和「出站 session_id」一致：
// 上游看到的连接数随会话数收敛，而不是随客户端对话数增长。未收敛账号沿用
// 调用方的客户端会话 scope。
func openAIWSConnScope(c *gin.Context, account *Account, fallback string) string {
	fallback = strings.TrimSpace(fallback)
	if account == nil || account.GetCodexFingerprintMode() != codexFingerprintMock {
		return fallback
	}
	if slot, ok := resolveOpenAIUpstreamSessionPoolSlot(account, stagedOpenAIUpstreamSessionPool(c)); ok {
		return fmt.Sprintf("pool:%d", slot)
	}
	return fallback
}

// convergedProbeSessionID 返回定时探针应使用的固定会话。
//
// 探针不走客户端流量，若沿用原来的「每发一个随机 session」，上游会话数会被探测
// 流量稀释（半小时一次的质量检查一天就能造出上百个会话）。收敛开启时把探针固定
// 到账号的一个 mock 会话桶里，既不新增会话，也不与业务会话抢太多配额。
// 未开收敛时返回空串，调用方保持原有随机 session。
func convergedProbeSessionID(account *Account) string {
	if account == nil {
		return ""
	}
	seed, ok := codexFingerprintSeed(account.Extra)
	if !ok || account.GetCodexFingerprintMode() == codexFingerprintOff {
		return ""
	}
	slots := account.OpenAISessionSlotCount()
	if slots <= 0 {
		return resolveConvergedSessionIDForClient(seed, "probe")
	}
	slot := xxhash.Sum64String("probe:"+strconv.FormatInt(account.ID, 10)) % uint64(slots)
	return resolveConvergedPoolSessionID(seed, slot)
}

// codexFingerprintIDsContextKey 是暂存在 gin context 的收敛 ID 集合键。
// 由 Forward（非透传）或 forwardOpenAIPassthrough（透传）解析后写入，请求
// 构造器读取用于出站头改写——请求体与出站头必须共享同一份 IDs，保证
// turn_id 等随机字段一致。
const codexFingerprintIDsContextKey = "codex_fingerprint_ids"

// stageCodexFingerprintIDs 将本 attempt 解析出的收敛 ID 暂存到 gin context。
// 必须无条件覆写（含 nil）：failover 从收敛账号切到 off 账号时，上一账号的
// IDs 不得残留并被误应用到新账号的出站头（typed-nil 由应用侧 nil 守卫吸收）。
func stageCodexFingerprintIDs(c *gin.Context, ids *codexFingerprintIDs) {
	if c != nil {
		c.Set(codexFingerprintIDsContextKey, ids)
	}
}

func stagedCodexFingerprintIDs(c *gin.Context, account *Account) *codexFingerprintIDs {
	if c == nil || account == nil || !account.UsesOpenAICodexProtocol() {
		return nil
	}
	value, ok := c.Get(codexFingerprintIDsContextKey)
	if !ok {
		return nil
	}
	ids, ok := value.(*codexFingerprintIDs)
	if !ok || ids == nil || ids.accountID != account.ID {
		return nil
	}
	return ids
}

// applyStagedCodexFingerprintHeaders 读取 context 暂存的收敛 ID 并改写出站头。
// 非透传与透传两个请求构造器共用本函数，防止应用语义漂移。仅解析该
// snapshot 的 OAuth 账号可读取，避免 stale context 跨账号 failover 泄漏。
func applyStagedCodexFingerprintHeaders(c *gin.Context, account *Account, h http.Header) {
	applyCodexFingerprintHeaders(h, stagedCodexFingerprintIDs(c, account))
}

func applyStagedCodexFingerprintClientMetadata(c *gin.Context, account *Account, reqBody map[string]any) bool {
	return applyCodexFingerprintClientMetadata(reqBody, stagedCodexFingerprintIDs(c, account))
}

// codexFingerprintMode 控制 OAuth 账号出站请求的设备指纹收敛强度。
// 多人共享同一 OAuth 账号时，每个用户的 Codex 客户端会携带各自不同的
// installation_id / session_id / thread_id，上游据此判定设备数和会话数。
// 收敛模式将这些标识改写为账号级恒定值，减少上游可见的设备/会话指纹。
type codexFingerprintMode string

const (
	// codexFingerprintOff 不做任何收敛，原样透传客户端标识。
	// 这是默认值：收敛是显式 opt-in 的（见 GetCodexFingerprintMode）。
	codexFingerprintOff codexFingerprintMode = "off"
	// codexFingerprintDevice 仅收敛 installation_id 为账号级恒定值。
	// 上游看到 1 台设备 + 多会话（每用户各自的 session）。
	codexFingerprintDevice codexFingerprintMode = "device"
	// codexFingerprintSession 收敛 installation_id + session_id，
	// thread_id 按客户端原始 session-id 确定性派生（每个真实 Codex 会话一个独立线程）。
	// 上游看到 1 台设备 + 1 会话 + N 线程。
	codexFingerprintSession codexFingerprintMode = "session"
	// codexFingerprintFull 收敛所有标识：installation_id + session_id + thread_id。
	// 上游看到 1 台设备 + 1 会话 + 1 线程，最激进。
	codexFingerprintFull codexFingerprintMode = "full"
	// codexFingerprintMock 把账号上的全部客户端流量 mock 成固定数量的普通会话：
	// installation_id / session_id / thread_id 全部由账号种子确定性派生，上游只看到
	// 「1 台设备 + 配置的会话数」。每个会话只有一个 root 线程（thread_id = session_id，
	// thread_source=user），不模拟子代理。
	//
	// 会话数取自 openai_session_slot_count：所有客户端会话按会话哈希分桶到固定的
	// N 个 mock 会话，客户端原来有多少会话、什么客户端，上游都看不出来。
	codexFingerprintMock codexFingerprintMode = "mock"
)

const (
	codexFingerprintModeExtraKey = "codex_fingerprint_mode"
	codexFingerprintSeedExtraKey = "codex_fingerprint_seed"
)

func canonicalCodexFingerprintSeed(value any) (string, bool) {
	raw, ok := value.(string)
	if !ok {
		return "", false
	}
	trimmed := strings.TrimSpace(raw)
	parsed, err := uuid.Parse(trimmed)
	if err != nil || parsed == uuid.Nil || trimmed != parsed.String() {
		return "", false
	}
	return trimmed, true
}

func newCodexFingerprintSeed() string {
	return uuid.NewString()
}

func stripCodexFingerprintSeed(extra map[string]any) map[string]any {
	if extra == nil {
		return nil
	}
	stripped := maps.Clone(extra)
	delete(stripped, codexFingerprintSeedExtraKey)
	return stripped
}

func codexFingerprintModeFromExtra(extra map[string]any) codexFingerprintMode {
	if extra == nil {
		return codexFingerprintOff
	}
	raw, _ := extra[codexFingerprintModeExtraKey].(string)
	switch value := codexFingerprintMode(strings.TrimSpace(raw)); value {
	case codexFingerprintOff, codexFingerprintDevice, codexFingerprintSession, codexFingerprintFull, codexFingerprintMock:
		return value
	case "subagent":
		// 旧值：早期版本把 mock 会话建模成「单会话 + 并发子代理」。语义已改为
		// 普通 mock 会话，存量账号无需迁移。
		return codexFingerprintMock
	default:
		return codexFingerprintOff
	}
}

func codexFingerprintModeRequiresSeed(mode codexFingerprintMode) bool {
	switch mode {
	case codexFingerprintDevice, codexFingerprintSession, codexFingerprintFull, codexFingerprintMock:
		return true
	default:
		return false
	}
}

func codexFingerprintSeed(extra map[string]any) (string, bool) {
	if extra == nil {
		return "", false
	}
	return canonicalCodexFingerprintSeed(extra[codexFingerprintSeedExtraKey])
}

func prepareCodexFingerprintExtraForCreate(platform, accountType string, extra map[string]any) map[string]any {
	prepared := stripCodexFingerprintSeed(extra)
	if platform != PlatformOpenAI || (accountType != AccountTypeOAuth && accountType != AccountTypeSetupToken) || !codexFingerprintModeRequiresSeed(codexFingerprintModeFromExtra(prepared)) {
		return prepared
	}
	if prepared == nil {
		prepared = make(map[string]any, 1)
	}
	prepared[codexFingerprintSeedExtraKey] = newCodexFingerprintSeed()
	return prepared
}

func prepareCodexFingerprintExtraForUpdate(account *Account, extra map[string]any) map[string]any {
	prepared := stripCodexFingerprintSeed(extra)
	if account == nil || !account.IsOpenAIOAuthLike() {
		return prepared
	}
	if seed, ok := codexFingerprintSeed(account.Extra); ok {
		if prepared == nil {
			prepared = make(map[string]any, 1)
		}
		prepared[codexFingerprintSeedExtraKey] = seed
		return prepared
	}
	if codexFingerprintModeRequiresSeed(codexFingerprintModeFromExtra(prepared)) {
		if prepared == nil {
			prepared = make(map[string]any, 1)
		}
		prepared[codexFingerprintSeedExtraKey] = newCodexFingerprintSeed()
	}
	return prepared
}

func sanitizedCodexFingerprintExtraUpdates(updates map[string]any) map[string]any {
	if updates == nil {
		return nil
	}
	sanitized := maps.Clone(updates)
	delete(sanitized, codexFingerprintSeedExtraKey)
	return sanitized
}

// ShouldEnsureCodexFingerprintSeedForExtraUpdates reports whether a JSONB key-level
// extra update is enabling Codex fingerprint convergence and therefore must atomically
// preserve or create the system-managed per-account seed in the repository update.
func ShouldEnsureCodexFingerprintSeedForExtraUpdates(updates map[string]any) bool {
	if updates == nil {
		return false
	}
	return codexFingerprintModeRequiresSeed(codexFingerprintModeFromExtra(updates))
}

// GetCodexFingerprintMode 从账号 extra JSON 读取指纹收敛模式。
//
// **收敛是显式 opt-in**：未设置、空值或非法值一律按 off 处理，只有管理员
// 明确配置 device / session / full / mock 才收敛。
//
// 历史：v0.1.175（#5553）把缺省值当作 session，导致升级后存量 OAuth 账号
// （普遍没有这个 extra 键）的每个非透传请求都被静默改写 installation /
// session / thread / turn / window 五类标识；#5555、#5556、#5582 报告的额度
// 缩水都卡在该版本边界，并有"回退 v0.1.173 即恢复"与"新账号开收敛后降额"
// 的 A/B 实测。上游的配额判定策略不可观测，因此这里取兼容安全的一侧：
// 不显式 opt-in 就保持 v0.1.175 之前的客户端身份（#5610）。
func (a *Account) GetCodexFingerprintMode() codexFingerprintMode {
	if a == nil || !a.IsOpenAIOAuthLike() {
		return codexFingerprintOff
	}
	return codexFingerprintModeFromExtra(a.Extra)
}

// deriveStableUUIDv4 从种子确定性派生一个 UUIDv4 格式的字符串。
// 同一种子永远返回同一值。
func deriveStableUUIDv4(seed string) string {
	h := sha256.Sum256([]byte(seed))
	b := h[:16]
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // variant 1
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		binary.BigEndian.Uint32(b[0:4]),
		binary.BigEndian.Uint16(b[4:6]),
		binary.BigEndian.Uint16(b[6:8]),
		binary.BigEndian.Uint16(b[8:10]),
		b[10:16])
}

// resolveConvergedInstallationID 返回账号级恒定的 installation_id。
// 优先使用管理员配置的真实 device_id，无则从系统管理的账号随机种子确定性派生。
func resolveConvergedInstallationID(account *Account, seed string) string {
	if account == nil {
		return ""
	}
	if deviceID := account.GetOpenAIDeviceID(); deviceID != "" {
		return deviceID
	}
	if seed == "" {
		return ""
	}
	return deriveStableUUIDv4("sub2api:codex-install-id:v2:" + seed)
}

// resolveConvergedSessionIDForClient 按客户端会话派生 session_id：
// 同一客户端会话在账号上始终对应同一个上游会话，不同客户端会话各自独立。
// 无客户端身份时退回账号级恒定值。
func resolveConvergedSessionIDForClient(seed, clientSessionID string) string {
	if seed == "" {
		return ""
	}
	if clientSessionID == "" {
		return resolveConvergedSessionID(seed)
	}
	return deriveStableUUIDv4("sub2api:codex-client-session-id:v1:" + seed + ":" + clientSessionID)
}

// resolveConvergedSessionID 返回账号级恒定的 session_id。
func resolveConvergedSessionID(seed string) string {
	if seed == "" {
		return ""
	}
	return deriveStableUUIDv4("sub2api:codex-session-id:v2:" + seed)
}

// resolveConvergedPoolSessionID 返回会话池中第 slot 个上游会话的稳定 ID。
// 账号配置并发会话数 N 后，上游最多只能看到 N 个 session。
func resolveConvergedPoolSessionID(seed string, slot uint64) string {
	if seed == "" {
		return ""
	}
	return deriveStableUUIDv4(fmt.Sprintf("sub2api:codex-session-pool:v1:%s:%d", seed, slot))
}

// resolveConvergedThreadID 按客户端原始 session-id 确定性派生 thread_id。
// 每个真实 Codex 会话（不同客户端启动实例）获得一个独立线程，
// 模拟正常用户 spawn 子代理或开多窗口的模式。
func resolveConvergedThreadID(seed, clientSessionID string) string {
	if seed == "" || clientSessionID == "" {
		return ""
	}
	return deriveStableUUIDv4("sub2api:codex-thread-id:v2:" + seed + ":" + clientSessionID)
}

// codexFingerprintIDs 收敛后的完整 ID 集合。
// 由 resolveCodexFingerprintIDs 一次性生成，同一个实例在头改写和体改写之间共享，
// 确保所有载体中的 turn_id 等随机字段一致。体改写时还会补记原始
// client_metadata.session_id，用于识别 root prompt_cache_key 的默认值。
type codexFingerprintIDs struct {
	accountID      int64
	mode           codexFingerprintMode
	installationID string
	sessionID      string
	threadID       string
	turnID         string
	windowID       string
	// windowNumber 是真实客户端的上下文窗口序号：初始 0，每次压缩 +1。
	// 网关无状态，按“本请求是否携带 previous_response_id / 压缩标记”推导。
	windowNumber                  uint64
	turnStartedAtUnixMs           int64
	originalBodySessionID         string
	originalBodySessionIDCaptured bool
	// messagesBridge 记录客户端原始 prompt_cache_key 是否属于 anthropic-* 兼容入口。
	// transform 会先删掉该字段，事后无法再判定，只能在解析阶段记下来。
	messagesBridge bool
	// mock 模式下始终是 root turn；subagent* 三个字段留给旧值兼容与头部清理。
	parentThreadID string
	subagentKind   string
	threadSource   string
	// sandboxTag 是 mock 会话里缺省补齐的沙箱标签，与账号设备 OS 一致。
	sandboxTag string
	// isRootTurn 表示本请求是该会话的首个 turn（root 形态）。
	// 真实 Codex 的 root turn 不带 x-openai-subagent，thread_id 等于 session_id，
	// thread metadata 的 thread_source 是 "user"；只有真正 spawn 出来的并行
	// 子代理才带 collab_spawn + parent_thread_id + thread_source="subagent"。
	isRootTurn bool
}

// resolveCodexFingerprintIDs 按收敛模式计算出站 ID 集合。
// clientSessionID 是客户端原始的 session-id 头值（连字符形式），用于 session 模式下
// 的 thread_id 派生——每个真实 Codex 会话得到一个独立线程。
// 返回 nil 表示 off 模式，不需要改写。
// 注意：包含随机生成的 turn_id，调用方必须只调用一次并共享结果给头改写和体改写。
func resolveCodexFingerprintIDs(account *Account, clientSessionID string, mode codexFingerprintMode) *codexFingerprintIDs {
	return resolveCodexFingerprintIDsWithPool(account, clientSessionID, mode, nil)
}

// resolveCodexFingerprintIDsWithPool 在 resolveCodexFingerprintIDs 的基础上接受
// 请求级会话池输入。pool 非空且账号配置了并发会话数时，mock 模式会把所有
// 客户端会话收敛到固定数量的上游会话，每个会话只有一条 root 线程。
func resolveCodexFingerprintIDsWithPool(account *Account, clientSessionID string, mode codexFingerprintMode, pool *openAIUpstreamSessionPool) *codexFingerprintIDs {
	if account == nil || mode == codexFingerprintOff {
		return nil
	}
	seed, ok := codexFingerprintSeed(account.Extra)
	if !ok {
		return nil
	}

	ids := &codexFingerprintIDs{
		accountID:           account.ID,
		mode:                mode,
		turnStartedAtUnixMs: time.Now().UnixMilli(),
	}

	ids.installationID = resolveConvergedInstallationID(account, seed)
	if ids.installationID == "" {
		return nil
	}

	switch mode {
	case codexFingerprintDevice:
		return ids

	case codexFingerprintSession:
		ids.sessionID = resolveConvergedSessionID(seed)
		ids.threadID = resolveConvergedThreadID(seed, clientSessionID)
		if ids.threadID == "" {
			ids.threadID = ids.sessionID
		}
		ids.turnID = uuid.Must(uuid.NewV7()).String()
		ids.windowID = codexWindowID(ids.threadID, ids.windowNumber)
		return ids

	case codexFingerprintFull:
		ids.sessionID = resolveConvergedSessionID(seed)
		ids.threadID = ids.sessionID
		ids.turnID = uuid.Must(uuid.NewV7()).String()
		ids.windowID = codexWindowID(ids.threadID, ids.windowNumber)
		return ids

	case codexFingerprintMock:
		// mock 会话：所有客户端流量收敛到固定数量的普通上游会话。上游只看到
		// 「1 台设备 + N 个会话」，每个会话只有一条 root 线程（thread_id 等于
		// session_id，thread_source=user），不出现子代理标记。
		//
		// 依据 codex-rs：
		//   - session/session.rs:1007 "session_id is equal to the root thread's ID"
		//   - responses_metadata.rs:485 root turn 不带 x-openai-subagent
		//
		// 会话数来自 openai_session_slot_count：客户端会话按会话哈希分桶到固定的
		// N 个 mock 会话；未配置时退回「每个客户端会话一个会话」，形状仍是普通
		// root 线程，不会随并发数膨胀出线程。
		ids.turnID = uuid.Must(uuid.NewV7()).String()
		if sessionSlot, pooled := resolveOpenAIUpstreamSessionPoolSlot(account, pool); pooled {
			ids.sessionID = resolveConvergedPoolSessionID(seed, sessionSlot)
		} else {
			ids.sessionID = resolveConvergedSessionIDForClient(seed, clientSessionID)
		}
		if ids.sessionID == "" {
			return nil
		}
		ids.isRootTurn = true
		ids.threadID = ids.sessionID
		ids.threadSource = openAICodexThreadSourceUser
		ids.sandboxTag = codexSandboxTagForAccount(account)
		ids.windowID = codexWindowID(ids.threadID, ids.windowNumber)
		return ids
	}

	return nil
}

// codexWindowID 按真实客户端的形态拼出 window id：`{thread_id}:{window_number}`。
// 见 codex-rs session/mod.rs current_window_from_state。
func codexWindowID(threadID string, windowNumber uint64) string {
	if threadID == "" {
		return ""
	}
	return fmt.Sprintf("%s:%d", threadID, windowNumber)
}

// resolveCodexWindowNumber 推导本次请求应声明的上下文窗口序号。
// 真实客户端从 0 开始，每压缩一次上下文 +1；网关没有本地窗口状态，因此按请求
// 携带的续接信号近似：没有 previous_response_id 与压缩标记的独立 turn 视为首个窗口。
func resolveCodexWindowNumber(clientHeaders http.Header, body []byte) uint64 {
	if clientHeaders == nil && len(body) == 0 {
		return 0
	}
	if clientHeaders != nil {
		if raw := strings.TrimSpace(clientHeaders.Get(openAIWSWindowIDHeader)); raw != "" {
			if _, number, ok := strings.Cut(raw, ":"); ok {
				if parsed, err := strconv.ParseUint(strings.TrimSpace(number), 10, 64); err == nil {
					return parsed
				}
			}
		}
	}
	if len(body) > 0 {
		if gjson.GetBytes(body, "previous_response_id").String() != "" {
			return 1
		}
		if HasCompactionTriggerInInput(body) {
			return 1
		}
	}
	return 0
}

// extractClientSessionID 从请求头中提取客户端原始的会话标识。
// 优先取 session-id（连字符形式，Codex CLI 标准），回退到 session_id（下划线形式）。
// 返回的值尚未被 isolateOpenAISessionID 改写，是客户端的真实标识。
func extractClientSessionID(h http.Header) string {
	if v := strings.TrimSpace(h.Get("session-id")); v != "" {
		return v
	}
	return strings.TrimSpace(h.Get("session_id"))
}

// resolveCodexFingerprintIDsFromRequest 从客户端原始请求头中提取 session-id，
// 结合账号配置一次性解析收敛 ID 集合。调用方应将返回的 ids 同时传给
// applyCodexFingerprintHeaders 和 applyCodexFingerprintClientMetadata。
func resolveCodexFingerprintIDsFromRequest(account *Account, clientHeaders http.Header) *codexFingerprintIDs {
	return resolveCodexFingerprintIDsFromRequestWithBody(account, clientHeaders, nil)
}

// resolveClientFingerprintSessionID 解析用于收敛的上游会话身份。
//
// 只有客户端显式声明了 session 头才算真实会话身份。没有声明的请求（SDK、
// python-requests、裸 Go http 客户端）若直接落到无身份的兜底分支，会全部收敛成
// 同一个上游 session 的少数固定子线程槽位——实测一个账号上 4144 个无身份请求
// 被塞进 1 个 session 的 3 个槽位，全部撞上游的单会话路由配额
// （route_rate_limit_exceeded），加 slot_count 也不起作用。
//
// 因此退回内容种子：同一段对话的后续 turn 首条用户消息不变，仍落在同一会话；
// 不同对话自然分散到不同会话。派生前缀与真实头值区分开，避免与客户端真值撞车。
func resolveClientFingerprintSessionID(clientHeaders http.Header, body []byte) string {
	if clientHeaders != nil {
		if v := extractClientSessionID(clientHeaders); v != "" {
			return v
		}
	}
	if seed := deriveOpenAIAnchoredContentSessionSeed(body); seed != "" {
		return "content:" + deriveStableUUIDv4(seed)
	}
	return ""
}

// resolveCodexFingerprintIDsFromRequestWithBody 在解析收敛 ID 的同时按请求体推导
// 上下文窗口序号；body 为 nil 时退化为仅看头。
func resolveCodexFingerprintIDsFromRequestWithBody(account *Account, clientHeaders http.Header, body []byte) *codexFingerprintIDs {
	return resolveCodexFingerprintIDsFromRequestWithBodyAndPool(account, clientHeaders, body, nil)
}

// resolveCodexFingerprintIDsFromGin 读取准入阶段暂存的会话池哈希，供 HTTP 与
// WS 的指纹解析使用。会话池哈希与并发闸门的 scope 同源。
func resolveCodexFingerprintIDsFromGin(c *gin.Context, account *Account, clientHeaders http.Header, body []byte) *codexFingerprintIDs {
	return resolveCodexFingerprintIDsFromRequestWithBodyAndPool(account, clientHeaders, body, stagedOpenAIUpstreamSessionPool(c))
}

func resolveCodexFingerprintIDsFromRequestWithBodyAndPool(account *Account, clientHeaders http.Header, body []byte, pool *openAIUpstreamSessionPool) *codexFingerprintIDs {
	if account == nil {
		return nil
	}
	mode := account.GetCodexFingerprintMode()
	if mode == codexFingerprintOff {
		return nil
	}
	clientSessionID := resolveClientFingerprintSessionID(clientHeaders, body)
	// 未经过会话闸门的路径（如 chat/completions 兼容入口）用客户端会话身份
	// 自行分桶，保证这些入口的上游会话数同样受配置约束。
	if pool == nil {
		if hash, ok := parseOpenAISessionHash(clientSessionID); ok {
			pool = &openAIUpstreamSessionPool{hash: hash}
		}
	}
	ids := resolveCodexFingerprintIDsWithPool(account, clientSessionID, mode, pool)
	if ids != nil {
		ids.windowNumber = resolveCodexWindowNumber(clientHeaders, body)
		ids.windowID = codexWindowID(ids.threadID, ids.windowNumber)
		if len(body) > 0 {
			ids.messagesBridge = isOpenAICompatMessagesBridgePromptCacheKey(
				gjson.GetBytes(body, "prompt_cache_key").String())
		}
	}
	return ids
}

// applyCodexFingerprintHeaders 按预计算的收敛 ID 改写出站 HTTP 头中的设备指纹。
// 在 buildUpstreamRequest 的白名单透传之后、enforceCodexIdentityHeaders 之前调用。
func applyCodexFingerprintHeaders(h http.Header, ids *codexFingerprintIDs) {
	if h == nil || ids == nil {
		return
	}

	// 所有非 off 模式都收敛 installation_id
	h.Set("x-codex-installation-id", ids.installationID)

	if ids.mode == codexFingerprintDevice {
		rewriteCodexTurnMetadataFields(h, map[string]any{
			"installation_id": ids.installationID,
		})
		return
	}

	// session / full / mock 模式：改写所有相关头
	h.Set("x-codex-window-id", ids.windowID)
	h.Set("x-client-request-id", ids.threadID)
	// 连字符形式和下划线形式都改写，保证一致
	h.Set("session-id", ids.sessionID)
	h.Set("session_id", ids.sessionID)
	h.Set("thread-id", ids.threadID)

	fields := map[string]any{
		"installation_id":         ids.installationID,
		"session_id":              ids.sessionID,
		"thread_id":               ids.threadID,
		"turn_id":                 ids.turnID,
		"window_id":               ids.windowID,
		"window_number":           ids.windowNumber,
		"turn_started_at_unix_ms": ids.turnStartedAtUnixMs,
	}
	if ids.mode == codexFingerprintMock {
		// mock 会话里的每个 turn 都是该会话的普通 root turn，不带子代理标记
		// （responses_metadata.rs:485）。从另一账号/模式切过来时可能残留，删除。
		h.Del(openAICodexSubagentHeader)
		h.Del(openAICodexParentThreadIDHeader)
		if ids.threadSource != "" {
			fields["thread_source"] = ids.threadSource
		}
		// sandbox / sandbox_mode 由客户端每次 turn 必写（sandbox_tags.rs），
		// 客户端若没带则按账号设备 OS 补齐，避免出站稳定缺字段。
		if _, exists := fields["sandbox_mode"]; !exists {
			fields["sandbox_mode"] = openAICodexSandboxModeWorkspaceWrite
		}
		// sandbox 是平台相关的（seatbelt/seccomp/windows_sandbox），客户端在别的
		// OS 上带来会与收敛后的 UA 设备段自相矛盾，一律按账号设备覆盖。
		if ids.sandboxTag != "" {
			fields["sandbox"] = ids.sandboxTag
		}
	}
	// 真实 Codex 的每次 turn 都显式声明 request_kind=turn（见 codex-rs
	// turn_metadata.rs 的 to_responses_metadata），因此 x-codex-turn-metadata
	// 头从不为空。客户端没带过这个头时（网关合成的并发请求）在这里补齐，
	// 避免出站少一个官方客户端每次都会带的字段。
	if _, exists := fields["request_kind"]; !exists {
		fields["request_kind"] = openAICodexRequestKindTurn
	}
	rewriteCodexTurnMetadataFields(h, fields)
	if ids.mode == codexFingerprintMock {
		deleteCodexTurnMetadataFields(h, "parent_thread_id", "subagent_kind", "parent_turn_id", "root_turn_id")
	}
}

// rewriteCodexTurnMetadataFields 解析 x-codex-turn-metadata 头中的 JSON，
// 替换指定字段后回写。合法对象保留未指定字段（如 sandbox、thread_source）；
// 非法/非对象值重建为最小合法 metadata，避免 flat 与 embedded identity 分裂。
func rewriteCodexTurnMetadataFields(h http.Header, fields map[string]any) {
	if h == nil {
		return
	}
	var metadata map[string]any
	raw := strings.TrimSpace(h.Get("x-codex-turn-metadata"))
	if err := json.Unmarshal([]byte(raw), &metadata); err != nil || metadata == nil {
		metadata = make(map[string]any, len(fields))
	}
	for k, v := range fields {
		metadata[k] = v
	}
	rebuilt, err := marshalCodexTurnMetadata(metadata)
	if err != nil {
		return
	}
	h.Set("x-codex-turn-metadata", string(rebuilt))
}

// deleteCodexTurnMetadataFields 从 x-codex-turn-metadata 里删除指定键，
// 用于 mock 模式清掉客户端可能带来的子代理字段。非法值原样保留。
func deleteCodexTurnMetadataFields(h http.Header, keys ...string) {
	if h == nil {
		return
	}
	raw := strings.TrimSpace(h.Get("x-codex-turn-metadata"))
	if raw == "" {
		return
	}
	var metadata map[string]any
	if err := json.Unmarshal([]byte(raw), &metadata); err != nil || metadata == nil {
		return
	}
	for _, key := range keys {
		delete(metadata, key)
	}
	if rebuilt, err := marshalCodexTurnMetadata(metadata); err == nil {
		h.Set("x-codex-turn-metadata", string(rebuilt))
	}
}

// applyCodexFingerprintClientMetadata 按预计算的收敛 ID 改写请求体中的 client_metadata。
// 使用与头改写相同的 ids 实例，确保 turn_id 等随机字段一致。
func applyCodexFingerprintClientMetadata(reqBody map[string]any, ids *codexFingerprintIDs) bool {
	if reqBody == nil || ids == nil {
		return false
	}

	captureCodexFingerprintOriginalBodySessionID(ids, reqBody["client_metadata"])
	existing, _ := reqBody["client_metadata"].(map[string]any)
	if existing == nil {
		existing = make(map[string]any)
	}

	modified := false
	if applyCodexFingerprintToClientMetadataMap(existing, ids) {
		reqBody["client_metadata"] = existing
		modified = true
	}
	if applyCodexFingerprintPromptCacheKey(reqBody, ids) {
		modified = true
	}
	if ids.mode == codexFingerprintMock && pruneCodexRequestBodyKeys(reqBody) {
		modified = true
	}
	return modified
}

// applyCodexFingerprintToClientMetadataMap 是 client_metadata 改写的共享核心，
// map 版（非透传，body 已解码）与 raw 字节版（透传热路径）都经由它，保证两条
// 路径的收敛语义永不漂移。
func applyCodexFingerprintToClientMetadataMap(existing map[string]any, ids *codexFingerprintIDs) bool {
	if existing == nil || ids == nil {
		return false
	}

	modified := false

	if ids.installationID != "" {
		existing["x-codex-installation-id"] = ids.installationID
		modified = true
	}

	if ids.mode == codexFingerprintDevice {
		rewriteClientMetadataEmbeddedTurnMetadata(existing, map[string]any{
			"installation_id": ids.installationID,
		})
		return modified
	}

	// session / full / mock 模式
	existing["session_id"] = ids.sessionID
	existing["thread_id"] = ids.threadID
	existing["turn_id"] = ids.turnID
	existing["x-codex-window-id"] = ids.windowID

	fields := map[string]any{
		"installation_id":         ids.installationID,
		"session_id":              ids.sessionID,
		"thread_id":               ids.threadID,
		"turn_id":                 ids.turnID,
		"window_id":               ids.windowID,
		"window_number":           ids.windowNumber,
		"turn_started_at_unix_ms": ids.turnStartedAtUnixMs,
	}
	if ids.mode == codexFingerprintMock {
		// 与出站头保持同一份身份：flat client_metadata 与内嵌 x-codex-turn-metadata
		// 都只声明该会话的普通 root 线程，不带子代理字段。
		delete(existing, openAICodexSubagentHeader)
		delete(existing, openAICodexParentThreadIDHeader)
		delete(existing, "parent_turn_id")
		delete(existing, "root_turn_id")
		if ids.threadSource != "" {
			fields["thread_source"] = ids.threadSource
		}
		if _, exists := fields["sandbox_mode"]; !exists {
			fields["sandbox_mode"] = openAICodexSandboxModeWorkspaceWrite
		}
		// sandbox 是平台相关的（seatbelt/seccomp/windows_sandbox），客户端在别的
		// OS 上带来会与收敛后的 UA 设备段自相矛盾，一律按账号设备覆盖。
		if ids.sandboxTag != "" {
			fields["sandbox"] = ids.sandboxTag
		}
	}
	rewriteClientMetadataEmbeddedTurnMetadata(existing, fields)
	if ids.mode == codexFingerprintMock {
		deleteClientMetadataTurnFields(existing, "parent_thread_id", "subagent_kind", "parent_turn_id", "root_turn_id")
	}
	pruneCodexClientMetadataKeys(existing)
	return true
}

// codexClientMetadataKeys 是真实 Codex 会写进 client_metadata 的键集合。
// 依据 codex-rs responses_metadata.rs 的 client_metadata()：安装标识、session/
// thread/turn/window 四元组、子代理字段，以及 WS 专用的 responses-lite 标记与
// 流请求开始时间；x-codex-turn-state 是本网关打票探针回传的会话状态。
// 其它 agent 随手塞进来的键（版本号、IDE 名、自定义标签）会因此不再出站。
var codexClientMetadataKeys = map[string]struct{}{
	"x-codex-installation-id":            {},
	"session_id":                         {},
	"thread_id":                          {},
	"turn_id":                            {},
	"x-codex-window-id":                  {},
	"x-codex-turn-metadata":              {},
	"x-openai-subagent":                  {},
	"x-codex-parent-thread-id":           {},
	"parent_turn_id":                     {},
	"root_turn_id":                       {},
	"x-codex-turn-state":                 {},
	"x-codex-ws-stream-request-start-ms": {},
	"ws_request_header_x_openai_internal_codex_responses_lite": {},
	// WS 帧的 W3C 追踪上下文（codex-api/src/common.rs），有则保留。
	"ws_request_header_traceparent": {},
	"ws_request_header_tracestate":  {},
}

func pruneCodexClientMetadataKeys(metadata map[string]any) {
	for key := range metadata {
		if _, ok := codexClientMetadataKeys[key]; !ok {
			delete(metadata, key)
		}
	}
}

// deleteClientMetadataTurnFields 从 client_metadata 内嵌的 turn metadata 里删键。
func deleteClientMetadataTurnFields(clientMetadata map[string]any, keys ...string) {
	if clientMetadata == nil {
		return
	}
	raw, ok := clientMetadata[openAIWSTurnMetadataHeader].(string)
	if !ok || raw == "" {
		return
	}
	var metadata map[string]any
	if err := json.Unmarshal([]byte(raw), &metadata); err != nil || metadata == nil {
		return
	}
	for _, key := range keys {
		delete(metadata, key)
	}
	if rebuilt, err := marshalCodexTurnMetadata(metadata); err == nil {
		clientMetadata[openAIWSTurnMetadataHeader] = string(rebuilt)
	}
}

func captureCodexFingerprintOriginalBodySessionID(ids *codexFingerprintIDs, clientMetadata any) {
	if ids == nil || ids.originalBodySessionIDCaptured {
		return
	}
	ids.originalBodySessionIDCaptured = true
	if clientMetadata == nil {
		return
	}
	switch metadata := clientMetadata.(type) {
	case map[string]any:
		if sessionID, ok := metadata["session_id"].(string); ok {
			ids.originalBodySessionID = strings.TrimSpace(sessionID)
		}
	case map[string]string:
		ids.originalBodySessionID = strings.TrimSpace(metadata["session_id"])
	}
}

func captureCodexFingerprintOriginalBodySessionIDRaw(ids *codexFingerprintIDs, value gjson.Result) {
	if ids == nil || ids.originalBodySessionIDCaptured {
		return
	}
	ids.originalBodySessionIDCaptured = true
	if value.Exists() && value.Type == gjson.String {
		ids.originalBodySessionID = strings.TrimSpace(value.String())
	}
}

func shouldRewriteCodexFingerprintPromptCacheKey(ids *codexFingerprintIDs, promptCacheKey string) bool {
	if ids == nil || !ids.originalBodySessionIDCaptured || ids.originalBodySessionID == "" || ids.sessionID == "" {
		return false
	}
	// mock 模式同样让 prompt_cache_key 跟随收敛后的 session：真实 Codex 的
	// prompt_cache_key 就是会话派生的缓存命名空间。
	if ids.mode != codexFingerprintSession && ids.mode != codexFingerprintFull && ids.mode != codexFingerprintMock {
		return false
	}
	return promptCacheKey == ids.originalBodySessionID
}

// codexRequestBodyKeys 是收敛模式下允许出站的请求体顶层字段。
//
// mock 会话要把客户端流量洗成 Codex 的形状：Codex 的 ResponsesApiRequest
// （codex-rs codex-api/src/common.rs）只有 model/input/tools/tool_choice/
// parallel_tool_calls/reasoning/store/stream/stream_options/include/service_tier/
// prompt_cache_key/prompt_cache_options/text/client_metadata/access_programs/
// request_country。另外保留网关各兼容层实际读写的 instructions、对话续接字段
// 和少量常规 Responses 参数；其余客户端自造字段（agent 名、IDE、追踪标签）删除。
var codexRequestBodyKeys = map[string]struct{}{
	"model": {}, "input": {}, "tools": {}, "tool_choice": {}, "parallel_tool_calls": {},
	"reasoning": {}, "store": {}, "stream": {}, "stream_options": {}, "include": {},
	"service_tier": {}, "prompt_cache_key": {}, "prompt_cache_options": {}, "text": {},
	"client_metadata": {}, "access_programs": {}, "request_country": {},
	"instructions": {}, "previous_response_id": {}, "conversation": {}, "generate": {},
	// 旧版 ingress 字段：透传路径的兼容归一化在指纹之后才跑，先保留。
	"messages": {}, "commands": {},
	"background": {}, "max_output_tokens": {},
	// 采样参数不是 Codex 的标识特征，但会影响输出；兼容入口（Chat Completions
	// 转 Responses）会带出来，保留以免清洗改变生成结果。
	"temperature": {}, "top_p": {}, "top_k": {}, "seed": {}, "stop": {}, "user": {},
	"presence_penalty": {}, "frequency_penalty": {}, "reasoning_effort": {}, "response_format": {},
	"prompt": {}, "truncation": {}, "max_tool_calls": {}, "modalities": {},
}

func pruneCodexRequestBodyKeys(body map[string]any) bool {
	removed := false
	for key := range body {
		if _, ok := codexRequestBodyKeys[key]; !ok {
			delete(body, key)
			removed = true
		}
	}
	return removed
}

// pruneCodexRequestBodyKeysRaw 是 map 版的字节实现，供透传热路径使用。
func pruneCodexRequestBodyKeysRaw(body []byte) ([]byte, bool, error) {
	root := gjson.ParseBytes(body)
	if !root.IsObject() {
		return body, false, nil
	}
	next := body
	removed := false
	for key := range root.Map() {
		if _, ok := codexRequestBodyKeys[key]; ok {
			continue
		}
		var err error
		next, err = sjson.DeleteBytes(next, key)
		if err != nil {
			return body, false, fmt.Errorf("prune client request field %q: %w", key, err)
		}
		removed = true
	}
	return next, removed, nil
}

func applyCodexFingerprintPromptCacheKey(reqBody map[string]any, ids *codexFingerprintIDs) bool {
	if reqBody == nil || ids == nil || ids.sessionID == "" {
		return false
	}
	// messages bridge（Claude Code 兼容入口）的 prompt_cache_key 是 anthropic-*
	// 专用命名空间，上游不接受也由 bridge 自行维护，这里不补也不改。
	if ids.messagesBridge || isOpenAICompatMessagesBridgeRequestBody(reqBody) {
		return false
	}
	// 字段完全缺失时补上：Codex 的 PromptCacheKey::SessionDerived 恒发该字段且值
	// 就是 session（client.rs prompt_cache_key / session_derived_cache_key），
	// 缺席本身就是一处可见差异。客户端显式写过的值（含空串）保持既有语义。
	if _, exists := reqBody["prompt_cache_key"]; !exists {
		reqBody["prompt_cache_key"] = ids.sessionID
		return true
	}
	promptCacheKey, ok := reqBody["prompt_cache_key"].(string)
	if !ok || !shouldRewriteCodexFingerprintPromptCacheKey(ids, promptCacheKey) {
		return false
	}
	if promptCacheKey == ids.sessionID {
		return false
	}
	reqBody["prompt_cache_key"] = ids.sessionID
	return true
}

// applyCodexFingerprintClientMetadataRaw 在原始 JSON 字节上改写 client_metadata，
// 供透传路径使用——透传是热路径，禁止对可能高达数十 MB 的 body 做全量
// Unmarshal（见 forwardOpenAIPassthrough 的轻量提取注释）。实现为：gjson 提取
// client_metadata 小对象单独解码，经共享核心改写后 sjson 一次性拼回，body
// 其余字节原样保留；root prompt_cache_key 仅在可证明是 body session 默认值时
// 做标量改写。语义与 applyCodexFingerprintClientMetadata 逐点一致（含
// "非对象值整体替换为收敛集合"的行为）。
func applyCodexFingerprintClientMetadataRaw(body []byte, ids *codexFingerprintIDs) ([]byte, bool, error) {
	if len(body) == 0 || ids == nil {
		return body, false, nil
	}
	// 非 JSON 对象的 body（数组/标量/畸形）没有 client_metadata 语义，
	// sjson 在这类根上写字段会改写整体结构，直接放行保持原样。
	root := gjson.ParseBytes(body)
	if !root.IsObject() {
		captureCodexFingerprintOriginalBodySessionIDRaw(ids, gjson.Result{})
		return body, false, nil
	}

	existing := map[string]any{}
	if cm := gjson.GetBytes(body, "client_metadata"); cm.IsObject() {
		captureCodexFingerprintOriginalBodySessionIDRaw(ids, gjson.GetBytes(body, "client_metadata.session_id"))
		if err := json.Unmarshal([]byte(cm.Raw), &existing); err != nil {
			return body, false, fmt.Errorf("decode client_metadata for fingerprint: %w", err)
		}
	} else {
		captureCodexFingerprintOriginalBodySessionIDRaw(ids, gjson.Result{})
	}

	next := body
	modified := false
	if applyCodexFingerprintToClientMetadataMap(existing, ids) {
		raw, err := json.Marshal(existing)
		if err != nil {
			return body, false, fmt.Errorf("encode converged client_metadata: %w", err)
		}
		var setErr error
		next, setErr = sjson.SetRawBytes(body, "client_metadata", raw)
		if setErr != nil {
			return body, false, fmt.Errorf("splice converged client_metadata: %w", setErr)
		}
		modified = true
	}
	promptCacheKey := gjson.GetBytes(body, "prompt_cache_key")
	injectKey := !promptCacheKey.Exists() && ids.sessionID != ""
	rewriteKey := promptCacheKey.Exists() && promptCacheKey.Type == gjson.String &&
		strings.TrimSpace(promptCacheKey.String()) != "" &&
		shouldRewriteCodexFingerprintPromptCacheKey(ids, promptCacheKey.String())
	if injectKey || rewriteKey {
		rewritten, err := sjson.SetBytes(next, "prompt_cache_key", ids.sessionID)
		if err != nil {
			return body, false, fmt.Errorf("splice converged prompt_cache_key: %w", err)
		}
		next = rewritten
		modified = true
	}
	if ids.mode == codexFingerprintMock {
		pruned, changed, pruneErr := pruneCodexRequestBodyKeysRaw(next)
		if pruneErr != nil {
			return body, false, pruneErr
		}
		if changed {
			next = pruned
			modified = true
		}
	}
	return next, modified, nil
}

// rewriteClientMetadataEmbeddedTurnMetadata 改写 client_metadata 中内嵌的
// x-codex-turn-metadata JSON 字符串里的指定字段。非法/非对象值会重建，
// 避免 flat client_metadata 与 embedded metadata 暴露两套身份。
//
// 键不存在时同样重建：Codex 只要 request_kind 存在就必发这个嵌套键
// （responses_metadata.rs has_turn_metadata / client_metadata:392-396），
// 而本网关恒写 request_kind=turn，缺了它就是明显的客户端形态差异。
func rewriteClientMetadataEmbeddedTurnMetadata(clientMetadata map[string]any, fields map[string]any) {
	if clientMetadata == nil {
		return
	}
	var metadata map[string]any
	if raw, ok := clientMetadata["x-codex-turn-metadata"].(string); ok && raw != "" {
		if err := json.Unmarshal([]byte(raw), &metadata); err != nil {
			metadata = nil
		}
	}
	if metadata == nil {
		metadata = make(map[string]any, len(fields))
	}
	for k, v := range fields {
		metadata[k] = v
	}
	if rebuilt, err := marshalCodexTurnMetadata(metadata); err == nil {
		clientMetadata["x-codex-turn-metadata"] = string(rebuilt)
	}
}

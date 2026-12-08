package service

import (
	"math"
	"strconv"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/pkg/apicompat"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// claudeUsageFromAnthropicUsage 转换 apicompat 的 usage，仅用于事件级缓存转换。
func claudeUsageFromAnthropicUsage(u apicompat.AnthropicUsage) ClaudeUsage {
	cacheRead := max(u.CacheReadInputTokens, 0)
	if cacheRead == 0 {
		cacheRead = max(u.CachedTokens, 0)
	}
	if cacheRead == 0 && u.PromptTokensDetails != nil {
		cacheRead = max(u.PromptTokensDetails.CachedTokens, 0)
	}
	if cacheRead == 0 && u.PromptCacheHitTokens != nil {
		cacheRead = max(*u.PromptCacheHitTokens, 0)
	}
	return ClaudeUsage{
		InputTokens:                         u.InputTokens,
		OutputTokens:                        u.OutputTokens,
		CacheCreationInputTokens:            u.CacheCreationInputTokens,
		CacheReadInputTokens:                cacheRead,
		cacheCreationInputTokensPresent:     u.CacheCreationInputTokensPresent,
		cacheCreationInputTokensFromDetails: u.CacheCreationInputTokensPresent,
	}
}

func applyClaudeUsageToAnthropicUsage(src ClaudeUsage, dst *apicompat.AnthropicUsage) {
	if dst == nil {
		return
	}
	dst.InputTokens = src.InputTokens
	dst.CacheReadInputTokens = src.CacheReadInputTokens
	if src.CacheReadInputTokens > 0 {
		dst.CacheReadInputTokensPresent = true
	}
	// 同步已存在的兼容别名，避免客户端优先读到未转换的旧值。
	if dst.CachedTokensPresent || dst.CachedTokens != 0 {
		dst.CachedTokens = src.CacheReadInputTokens
	}
	if dst.PromptTokensDetails != nil && (dst.PromptTokensDetails.CachedTokensPresent || dst.PromptTokensDetails.CachedTokens != 0) {
		dst.PromptTokensDetails.CachedTokens = src.CacheReadInputTokens
	}
	if dst.PromptCacheHitTokens != nil {
		value := src.CacheReadInputTokens
		dst.PromptCacheHitTokens = &value
	}
}

// 缓存命中转输入（cache_read → input）说明：
// 真实上游 usage 不变，结算与对外展示把每笔 cache_read token 的指定百分比改记为普通输入。
// 使用方（RecordUsage 与各协议响应渲染）各自对同一份原始数值做一次转换，互不重复。
// ClaudeUsage / OpenAIUsage 上的 raw* 字段保存首次转换前的原值，供账号成本统计保持真实口径。

// NormalizeCacheReadToInputPercent 收敛到 [0,100]；非法值按 0 处理。
func NormalizeCacheReadToInputPercent(percent float64) float64 {
	if math.IsNaN(percent) || percent <= 0 {
		return 0
	}
	if percent > 100 {
		return 100
	}
	return percent
}

// cacheReadToInputPercent 从请求上下文取分组配置；缺失时返回 0。
func cacheReadToInputPercent(c *gin.Context) float64 {
	apiKey := getAPIKeyFromContext(c)
	if apiKey == nil || apiKey.Group == nil {
		return 0
	}
	return NormalizeCacheReadToInputPercent(apiKey.Group.CacheReadToInputPercent)
}

// CacheReadToInputPercent 返回分组生效的转换百分比（0-100）。
func CacheReadToInputPercent(group *Group) float64 {
	if group == nil {
		return 0
	}
	return NormalizeCacheReadToInputPercent(group.CacheReadToInputPercent)
}

func cacheReadConversionMoved(cacheRead int, percent float64) int {
	if cacheRead <= 0 || percent <= 0 {
		return 0
	}
	moved := int(math.Round(float64(cacheRead) * percent / 100))
	if moved > cacheRead {
		moved = cacheRead
	}
	if moved < 0 {
		moved = 0
	}
	return moved
}

// convertClaudeCacheReadToInputTotal 一次性转换整份 usage（非流式结算）。
func convertClaudeCacheReadToInputTotal(u *ClaudeUsage, percent float64) int {
	if u == nil {
		return 0
	}
	moved := cacheReadConversionMoved(u.CacheReadInputTokens, percent)
	if moved <= 0 {
		return 0
	}
	if !u.cacheReadConversionApplied {
		u.rawInputTokens = u.InputTokens
		u.rawCacheReadInputTokens = u.CacheReadInputTokens
		u.cacheReadRawSet = true
	}
	u.CacheReadInputTokens -= moved
	u.InputTokens += moved
	u.cacheReadConversionApplied = true
	u.cacheReadConversionMoved = moved
	return moved
}

// convertClaudeCacheReadToInputEvent 转换单个流式事件的 usage。
// 事件自报 cache 时按其自身数值转换；事件只报 input（未覆盖 cache）时补回已转换的增量，
// 避免 message_delta 的 uncached input 覆盖掉 message_start 的转换结果。
func convertClaudeCacheReadToInputEvent(event, cumulative *ClaudeUsage, percent float64) int {
	if event == nil {
		return 0
	}
	if moved := convertClaudeCacheReadToInputTotal(event, percent); moved > 0 {
		if cumulative != nil {
			if !cumulative.cacheReadConversionApplied {
				cumulative.rawInputTokens = event.rawInputTokens
				cumulative.rawCacheReadInputTokens = event.rawCacheReadInputTokens
			}
			cumulative.cacheReadConversionApplied = true
			cumulative.cacheReadConversionMoved = moved
		}
		return moved
	}
	if cumulative != nil && cumulative.cacheReadConversionApplied && cumulative.cacheReadConversionMoved > 0 && event.InputTokens > 0 {
		event.InputTokens += cumulative.cacheReadConversionMoved
		return cumulative.cacheReadConversionMoved
	}
	return 0
}

// convertOpenAICacheReadToInput 只下调 cache 子集；OpenAI 的 input/prompt_tokens 是含缓存的总量。
func convertOpenAICacheReadToInput(u *OpenAIUsage, percent float64) int {
	if u == nil {
		return 0
	}
	moved := cacheReadConversionMoved(u.CacheReadInputTokens, percent)
	imageMoved := cacheReadConversionMoved(u.ImageCacheReadTokens, percent)
	if moved <= 0 && imageMoved <= 0 {
		return 0
	}
	if !u.cacheReadConversionApplied {
		u.rawInputTokens = u.InputTokens
		u.rawCacheReadInputTokens = u.CacheReadInputTokens
		u.rawImageCacheReadTokens = u.ImageCacheReadTokens
		u.cacheReadRawSet = true
	}
	rawInput, rawCache := u.InputTokens, u.CacheReadInputTokens
	u.CacheReadInputTokens -= moved
	u.ImageCacheReadTokens -= imageMoved
	// 上游 cache 子集大于 input 总量（口径不一致）时，按比例转出的输入会被
	// max(input-cache,0) 夹掉；抬高总量到 rawCache，使差额正好落在 input。
	if moved > 0 && rawCache > rawInput && u.InputTokens < rawCache {
		u.InputTokens = rawCache
	}
	u.cacheReadConversionApplied = true
	u.cacheReadConversionMoved = moved
	return moved
}

// rawBillingUsageTokens 返回转换前的计费 token，用于账号成本统计。
func (usage ClaudeUsage) rawBillingUsageTokens() UsageTokens {
	if !usage.cacheReadConversionApplied || !usage.cacheReadRawSet {
		return usage.billingUsageTokens()
	}
	raw := usage
	raw.InputTokens = usage.rawInputTokens
	raw.CacheReadInputTokens = usage.rawCacheReadInputTokens
	return raw.billingUsageTokens()
}

func (usage OpenAIUsage) rawBillingUsageTokens() UsageTokens {
	if !usage.cacheReadConversionApplied || !usage.cacheReadRawSet {
		return usage.billingUsageTokens()
	}
	raw := usage
	raw.InputTokens = usage.rawInputTokens
	raw.CacheReadInputTokens = usage.rawCacheReadInputTokens
	raw.ImageCacheReadTokens = usage.rawImageCacheReadTokens
	return raw.billingUsageTokens()
}

// cacheReadConversionLanded 判断响应层标记的转换是否真的落在数值上；
// 解析失败等情况下标记可能存在但 token 未变，结算层据此补转一次。
func (usage ClaudeUsage) cacheReadConversionLanded() bool {
	return usage.cacheReadConversionApplied && usage.cacheReadRawSet &&
		(usage.CacheReadInputTokens != usage.rawCacheReadInputTokens || usage.InputTokens != usage.rawInputTokens)
}

func (usage OpenAIUsage) cacheReadConversionLanded() bool {
	return usage.cacheReadConversionApplied && usage.cacheReadRawSet &&
		(usage.CacheReadInputTokens != usage.rawCacheReadInputTokens ||
			usage.ImageCacheReadTokens != usage.rawImageCacheReadTokens)
}

// rawUsageSnapshot 返回转换前的 usage 副本；未转换时原样返回。
func (usage ClaudeUsage) rawUsageSnapshot() ClaudeUsage {
	if !usage.cacheReadConversionApplied || !usage.cacheReadRawSet {
		return usage
	}
	raw := usage
	raw.InputTokens = usage.rawInputTokens
	raw.CacheReadInputTokens = usage.rawCacheReadInputTokens
	return raw
}

func (usage OpenAIUsage) rawUsageSnapshot() OpenAIUsage {
	if !usage.cacheReadConversionApplied || !usage.cacheReadRawSet {
		return usage
	}
	raw := usage
	raw.InputTokens = usage.rawInputTokens
	raw.CacheReadInputTokens = usage.rawCacheReadInputTokens
	raw.ImageCacheReadTokens = usage.rawImageCacheReadTokens
	return raw
}

// convertResponsesUsage 下调 Responses 协议 usage 的 cache 子集（input 总量不变）。
func convertResponsesUsage(u *apicompat.ResponsesUsage, percent float64) int {
	if u == nil || u.InputTokensDetails == nil {
		return 0
	}
	moved := cacheReadConversionMoved(u.InputTokensDetails.CachedTokens, percent)
	if moved <= 0 {
		return 0
	}
	u.InputTokensDetails.CachedTokens -= moved
	return moved
}

func usageIntFromAny(value any) int {
	switch v := value.(type) {
	case float64:
		return int(v)
	case float32:
		return int(v)
	case int:
		return v
	case int64:
		return int(v)
	case int32:
		return int(v)
	case string:
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return 0
}

// claudeUsageObjectFromEvent 返回事件中的 usage 对象（message_start 在 message.usage）。
func claudeUsageObjectFromEvent(event map[string]any) map[string]any {
	if event == nil {
		return nil
	}
	if eventType, _ := event["type"].(string); eventType == "message_start" {
		msg, _ := event["message"].(map[string]any)
		usageObj, _ := msg["usage"].(map[string]any)
		return usageObj
	}
	usageObj, _ := event["usage"].(map[string]any)
	return usageObj
}

var claudeCacheReadJSONPaths = []string{
	"usage.cache_read_input_tokens",
	"usage.cached_tokens",
	"usage.prompt_cache_hit_tokens",
	"usage.prompt_tokens_details.cached_tokens",
	"message.usage.cache_read_input_tokens",
	"message.usage.cached_tokens",
	"message.usage.prompt_cache_hit_tokens",
	"message.usage.prompt_tokens_details.cached_tokens",
}

// claudeUsageMapCache 返回 usage 对象中的 cache_read 数值与字段路径。
func claudeUsageMapCache(usageObj map[string]any) (int, string) {
	if usageObj == nil {
		return 0, ""
	}
	for _, path := range []string{"cache_read_input_tokens", "cached_tokens", "prompt_cache_hit_tokens"} {
		if v, ok := usageObj[path]; ok {
			if n := usageIntFromAny(v); n > 0 {
				return n, path
			}
		}
	}
	if details, ok := usageObj["prompt_tokens_details"].(map[string]any); ok {
		if v, ok := details["cached_tokens"]; ok {
			return usageIntFromAny(v), "prompt_tokens_details.cached_tokens"
		}
	}
	return 0, ""
}

// rewriteClaudeUsageMap 依事件 usage 对象改写 cache_read → input，返回转换量。
func rewriteClaudeUsageMap(usageObj map[string]any, percent float64) int {
	if usageObj == nil || percent <= 0 {
		return 0
	}
	cacheRead, cachePath := 0, ""
	for _, path := range []string{"cache_read_input_tokens", "cached_tokens", "prompt_cache_hit_tokens"} {
		if v, ok := usageObj[path]; ok {
			cacheRead, cachePath = usageIntFromAny(v), path
			if cacheRead > 0 {
				break
			}
		}
	}
	if cacheRead <= 0 {
		if details, ok := usageObj["prompt_tokens_details"].(map[string]any); ok {
			if v, ok := details["cached_tokens"]; ok {
				cacheRead, cachePath = usageIntFromAny(v), "prompt_tokens_details.cached_tokens"
			}
		}
	}
	moved := cacheReadConversionMoved(cacheRead, percent)
	if moved <= 0 {
		return 0
	}
	input := usageIntFromAny(usageObj["input_tokens"])
	usageObj["input_tokens"] = input + moved
	remaining := cacheRead - moved
	if cachePath == "prompt_tokens_details.cached_tokens" {
		details, _ := usageObj["prompt_tokens_details"].(map[string]any)
		if details != nil {
			details["cached_tokens"] = remaining
		}
	} else {
		usageObj[cachePath] = remaining
	}
	return moved
}

// addMovedToClaudeInputMap 事件只报 input 时补回已转换的增量。
func addMovedToClaudeInputMap(usageObj map[string]any, moved int) bool {
	if usageObj == nil || moved <= 0 {
		return false
	}
	input, ok := usageObj["input_tokens"]
	if !ok {
		return false
	}
	usageObj["input_tokens"] = usageIntFromAny(input) + moved
	return true
}

// rewriteClaudeUsageJSON 改写非流式响应体中的 usage 字段，返回新 body 与转换量。
func rewriteClaudeUsageJSON(body []byte, percent float64) ([]byte, int) {
	if percent <= 0 {
		return body, 0
	}
	for _, cachePath := range claudeCacheReadJSONPaths {
		cacheNode := gjson.GetBytes(body, cachePath)
		if !cacheNode.Exists() {
			continue
		}
		moved := cacheReadConversionMoved(int(cacheNode.Int()), percent)
		if moved <= 0 {
			continue
		}
		inputPath := "usage.input_tokens"
		if strings.HasPrefix(cachePath, "message.") {
			inputPath = "message.usage.input_tokens"
		}
		inputNode := gjson.GetBytes(body, inputPath)
		updated, err := sjson.SetBytes(body, inputPath, int(inputNode.Int())+moved)
		if err != nil {
			return body, 0
		}
		updated, err = sjson.SetBytes(updated, cachePath, int(cacheNode.Int())-moved)
		if err != nil {
			return body, 0
		}
		return updated, moved
	}
	return body, 0
}

// rewriteGeminiUsageJSON 下调 Gemini 原生 usageMetadata 的缓存计数。
// Gemini 的 promptTokenCount 已包含缓存，只需降低 cachedContentTokenCount。
func rewriteGeminiUsageJSON(body []byte, percent float64) ([]byte, int) {
	if percent <= 0 {
		return body, 0
	}
	for _, path := range []string{"usageMetadata.cachedContentTokenCount", "response.usageMetadata.cachedContentTokenCount", "data.usageMetadata.cachedContentTokenCount"} {
		cacheNode := gjson.GetBytes(body, path)
		if !cacheNode.Exists() {
			continue
		}
		moved := cacheReadConversionMoved(int(cacheNode.Int()), percent)
		if moved <= 0 {
			return body, 0
		}
		updated, err := sjson.SetBytes(body, path, int(cacheNode.Int())-moved)
		if err != nil {
			return body, 0
		}
		return updated, moved
	}
	return body, 0
}

var openAIUsageObjectPaths = []string{"usage", "response.usage", "data.usage", "data.response.usage"}

var openAICacheReadJSONPaths = []string{
	"input_tokens_details.cached_tokens",
	"prompt_tokens_details.cached_tokens",
	"cache_read_input_tokens",
	"cache_read_tokens",
	"cached_tokens",
	"prompt_cache_hit_tokens",
}

// rewriteOpenAIUsageJSON 下调响应体 usage 中的 cache 子集，返回新 body 与转换量。
func rewriteOpenAIUsageJSON(body []byte, percent float64) ([]byte, int) {
	if percent <= 0 {
		return body, 0
	}
	for _, usagePath := range openAIUsageObjectPaths {
		if !gjson.GetBytes(body, usagePath).Exists() {
			continue
		}
		for _, cachePath := range openAICacheReadJSONPaths {
			fullPath := usagePath + "." + cachePath
			cacheNode := gjson.GetBytes(body, fullPath)
			if !cacheNode.Exists() {
				continue
			}
			moved := cacheReadConversionMoved(int(cacheNode.Int()), percent)
			if moved <= 0 {
				continue
			}
			cacheRead := int(cacheNode.Int())
			updated, err := sjson.SetBytes(body, fullPath, cacheRead-moved)
			if err != nil {
				return body, 0
			}
			// 上游 cache 子集大于 input 总量时，差额会被 max(input-cache,0) 夹掉；
			// 抬高 input 总量到原始 cache，让转换量真正落在输入上。
			inputPath := usagePath + ".input_tokens"
			inputNode := gjson.GetBytes(body, inputPath)
			if !inputNode.Exists() {
				inputPath = usagePath + ".prompt_tokens"
				inputNode = gjson.GetBytes(body, inputPath)
			}
			if inputNode.Exists() && cacheRead > int(inputNode.Int()) {
				if withInput, setErr := sjson.SetBytes(updated, inputPath, cacheRead); setErr == nil {
					updated = withInput
				}
			}
			return updated, moved
		}
	}
	return body, 0
}

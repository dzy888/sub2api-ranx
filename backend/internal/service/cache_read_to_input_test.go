//go:build unit

package service

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestConvertClaudeCacheReadToInputTotal(t *testing.T) {
	usage := ClaudeUsage{InputTokens: 100, CacheReadInputTokens: 1000}
	moved := convertClaudeCacheReadToInputTotal(&usage, 25)
	require.Equal(t, 250, moved)
	require.Equal(t, 350, usage.InputTokens)
	require.Equal(t, 750, usage.CacheReadInputTokens)
	require.True(t, usage.cacheReadConversionApplied)

	raw := usage.rawBillingUsageTokens()
	require.Equal(t, 100, raw.InputTokens)
	require.Equal(t, 1000, raw.CacheReadTokens)
}

func TestConvertClaudeCacheReadToInputEventPreservesMovedOnInputOnlyDelta(t *testing.T) {
	cumulative := ClaudeUsage{}
	start := ClaudeUsage{InputTokens: 10, CacheReadInputTokens: 1000}
	require.Equal(t, 200, convertClaudeCacheReadToInputEvent(&start, &cumulative, 20))

	delta := ClaudeUsage{InputTokens: 12}
	require.Equal(t, 200, convertClaudeCacheReadToInputEvent(&delta, &cumulative, 20))
	require.Equal(t, 212, delta.InputTokens)
}

func TestConvertOpenAICacheReadToInputKeepsInputTotal(t *testing.T) {
	usage := OpenAIUsage{InputTokens: 1100, CacheReadInputTokens: 1000}
	moved := convertOpenAICacheReadToInput(&usage, 10)
	require.Equal(t, 100, moved)
	require.Equal(t, 1100, usage.InputTokens)
	require.Equal(t, 900, usage.CacheReadInputTokens)

	raw := usage.rawBillingUsageTokens()
	require.Equal(t, 100, raw.InputTokens)
	require.Equal(t, 1000, raw.CacheReadTokens)
}

func TestConvertOpenAICacheReadToInputCacheAboveInput(t *testing.T) {
	usage := OpenAIUsage{InputTokens: 100, CacheReadInputTokens: 1000}
	moved := convertOpenAICacheReadToInput(&usage, 50)
	require.Equal(t, 500, moved)
	require.Equal(t, 500, usage.CacheReadInputTokens)
	require.Equal(t, 1000, usage.InputTokens)
	require.Equal(t, 500, usage.billingUsageTokens().InputTokens)
	require.Equal(t, 0, usage.rawBillingUsageTokens().InputTokens)
}

func TestRewriteClaudeUsageJSON(t *testing.T) {
	body := []byte(`{"usage":{"input_tokens":10,"cache_read_input_tokens":1000,"output_tokens":5}}`)
	updated, moved := rewriteClaudeUsageJSON(body, 30)
	require.Equal(t, 300, moved)
	var decoded map[string]map[string]int
	require.NoError(t, json.Unmarshal(updated, &decoded))
	require.Equal(t, 310, decoded["usage"]["input_tokens"])
	require.Equal(t, 700, decoded["usage"]["cache_read_input_tokens"])
}

func TestRewriteClaudeUsageMapNestedCachedTokens(t *testing.T) {
	usage := map[string]any{
		"input_tokens":            float64(10),
		"prompt_cache_hit_tokens": float64(500),
	}
	require.Equal(t, 100, rewriteClaudeUsageMap(usage, 20))
	require.Equal(t, 110, usage["input_tokens"])
	require.Equal(t, 400, usage["prompt_cache_hit_tokens"])
}

func TestRewriteOpenAIUsageJSON(t *testing.T) {
	body := []byte(`{"usage":{"prompt_tokens":1100,"prompt_tokens_details":{"cached_tokens":1000}}}`)
	updated, moved := rewriteOpenAIUsageJSON(body, 10)
	require.Equal(t, 100, moved)
	var decoded struct {
		Usage struct {
			PromptTokens int `json:"prompt_tokens"`
			Details      struct {
				Cached int `json:"cached_tokens"`
			} `json:"prompt_tokens_details"`
		} `json:"usage"`
	}
	require.NoError(t, json.Unmarshal(updated, &decoded))
	require.Equal(t, 1100, decoded.Usage.PromptTokens)
	require.Equal(t, 900, decoded.Usage.Details.Cached)
}

func TestRewriteOpenAIUsageJSONCacheAboveInput(t *testing.T) {
	body := []byte(`{"usage":{"prompt_tokens":100,"prompt_tokens_details":{"cached_tokens":1000}}}`)
	updated, moved := rewriteOpenAIUsageJSON(body, 50)
	require.Equal(t, 500, moved)
	require.Contains(t, string(updated), `"prompt_tokens":1000`)
	require.Contains(t, string(updated), `"cached_tokens":500`)
}

func TestRewriteGeminiUsageJSON(t *testing.T) {
	body := []byte(`{"usageMetadata":{"promptTokenCount":1100,"cachedContentTokenCount":1000}}`)
	updated, moved := rewriteGeminiUsageJSON(body, 50)
	require.Equal(t, 500, moved)
	require.Contains(t, string(updated), `"cachedContentTokenCount":500`)
	require.Contains(t, string(updated), `"promptTokenCount":1100`)
}

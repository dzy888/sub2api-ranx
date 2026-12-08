//go:build unit

package service

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Conversion must reach the settled usage log, not only the rendered response.
func TestCacheReadToInputReachesClaudeSettlement(t *testing.T) {
	charge := func(percent float64) *UsageLog {
		usageRepo := &openAIRecordUsageLogRepoStub{inserted: true}
		billingRepo := &openAIRecordUsageBillingRepoStub{result: &UsageBillingApplyResult{Applied: true}}
		svc := newGatewayRecordUsageServiceWithBillingRepoForTest(usageRepo, billingRepo, &openAIRecordUsageUserRepoStub{}, &openAIRecordUsageSubRepoStub{})
		gid := int64(9)
		require.NoError(t, svc.RecordUsage(context.Background(), &RecordUsageInput{
			Result: &ForwardResult{RequestID: "cache_settle_claude", Model: "claude-sonnet-4", Duration: time.Second,
				Usage: ClaudeUsage{InputTokens: 1000, CacheReadInputTokens: 10000, OutputTokens: 10}},
			APIKey:  &APIKey{ID: 501, GroupID: &gid, Group: &Group{ID: gid, Platform: PlatformAnthropic, RateMultiplier: 1, CacheReadToInputPercent: percent}},
			User:    &User{ID: 601},
			Account: &Account{ID: 701, Platform: PlatformAnthropic, Type: AccountTypeOAuth},
		}))
		require.NotNil(t, usageRepo.lastLog)
		return usageRepo.lastLog
	}

	raw, converted := charge(0), charge(20)
	require.Equal(t, 2000, converted.InputTokens-raw.InputTokens)
	require.Equal(t, 2000, raw.CacheReadTokens-converted.CacheReadTokens)
	require.Greater(t, converted.TotalCost, raw.TotalCost)
	require.Greater(t, converted.ActualCost, raw.ActualCost)
	require.InDelta(t, converted.ActualCost, raw.ActualCost*1.878, 0.001)
}

func TestCacheReadToInputReachesOpenAISettlement(t *testing.T) {
	charge := func(percent float64) *UsageLog {
		usageRepo := &openAIRecordUsageLogRepoStub{inserted: true}
		billingRepo := &openAIRecordUsageBillingRepoStub{result: &UsageBillingApplyResult{Applied: true}}
		svc := newOpenAIRecordUsageServiceForTest(usageRepo, &openAIRecordUsageUserRepoStub{}, &openAIRecordUsageSubRepoStub{}, nil)
		svc.usageBillingRepo = billingRepo
		gid := int64(9)
		require.NoError(t, svc.RecordUsage(context.Background(), &OpenAIRecordUsageInput{
			Result: &OpenAIForwardResult{RequestID: "cache_settle_openai", Model: "gpt-5.1",
				Usage: OpenAIUsage{InputTokens: 11000, CacheReadInputTokens: 10000, OutputTokens: 10}},
			APIKey:  &APIKey{ID: 501, GroupID: &gid, Group: &Group{ID: gid, Platform: PlatformOpenAI, RateMultiplier: 1, CacheReadToInputPercent: percent}},
			User:    &User{ID: 601},
			Account: &Account{ID: 701, Platform: PlatformOpenAI, Type: AccountTypeOAuth},
		}))
		require.NotNil(t, usageRepo.lastLog)
		return usageRepo.lastLog
	}

	raw, converted := charge(0), charge(20)
	// The usage log stores uncached input for OpenAI, so moved tokens appear there.
	require.Equal(t, 2000, converted.InputTokens-raw.InputTokens)
	require.Equal(t, 2000, raw.CacheReadTokens-converted.CacheReadTokens)
	require.Greater(t, converted.TotalCost, raw.TotalCost)
	require.Greater(t, converted.ActualCost, raw.ActualCost)
}

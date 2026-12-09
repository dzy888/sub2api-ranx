//go:build integration

package repository

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestAccountPerformancePostgresBilledTextWindow(t *testing.T) {
	ctx := context.Background()
	tx := testEntTx(t)
	client := tx.Client()
	suffix := uuid.NewString()
	user := mustCreateUser(t, client, &service.User{Email: "performance-" + suffix + "@test.invalid"})
	key := mustCreateApiKey(t, client, &service.APIKey{UserID: user.ID, Key: "performance-" + suffix, Name: "synthetic"})
	account := mustCreateAccount(t, client, &service.Account{Name: "performance-" + suffix, Platform: service.PlatformOpenAI})
	empty := mustCreateAccount(t, client, &service.Account{Name: "performance-empty-" + suffix, Platform: service.PlatformOpenAI})
	usage := newUsageLogRepositoryWithSQL(client, tx)
	now := time.Now().UTC().Truncate(time.Second)
	since := now.Add(-60 * time.Minute)

	type sample struct {
		name          string
		at            time.Time
		input, read   int
		write, output int
		duration      int
		ttft          int
		stream        bool
		imageCount    int
		slaExcluded   bool
	}
	add := func(s sample) {
		t.Helper()
		billingMode := "token"
		inserted, err := usage.Create(ctx, &service.UsageLog{
			UserID: user.ID, APIKeyID: key.ID, AccountID: account.ID,
			RequestID: suffix + "-" + s.name, Model: "synthetic-performance",
			InputTokens: s.input, CacheReadTokens: s.read, CacheCreationTokens: s.write,
			OutputTokens: s.output, DurationMs: &s.duration, FirstTokenMs: &s.ttft,
			Stream: s.stream, RateMultiplier: 1, BillingMode: &billingMode, CreatedAt: s.at,
			ImageCount: s.imageCount, SLAExcluded: s.slaExcluded,
		})
		require.NoError(t, err)
		require.True(t, inserted)
	}
	for _, s := range []sample{
		{name: "inclusive-start", at: since, input: 25, read: 50, write: 25, output: 100, duration: 2000, ttft: 500, stream: true},
		{name: "recent-stream", at: now.Add(-4 * time.Minute), input: 100, read: 900, output: 400, duration: 4000, ttft: 1500, stream: true},
		{name: "inclusive-end", at: now, input: 100, output: 60, duration: 2000, ttft: 500},
		{name: "before-window", at: since.Add(-time.Microsecond), read: 999, output: 999, duration: 1000, stream: true},
		{name: "after-window", at: now.Add(time.Microsecond), read: 999, output: 999, duration: 1000, stream: true},
		{name: "image", at: now, read: 999, output: 999, duration: 1000, imageCount: 1},
		{name: "sla-excluded", at: now, read: 999, output: 999, duration: 1000, slaExcluded: true},
		{name: "zero-prompt", at: now},
		{name: "negative-input", at: now, input: -1, read: 10},
		{name: "negative-read", at: now, input: 10, read: -1},
		{name: "negative-write", at: now, input: 10, read: 10, write: -1},
	} {
		add(s)
	}

	metrics, err := readAccountPerformance(ctx, tx, []int64{account.ID, empty.ID}, now)
	require.NoError(t, err)
	got := metrics[account.ID]
	require.Equal(t, 3, got.CacheSamples)
	require.NotNil(t, got.AvgCachePercent)
	require.InDelta(t, 950.0/1200*100, *got.AvgCachePercent, 0.00001)
	require.Equal(t, 3, got.TPSSamples)
	require.Equal(t, 2, got.TTFTSamples)
	require.NotNil(t, got.AvgTPS)
	require.NotNil(t, got.AvgTTFTMs)
	require.InDelta(t, (50.0+100+30)/3, *got.AvgTPS, 0.00001)
	require.InDelta(t, 1000, *got.AvgTTFTMs, 0.00001)
	require.Nil(t, got.DegradationPercent)
	require.Zero(t, got.QualitySamples)
	require.Equal(t, since, got.WindowStart)
	require.Equal(t, now, got.WindowEnd)
	missing := metrics[empty.ID]
	require.Nil(t, missing.AvgCachePercent)
	require.Zero(t, missing.CacheSamples)
	require.Nil(t, missing.AvgTPS)
	require.Nil(t, missing.AvgTTFTMs)
	require.Nil(t, missing.DegradationPercent)

	for _, model := range []string{"synthetic-performance", "other-public-model"} {
		signals, readErr := usage.ReadPrioritySchedulingSignals(ctx, service.PrioritySchedulingQuery{AccountIDs: []int64{account.ID, empty.ID}, Model: model, UsageSince: now.Add(-15 * time.Minute), UsageUntil: now})
		require.NoError(t, readErr)
		for id, expected := range metrics {
			require.NotNil(t, signals[id].Performance)
			require.Equal(t, expected, *signals[id].Performance)
		}
	}

	_, err = tx.ExecContext(ctx, `INSERT INTO settings(key,value) VALUES($1,'15') ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value`, service.SettingKeyAccountPerformanceWindowMinutes)
	require.NoError(t, err)
	metrics, err = readAccountPerformance(ctx, tx, []int64{account.ID}, now)
	require.NoError(t, err)
	got = metrics[account.ID]
	require.Equal(t, now.Add(-15*time.Minute), got.WindowStart)
	require.Equal(t, 2, got.TPSSamples)
	require.Equal(t, 1, got.TTFTSamples)
	require.InDelta(t, 65, *got.AvgTPS, 0.00001)
	require.InDelta(t, 1500, *got.AvgTTFTMs, 0.00001)
	require.Equal(t, 2, got.CacheSamples)
	require.InDelta(t, 900.0/1100*100, *got.AvgCachePercent, 0.00001)

	add(sample{name: "all-cache", at: now, read: 200})
	metrics, err = readAccountPerformance(ctx, tx, []int64{account.ID}, now)
	require.NoError(t, err)
	require.Equal(t, 3, metrics[account.ID].CacheSamples)
	require.InDelta(t, 1100.0/1300*100, *metrics[account.ID].AvgCachePercent, 0.00001)
}

func TestAccountPerformancePostgresCompletedQualityProbeRounds(t *testing.T) {
	ctx := context.Background()
	tx := testEntTx(t)
	suffix := uuid.NewString()
	account := mustCreateAccount(t, tx.Client(), &service.Account{Name: "performance-quality-" + suffix, Platform: service.PlatformOpenAI})
	now := time.Now().UTC().Truncate(time.Second)
	const config = `{"quality":{},"parallel_count":2,"model_ids":["probe-a","probe-b"]}`
	rows, err := tx.QueryContext(ctx, `INSERT INTO scheduled_test_plans(account_id,model_id,cron_expression,enabled,pelican_config,updated_at) VALUES($1,'probe-a','*/30 * * * *',true,$2::jsonb,$3) RETURNING id`, account.ID, config, now.Add(-2*time.Hour))
	require.NoError(t, err)
	require.True(t, rows.Next())
	var plan int64
	require.NoError(t, rows.Scan(&plan))
	require.NoError(t, rows.Close())

	probe := func(round, status, verdict, message, action string, at time.Time, cfg string) {
		t.Helper()
		_, err := tx.ExecContext(ctx, `INSERT INTO scheduled_test_results(plan_id,status,started_at,finished_at,created_at,pelican_config,quality_round_id,quality_action,quality_judgment,error_message) VALUES($1,$2,$3,$4,$5,$6::jsonb,$7,$8,jsonb_build_object('verdict',$9::text),$10)`, plan, status, at, at.Add(time.Second), now.Add(-time.Second), cfg, round, action, verdict, message)
		require.NoError(t, err)
	}
	// Two models × two samples. Partial saves must never count as full rounds.
	for _, round := range []string{"passed", "failed", "transport", "partial", "past15", "old", "future", "stale", "malformed"} {
		count := 4
		if round == "partial" {
			count = 3
		}
		for i := 0; i < count; i++ {
			status, verdict, message, action := "success", "correct", "", "passed"
			at, cfg := now.Add(-time.Minute), config
			if (round == "failed" || round == "partial") && i == 0 {
				status, verdict, message, action = "failed", "incorrect", "state_degraded", "failure_counted:1/2"
			}
			if round == "transport" && i == 0 {
				status, verdict, message, action = "failed", "unknown", "timeout", "inconclusive"
			}
			if round == "past15" {
				at = now.Add(-16 * time.Minute)
			}
			if round == "old" {
				at = now.Add(-61 * time.Minute)
			}
			if round == "future" {
				at = now.Add(time.Second)
			}
			if round == "stale" && i == 0 {
				action = "stale_run"
			}
			if round == "malformed" {
				cfg = `{"parallel_count":"invalid","model_ids":{}}`
			}
			probe(fmt.Sprintf("%s-%s", suffix, round), status, verdict, message, action, at, cfg)
		}
	}
	metrics, err := readAccountPerformance(ctx, tx, []int64{account.ID}, now)
	require.NoError(t, err)
	got := metrics[account.ID]
	require.Equal(t, 3, got.QualitySamples, "60-minute default includes the complete conclusive round older than 15 minutes")
	require.NotNil(t, got.DegradationPercent)
	require.InDelta(t, 100.0/3, *got.DegradationPercent, 0.00001)
	require.Nil(t, got.AvgTPS)
	require.Nil(t, got.AvgTTFTMs)
	_, err = tx.ExecContext(ctx, `INSERT INTO settings(key,value) VALUES($1,'15') ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value`, service.SettingKeyAccountPerformanceWindowMinutes)
	require.NoError(t, err)
	metrics, err = readAccountPerformance(ctx, tx, []int64{account.ID}, now)
	require.NoError(t, err)
	require.Equal(t, 2, metrics[account.ID].QualitySamples)
	require.InDelta(t, 50, *metrics[account.ID].DegradationPercent, 0.00001)
	_, err = tx.ExecContext(ctx, `UPDATE scheduled_test_plans SET enabled=false WHERE id=$1`, plan)
	require.NoError(t, err)
	metrics, err = readAccountPerformance(ctx, tx, []int64{account.ID}, now)
	require.NoError(t, err)
	require.Nil(t, metrics[account.ID].DegradationPercent)
	require.Zero(t, metrics[account.ID].QualitySamples)
}

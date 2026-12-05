package repository

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestLiveLeaseReplacesRegularSlotsAndCountsTowardLimits(t *testing.T) {
	redisServer := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: redisServer.Addr()})
	regular := NewConcurrencyCache(client, 15, 900)
	live, ok := regular.(service.LiveConcurrencyCache)
	require.True(t, ok)
	ctx := context.Background()

	accountAcquired, err := regular.AcquireAccountSlot(ctx, 10, 1, "regular-account")
	require.NoError(t, err)
	require.True(t, accountAcquired)
	userAcquired, err := regular.AcquireUserSlot(ctx, 20, 1, "regular-user")
	require.NoError(t, err)
	require.True(t, userAcquired)

	acquired, err := live.AcquireLiveLease(ctx, 10, 1, 20, 1, 30, 0, "live-lease", true)
	require.NoError(t, err)
	require.True(t, acquired)
	require.NoError(t, regular.ReleaseAccountSlot(ctx, 10, "regular-account"))
	require.NoError(t, regular.ReleaseUserSlot(ctx, 20, "regular-user"))

	accountCount, err := regular.GetAccountConcurrency(ctx, 10)
	require.NoError(t, err)
	require.Equal(t, 1, accountCount)
	userCount, err := regular.GetUserConcurrency(ctx, 20)
	require.NoError(t, err)
	require.Equal(t, 1, userCount)
	accountAcquired, err = regular.AcquireAccountSlot(ctx, 10, 1, "ordinary-blocked")
	require.NoError(t, err)
	require.False(t, accountAcquired)

	refreshed, err := live.RefreshLiveLease(ctx, 10, 20, 30, "live-lease")
	require.NoError(t, err)
	require.True(t, refreshed)
	require.NoError(t, live.ReleaseLiveLease(ctx, 10, 20, 30, "live-lease"))
	accountAcquired, err = regular.AcquireAccountSlot(ctx, 10, 1, "ordinary-allowed")
	require.NoError(t, err)
	require.True(t, accountAcquired)
}

func TestOpenAIHTTPSendPacing(t *testing.T) {
	server := miniredis.RunT(t)
	now := time.Unix(1700000000, 0)
	server.SetTime(now)
	ctx := context.Background()
	newCache := func() *concurrencyCache {
		client := redis.NewClient(&redis.Options{Addr: server.Addr()})
		t.Cleanup(func() { _ = client.Close() })
		return NewConcurrencyCache(client, 15, 60).(*concurrencyCache)
	}
	first, second := newCache(), newCache()
	try := func(cache *concurrencyCache, id int64, delay time.Duration, cooling bool, want time.Duration) {
		t.Helper()
		wait, err := cache.OpenAIHTTPSendPacing(ctx, id, delay, cooling)
		require.NoError(t, err)
		require.Equal(t, want, wait)
	}
	interval := 250 * time.Millisecond
	try(first, 97, interval, false, 0)
	try(second, 97, interval, false, interval)
	try(second, 98, interval, false, 0)
	server.SetTime(now.Add(interval))
	try(second, 97, interval, false, 0)
	try(first, 97, 3*time.Second, true, 0)
	try(second, 97, time.Second, true, 0)
	try(second, 97, interval, false, 3*time.Second)
	server.SetTime(now.Add(interval + 3*time.Second))
	try(second, 97, interval, false, 0)
}

func TestAccountConcurrencyRampAndSharedBackoff(t *testing.T) {
	server := miniredis.RunT(t)
	now := time.Unix(1700000000, 0)
	server.SetTime(now)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	newCache := func() *concurrencyCache {
		cache := NewConcurrencyCache(client, 15, 60).(*concurrencyCache)
		cache.rampAccounts = map[int64]struct{}{96: {}}
		return cache
	}
	first, second := newCache(), newCache()
	ctx := context.Background()
	check := func(c *concurrencyCache, account int64, request string, want bool) {
		t.Helper()
		got, err := c.AcquireAccountSlot(ctx, account, 5, request)
		require.NoError(t, err)
		require.Equal(t, want, got, request)
	}
	for _, id := range []string{"a", "b", "c", "d"} {
		check(first, 96, id, true)
	}
	check(second, 96, "e", false)
	server.SetTime(now.Add(2 * time.Second))
	check(second, 96, "e", true)
	check(second, 96, "f", false)
	require.NoError(t, first.BackoffAccountConcurrency(ctx, 96, 5, 8*time.Second))
	require.NoError(t, second.BackoffAccountConcurrency(ctx, 96, 5, time.Second))
	for _, id := range []string{"a", "b", "c", "d", "e"} {
		require.NoError(t, first.ReleaseAccountSlot(ctx, 96, id))
	}
	server.SetTime(now.Add(10 * time.Second))
	check(second, 96, "g", false)
	check(second, 97, "unconfigured", true)
	server.SetTime(now.Add(11 * time.Second))
	check(second, 96, "g", true)
	check(first, 96, "h", true)
	check(first, 96, "i", false)
	server.SetTime(now.Add(13 * time.Second))
	check(first, 96, "i", true)
	check(second, 96, "j", true)
	server.SetTime(now.Add(15 * time.Second))
	check(second, 96, "k", true)
	check(first, 96, "l", false)
	for _, id := range []string{"g", "h", "i", "j", "k"} {
		require.NoError(t, first.ReleaseAccountSlot(ctx, 96, id))
	}
	server.SetTime(now.Add(45 * time.Second))
	for _, id := range []string{"m", "n", "o", "p"} {
		check(first, 96, id, true)
	}
	check(second, 96, "q", false)
}

func TestLiveLeaseExpiresWithoutRefresh(t *testing.T) {
	redisServer := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: redisServer.Addr()})
	regular := NewConcurrencyCache(client, 15, 900)
	live, ok := regular.(service.LiveConcurrencyCache)
	require.True(t, ok)
	ctx := context.Background()

	acquired, err := live.AcquireLiveLease(ctx, 10, 1, 20, 1, 30, 0, "expired-live", false)
	require.NoError(t, err)
	require.True(t, acquired)

	redisServer.FastForward(61 * time.Second)
	acquired, err = regular.AcquireAccountSlot(ctx, 10, 1, "ordinary-after-expiry")
	require.NoError(t, err)
	require.True(t, acquired)
	refreshed, err := live.RefreshLiveLease(ctx, 10, 20, 30, "expired-live")
	require.NoError(t, err)
	require.False(t, refreshed)
}

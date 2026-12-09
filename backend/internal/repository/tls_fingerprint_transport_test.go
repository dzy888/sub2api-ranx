//go:build unit

package repository

import (
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/tlsfingerprint"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/http2"
)

func TestProfileSupportsHTTP2(t *testing.T) {
	require.False(t, profileSupportsHTTP2(nil))
	require.False(t, profileSupportsHTTP2(&tlsfingerprint.Profile{Name: "node"}))
	require.False(t, profileSupportsHTTP2(&tlsfingerprint.Profile{ALPNProtocols: []string{"http/1.1"}}))
	require.True(t, profileSupportsHTTP2(tlsfingerprint.RustlsProfile()))
}

func TestFingerprintTransportUsesHTTP2ForH2Profiles(t *testing.T) {
	tr, err := buildUpstreamTransportWithTLSFingerprint(poolSettings{}, nil, tlsfingerprint.RustlsProfile())
	require.NoError(t, err)
	_, ok := tr.(*http2.Transport)
	require.True(t, ok, "h2 profile 必须用 http2.Transport，否则 ALPN h2 配 1.1 帧会失败")

	node, err := buildUpstreamTransportWithTLSFingerprint(poolSettings{}, nil, &tlsfingerprint.Profile{Name: "node"})
	require.NoError(t, err)
	_, ok = node.(*http.Transport)
	require.True(t, ok, "http/1.1 profile 仍用 http.Transport")

	// https 代理用不了指纹 dialer，回退 http.Transport（http/1.1）。
	proxyURL, err := url.Parse("https://proxy.example:8443")
	require.NoError(t, err)
	fallback, err := buildUpstreamTransportWithTLSFingerprint(poolSettings{}, proxyURL, tlsfingerprint.RustlsProfile())
	require.NoError(t, err)
	_, ok = fallback.(*http.Transport)
	require.True(t, ok)
}

func TestFingerprintHTTP1ProfileDropsH2ALPN(t *testing.T) {
	profile := tlsfingerprint.RustlsProfile()
	original := append([]string(nil), profile.ALPNProtocols...)

	http1 := fingerprintHTTP1Profile(profile)
	require.NotSame(t, profile, http1)
	require.Nil(t, http1.ALPNProtocols)
	require.False(t, profileSupportsHTTP2(http1))
	require.Equal(t, original, profile.ALPNProtocols, "回退副本不能改到共享的原始 profile")
	require.Equal(t, profile.CipherSuites, http1.CipherSuites, "除 ALPN 外的指纹参数必须保持一致")

	h1Profile := &tlsfingerprint.Profile{Name: "node"}
	require.Same(t, h1Profile, fingerprintHTTP1Profile(h1Profile), "已经不支持 h2 的档不需要复制")
	require.Nil(t, fingerprintHTTP1Profile(nil))
}

func TestTLSFingerprintClientHonorsHTTP2ProxyFallback(t *testing.T) {
	svc := NewHTTPUpstream(nil).(*httpUpstreamService)
	proxyURL := "http://proxy.example:8080"
	profile := tlsfingerprint.RustlsProfile()

	h2Entry, err := svc.getClientEntryWithTLSHeaderTimeout(proxyURL, 1, 1, profile, service.HTTPUpstreamProfileOpenAI, false, false, 0)
	require.NoError(t, err)
	_, ok := h2Entry.client.Transport.(*http2.Transport)
	require.True(t, ok, "回退未激活时指纹客户端走 http2.Transport")

	// 直接置位回退状态，避免依赖阈值/窗口配置。
	state := svc.getOrCreateOpenAIHTTP2FallbackState(proxyURL)
	state.mu.Lock()
	state.fallbackUntil = time.Now().Add(time.Minute)
	state.mu.Unlock()

	h1Entry, err := svc.getClientEntryWithTLSHeaderTimeout(proxyURL, 1, 1, profile, service.HTTPUpstreamProfileOpenAI, false, false, 0)
	require.NoError(t, err)
	_, ok = h1Entry.client.Transport.(*http.Transport)
	require.True(t, ok, "回退激活后必须换成 http/1.1 的 http.Transport")
	require.NotSame(t, h2Entry.client, h1Entry.client, "回退用独立缓存键，不能复用 h2 客户端")

	// 不同代理不受影响。
	other, err := svc.getClientEntryWithTLSHeaderTimeout("http://other.example:8080", 1, 1, profile, service.HTTPUpstreamProfileOpenAI, false, false, 0)
	require.NoError(t, err)
	_, ok = other.client.Transport.(*http2.Transport)
	require.True(t, ok)
}

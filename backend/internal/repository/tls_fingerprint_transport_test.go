//go:build unit

package repository

import (
	"net/http"
	"net/url"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/tlsfingerprint"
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

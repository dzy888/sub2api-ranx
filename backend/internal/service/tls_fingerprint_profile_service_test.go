//go:build unit

package service

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIsTLSFingerprintEnabledCoversOpenAI(t *testing.T) {
	openaiOAuth := &Account{Platform: PlatformOpenAI, Type: AccountTypeOAuth, Extra: map[string]any{"enable_tls_fingerprint": true}}
	require.True(t, openaiOAuth.IsTLSFingerprintEnabled())
	openaiSetup := &Account{Platform: PlatformOpenAI, Type: AccountTypeSetupToken, Extra: map[string]any{"enable_tls_fingerprint": true}}
	require.True(t, openaiSetup.IsTLSFingerprintEnabled())
	openaiAPIKey := &Account{Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Extra: map[string]any{"enable_tls_fingerprint": true}}
	require.False(t, openaiAPIKey.IsTLSFingerprintEnabled())
	anthropic := &Account{Platform: PlatformAnthropic, Type: AccountTypeOAuth, Extra: map[string]any{"enable_tls_fingerprint": true}}
	require.True(t, anthropic.IsTLSFingerprintEnabled())
}

func TestResolveTLSProfilePicksPlatformDefault(t *testing.T) {
	openai := &Account{ID: 1, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Extra: map[string]any{"enable_tls_fingerprint": true}}
	profile := (&TLSFingerprintProfileService{}).ResolveTLSProfile(openai)
	require.NotNil(t, profile)
	require.Contains(t, profile.Name, "rustls")
	require.Contains(t, profile.ALPNProtocols, "h2", "Codex 走 HTTP/2，指纹必须保留 h2")
	require.False(t, profile.EnableGREASE)

	anthropic := &Account{ID: 2, Platform: PlatformAnthropic, Type: AccountTypeOAuth, Extra: map[string]any{"enable_tls_fingerprint": true}}
	node := (&TLSFingerprintProfileService{}).ResolveTLSProfile(anthropic)
	require.NotNil(t, node)
	require.Contains(t, node.Name, "Node.js")

	disabled := &Account{ID: 3, Platform: PlatformOpenAI, Type: AccountTypeOAuth}
	require.Nil(t, (&TLSFingerprintProfileService{}).ResolveTLSProfile(disabled))
	// nil 服务也不能 panic，按平台返回内置默认。
	require.NotNil(t, (*TLSFingerprintProfileService)(nil).ResolveTLSProfile(openai))
}

func TestResolveTLSFingerprintWSProfileDropsALPN(t *testing.T) {
	svc := &OpenAIGatewayService{tlsFPProfileService: &TLSFingerprintProfileService{}}
	account := &Account{ID: 1, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Extra: map[string]any{"enable_tls_fingerprint": true}}
	ws := svc.resolveTLSFingerprintWSProfile(account)
	require.NotNil(t, ws)
	require.Empty(t, ws.ALPNProtocols, "WS 是 HTTP/1.1 Upgrade，不能带 h2")
	require.Equal(t, "rustls 0.23 aws-lc-rs (Codex CLI)", ws.Name)
	require.NotNil(t, svc.resolveTLSFingerprintProfile(account))

	disabled := &Account{ID: 2, Platform: PlatformOpenAI, Type: AccountTypeOAuth}
	require.Nil(t, svc.resolveTLSFingerprintWSProfile(disabled))

	transport, err := newOpenAIWSTransport(ws, nil)
	require.NoError(t, err)
	_, ok := transport.(*http.Transport)
	require.True(t, ok, "WS 必须用 HTTP/1.1 transport")
}

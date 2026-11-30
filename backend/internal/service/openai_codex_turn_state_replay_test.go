//go:build unit

package service

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func newTurnStateReplayService(t *testing.T) *OpenAIGatewayService {
	t.Helper()
	s := &OpenAIGatewayService{}
	s.openaiWSStateStore = NewOpenAIWSStateStore(nil)
	return s
}

func turnStateReplayContext(sessionID string) *gin.Context {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", http.NoBody)
	if sessionID != "" {
		req.Header.Set("session-id", sessionID)
	}
	c.Request = req
	return c
}

func TestCodexTurnStateReplayPerSessionAndAccount(t *testing.T) {
	s := newTurnStateReplayService(t)
	account := &Account{ID: 85, Platform: PlatformOpenAI, Type: AccountTypeOAuth}

	c := turnStateReplayContext("client-session")
	stageCodexFingerprintIDs(c, &codexFingerprintIDs{accountID: 85, sessionID: "converged-session"})

	upstream := http.Header{}
	upstream.Set(openAICodexTurnStateHeader, "state-from-upstream")
	s.bindOpenAICodexTurnStateReplay(c, account, upstream)

	out := http.Header{}
	s.applyOpenAICodexTurnStateReplay(c, account, out)
	require.Equal(t, "state-from-upstream", out.Get(openAICodexTurnStateHeader),
		"同一收敛会话必须回放上游铸造的 turn-state")

	// 客户端自带的值优先。
	clientSet := http.Header{}
	clientSet.Set(openAICodexTurnStateHeader, "client-value")
	s.applyOpenAICodexTurnStateReplay(c, account, clientSet)
	require.Equal(t, "client-value", clientSet.Get(openAICodexTurnStateHeader))

	// 另一个账号不复用这份状态。
	other := &Account{ID: 86, Platform: PlatformOpenAI, Type: AccountTypeOAuth}
	otherOut := http.Header{}
	s.applyOpenAICodexTurnStateReplay(c, other, otherOut)
	require.Empty(t, otherOut.Get(openAICodexTurnStateHeader))

	// 另一个会话也不复用。
	otherSession := turnStateReplayContext("client-session")
	stageCodexFingerprintIDs(otherSession, &codexFingerprintIDs{accountID: 85, sessionID: "another-session"})
	sessionOut := http.Header{}
	s.applyOpenAICodexTurnStateReplay(otherSession, account, sessionOut)
	require.Empty(t, sessionOut.Get(openAICodexTurnStateHeader))
}

func TestCodexTurnStateReplayFallsBackToClientSessionHeader(t *testing.T) {
	s := newTurnStateReplayService(t)
	account := &Account{ID: 85, Platform: PlatformOpenAI, Type: AccountTypeOAuth}

	c := turnStateReplayContext("non-converged-session")
	upstream := http.Header{}
	upstream.Set(openAICodexTurnStateHeader, "state-b")
	s.bindOpenAICodexTurnStateReplay(c, account, upstream)

	out := http.Header{}
	s.applyOpenAICodexTurnStateReplay(c, account, out)
	require.Equal(t, "state-b", out.Get(openAICodexTurnStateHeader))
}

func TestCodexTurnStateReplayRequiresSessionIdentity(t *testing.T) {
	s := newTurnStateReplayService(t)
	account := &Account{ID: 85, Platform: PlatformOpenAI, Type: AccountTypeOAuth}

	c := turnStateReplayContext("")
	upstream := http.Header{}
	upstream.Set(openAICodexTurnStateHeader, "state-c")
	s.bindOpenAICodexTurnStateReplay(c, account, upstream)

	out := http.Header{}
	s.applyOpenAICodexTurnStateReplay(c, account, out)
	require.Empty(t, out.Get(openAICodexTurnStateHeader), "无会话标识时不做回放，避免跨会话串用")
}

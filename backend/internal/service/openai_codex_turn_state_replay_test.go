//go:build unit

package service

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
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

func TestCodexTurnStateIsNotReplayedAcrossHTTPTurns(t *testing.T) {
	s := newTurnStateReplayService(t)
	account := &Account{ID: 85, Platform: PlatformOpenAI, Type: AccountTypeOAuth}

	c := turnStateReplayContext("client-session")
	stageCodexFingerprintIDs(c, &codexFingerprintIDs{accountID: 85, sessionID: "converged-session"})

	upstream := http.Header{}
	upstream.Set(openAICodexTurnStateHeader, "state-from-upstream")
	s.bindOpenAICodexTurnStateReplay(c, account, upstream)

	// 官方 ModelClientSession 将 turn state 限定在当前 turn；HTTP 下一请求
	// 缺少客户端显式 header 时，网关不得从会话缓存补注。
	out := http.Header{}
	s.applyOpenAICodexTurnStateReplay(c, account, out)
	require.Empty(t, out.Get(openAICodexTurnStateHeader))

	// 客户端显式携带的值仍然保留，符合官方请求头透传语义。
	clientSet := http.Header{}
	clientSet.Set(openAICodexTurnStateHeader, "client-value")
	s.applyOpenAICodexTurnStateReplay(c, account, clientSet)
	require.Equal(t, "client-value", clientSet.Get(openAICodexTurnStateHeader))
}

// openai/codex#28002: remote compact may establish the first state for
// sampling, or carry the state already established earlier in the turn.
func TestCodexCompactAndSamplingTurnStateWire(t *testing.T) {
	gin.SetMode(gin.TestMode)
	upstream := &httpUpstreamRecorder{}
	svc := &OpenAIGatewayService{cfg: &config.Config{}, httpUpstream: upstream}
	account := &Account{ID: 85, Platform: PlatformOpenAI, Type: AccountTypeOAuth,
		Status: StatusActive, Schedulable: true, Concurrency: 1,
		Credentials: map[string]any{"access_token": "fixture-token"}}

	const responses = "/openai/v1/responses"
	const compact = responses + "/compact"
	const compactResponse = `{"output":[{"type":"compaction","encrypted_content":"fixture-summary"}],"usage":{"input_tokens":3,"output_tokens":1}}`
	const sseResponse = "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_fixture\",\"output\":[],\"usage\":{\"input_tokens\":3,\"output_tokens\":1}}}\n\n"
	clientState := ""
	for _, step := range []struct {
		name, path, wantState, returnedState string
		newTurn                              bool
	}{
		{"pre-turn compact", compact, "", "compact-first", false},
		{"sampling after compact", responses, "compact-first", "sampling-later", false},
		{"mid-turn compact", compact, "compact-first", "compact-later", false},
		{"first sampling of next turn", responses, "", "new-turn", true},
	} {
		if step.newTurn {
			clientState = ""
		}
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodPost, step.path, http.NoBody)
		c.Request.Header.Set("session-id", "same-client-session")
		if clientState != "" {
			c.Request.Header.Set(openAICodexTurnStateHeader, clientState)
		}
		SetOpenAIClientTransport(c, OpenAIClientTransportHTTP)
		body := `{"model":"gpt-5.6-sol","stream":true,"instructions":"fixture","input":"hello"}`
		contentType, response := "text/event-stream", sseResponse
		wantURL := chatgptCodexURL
		if step.path == compact {
			body = `{"model":"gpt-5.6-sol","instructions":"fixture","input":"hello"}`
			contentType, response = "application/json", compactResponse
			wantURL += "/compact"
		}
		headers := http.Header{"Content-Type": []string{contentType}}
		headers.Set(openAICodexTurnStateHeader, step.returnedState)
		upstream.resp = &http.Response{StatusCode: http.StatusOK, Header: headers, Body: io.NopCloser(strings.NewReader(response))}
		_, err := svc.Forward(context.Background(), c, account, []byte(body))
		require.NoError(t, err, step.name)
		require.Equal(t, wantURL, upstream.lastReq.URL.String(), step.name)
		require.Equal(t, step.wantState, upstream.lastReq.Header.Get(openAICodexTurnStateHeader), step.name)
		state := rec.Result().Header.Get(openAICodexTurnStateHeader)
		require.Equal(t, step.returnedState, state, step.name)
		if step.path == compact {
			require.Contains(t, rec.Body.String(), "fixture-summary", step.name)
		}
		// The Codex client owns first-value-wins for its logical turn.
		if clientState == "" {
			clientState = state
		}
	}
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
	require.Empty(t, out.Get(openAICodexTurnStateHeader), "无会话标识时不做回放")
}

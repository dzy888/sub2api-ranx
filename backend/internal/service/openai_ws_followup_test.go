package service

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type cancelOnBridgeBodyClose struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (b *cancelOnBridgeBodyClose) Close() error {
	err := b.ReadCloser.Close()
	b.cancel()
	return err
}

func TestOpenAIWSHTTPBridgeCompletedUsageSurvivesControlCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := passthroughLifecycleConfig()
	svc := newPassthroughLifecycleService(cfg, newStagedPassthroughConn())
	svc.httpUpstream = &httpUpstreamRecorder{resp: &http.Response{StatusCode: 200, Header: make(http.Header), Body: &cancelOnBridgeBodyClose{
		ReadCloser: io.NopCloser(strings.NewReader("data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_complete_cancel\",\"usage\":{\"input_tokens\":13,\"output_tokens\":5}}}\n\n")), cancel: cancel,
	}}}
	account := passthroughLifecycleAccount()
	account.Extra["openai_apikey_responses_websockets_v2_mode"] = OpenAIWSIngressModeHTTPBridge
	results := make(chan *OpenAIForwardResult, 2)
	turnErrors := make(chan error, 2)
	server, done := startPassthroughLifecycleServer(t, ctx, svc, account, &OpenAIWSIngressHooks{AfterTurn: func(_ int, result *OpenAIForwardResult, err error) { results <- result; turnErrors <- err }})
	defer server.Close()
	client := dialPassthroughLifecycleClient(t, server)
	defer func() { _ = client.CloseNow() }()
	_, err := readPassthroughLifecycleFrame(t, client, 3*time.Second)
	require.NoError(t, err)
	_, err = readPassthroughLifecycleFrame(t, client, 3*time.Second)
	require.Equal(t, coderws.StatusGoingAway, coderws.CloseStatus(err))
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(3 * time.Second):
		t.Fatal("control close did not finish")
	}
	require.NoError(t, <-turnErrors)
	result := <-results
	require.NotNil(t, result)
	require.Equal(t, "resp_complete_cancel", result.RequestID)
	require.Equal(t, 13, result.Usage.InputTokens)
	require.Equal(t, 5, result.Usage.OutputTokens)
	require.Empty(t, results)
}

// Codex rust-v0.174.0, codex-api/src/sse/responses.rs, keeps reading when
// response.completed has no response object.
func TestOpenAIWSManagedIgnoresEmptyCompletedEvents(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cfg := passthroughLifecycleConfig()
	cfg.Gateway.OpenAIFirstOutputTimeoutSeconds = 4
	cfg.Gateway.OpenAIWS.ReadTimeoutSeconds = 4
	upstream := newStagedPassthroughConn()
	svc := newPassthroughLifecycleService(cfg, upstream)
	pool := newOpenAIWSConnPool(cfg)
	pool.setClientDialerForTest(&stagedPassthroughDialer{conn: &ingressDrainTestConn{upstream}})
	defer pool.Close()
	svc.openaiWSPool = pool
	account := passthroughLifecycleAccount()
	account.Extra["openai_apikey_responses_websockets_v2_mode"] = OpenAIWSIngressModeCtxPool
	results := make(chan *OpenAIForwardResult, 1)
	server, _ := startPassthroughLifecycleServer(t, ctx, svc, account, &OpenAIWSIngressHooks{
		AfterTurn: func(_ int, result *OpenAIForwardResult, _ error) { results <- result },
	})
	defer server.Close()
	client := dialPassthroughLifecycleClient(t, server)
	defer func() { _ = client.CloseNow() }()
	requirePassthroughUpstreamWrite(t, upstream, time.Second)
	upstream.Send(`{"type":"response.completed"}`)
	upstream.Send(`{"type":"response.completed","response":null}`)
	upstream.Send(`{"type":"response.completed","response":{"id":"resp_valid","model":"gpt-5","usage":{"input_tokens":3,"output_tokens":2}}}`)
	frame, err := readPassthroughLifecycleFrame(t, client, time.Second)
	require.NoError(t, err)
	require.Contains(t, string(frame), `"id":"resp_valid"`)
	select {
	case result := <-results:
		require.NotNil(t, result)
		require.Equal(t, "resp_valid", result.RequestID)
		require.Equal(t, 3, result.Usage.InputTokens)
		require.Equal(t, 2, result.Usage.OutputTokens)
	case <-ctx.Done():
		t.Fatal("valid completion was not committed")
	}
}

// Wire contract: openai/codex rust-v0.174.0,
// codex-api/src/endpoint/responses_websocket.rs.
func TestOpenAIWSManagedCodexInterrupt(t *testing.T) {
	const created = `{"type":"response.created","response":{"id":"resp_active","model":"gpt-5"}}`
	const completed = `{"type":"response.completed","response":{"id":"resp_active","model":"gpt-5","usage":{"input_tokens":1,"output_tokens":2}}}`
	const interrupt = `{"type":"response.interrupt","response_id":"resp_active","mode":"discard_partial_items"}`
	const accepted = `{"type":"response.interrupt.accepted","response_id":"resp_active"}`
	const stale = `{"type":"response.interrupt.accepted","response_id":"resp_old"}`
	for _, tc := range []struct {
		name   string
		mode   string
		events []string
	}{
		{"ack_first", OpenAIWSIngressModeCtxPool, []string{accepted, completed}},
		{"completion_first", OpenAIWSIngressModeCtxPool, []string{completed, accepted}},
		{"stale_ack_after_completion", OpenAIWSIngressModeCtxPool, []string{completed, stale}},
		{"http_bridge", OpenAIWSIngressModeHTTPBridge, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mode := tc.mode
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			cfg := passthroughLifecycleConfig()
			cfg.Gateway.OpenAIFirstOutputTimeoutSeconds = 4
			cfg.Gateway.OpenAIWS.ReadTimeoutSeconds = 4
			upstream := newStagedPassthroughConn()
			svc := newPassthroughLifecycleService(cfg, upstream)
			pool := newOpenAIWSConnPool(cfg)
			pool.setClientDialerForTest(&stagedPassthroughDialer{conn: &ingressDrainTestConn{upstream}})
			defer pool.Close()
			svc.openaiWSPool = pool
			body, writer := io.Pipe()
			defer func() { _ = writer.Close() }()
			svc.httpUpstream = &contextAwareBridgeUpstream{httpUpstreamRecorder: httpUpstreamRecorder{resp: &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: body}}, writer: writer}
			account := passthroughLifecycleAccount()
			account.Extra["openai_apikey_responses_websockets_v2_mode"] = mode
			server, done := startPassthroughLifecycleServer(t, ctx, svc, account)
			defer server.Close()
			client := dialPassthroughLifecycleClient(t, server)
			defer func() { _ = client.CloseNow() }()

			sendUpstream := func(event string) {
				t.Helper()
				if mode == OpenAIWSIngressModeHTTPBridge {
					_, err := io.WriteString(writer, "data: "+event+"\n\n")
					require.NoError(t, err)
				} else {
					upstream.Send(event)
				}
			}
			if mode == OpenAIWSIngressModeCtxPool {
				requirePassthroughUpstreamWrite(t, upstream, time.Second)
			}
			sendUpstream(created)
			sendUpstream(`{"type":"response.output_text.delta","response_id":"resp_active","delta":"hello"}`)
			frame, err := readPassthroughLifecycleFrame(t, client, time.Second)
			require.NoError(t, err)
			require.Contains(t, string(frame), "response.created")
			frame, err = readPassthroughLifecycleFrame(t, client, time.Second)
			require.NoError(t, err)
			require.Contains(t, string(frame), "response.output_text.delta")
			require.NoError(t, client.Write(ctx, coderws.MessageText, []byte(interrupt)))
			if mode == OpenAIWSIngressModeCtxPool {
				require.JSONEq(t, interrupt, string(requirePassthroughUpstreamWrite(t, upstream, time.Second)))
				for _, event := range tc.events {
					upstream.Send(event)
					frame, err := readPassthroughLifecycleFrame(t, client, time.Second)
					require.NoError(t, err)
					require.JSONEq(t, event, string(frame))
				}
				if tc.events[1] == stale {
					select {
					case proxyErr := <-done:
						var closeErr *OpenAIWSClientCloseError
						require.ErrorAs(t, proxyErr, &closeErr)
						require.Equal(t, coderws.StatusTryAgainLater, closeErr.StatusCode())
					case <-ctx.Done():
						t.Fatal("mismatched acknowledgement did not retire the session")
					}
				} else {
					require.NoError(t, client.Write(ctx, coderws.MessageText, []byte(`{"type":"response.create","model":"gpt-5","input":"next"}`)))
					require.Contains(t, string(requirePassthroughUpstreamWrite(t, upstream, time.Second)), `"type":"response.create"`)
				}
				return
			}
			sendUpstream(completed)
			frame, err = readPassthroughLifecycleFrame(t, client, time.Second)
			require.NoError(t, err)
			require.Contains(t, string(frame), "response.completed")
			select {
			case proxyErr := <-done:
				var closeErr *OpenAIWSClientCloseError
				require.ErrorAs(t, proxyErr, &closeErr)
				require.Equal(t, coderws.StatusGoingAway, closeErr.StatusCode())
			case <-ctx.Done():
				t.Fatal("gateway did not return after consuming the interrupt")
			}
		})
	}
}

func TestOpenAIWSProxyPeerCloseCodesDrainCleanly(t *testing.T) {
	for _, mode := range []string{OpenAIWSIngressModeCtxPool, OpenAIWSIngressModeHTTPBridge, OpenAIWSIngressModePassthrough} {
		for _, code := range []coderws.StatusCode{coderws.StatusNormalClosure, coderws.StatusPolicyViolation, 4001} {
			t.Run(mode+"/"+code.String(), func(t *testing.T) {
				cfg := passthroughLifecycleConfig()
				cfg.Gateway.OpenAIFirstOutputTimeoutSeconds = 60
				cfg.Gateway.OpenAIWS.ReadTimeoutSeconds = 60
				upstream := newStagedPassthroughConn()
				pool := newOpenAIWSConnPool(cfg)
				pool.setClientDialerForTest(&stagedPassthroughDialer{conn: &ingressDrainTestConn{upstream}})
				defer pool.Close()
				svc := newPassthroughLifecycleService(cfg, upstream)
				svc.openaiWSPool = pool
				body, writer := io.Pipe()
				defer func() { _ = writer.Close() }()
				svc.httpUpstream = &contextAwareBridgeUpstream{httpUpstreamRecorder: httpUpstreamRecorder{resp: &http.Response{StatusCode: 200, Header: make(http.Header), Body: body}}, writer: writer}
				account := passthroughLifecycleAccount()
				account.Extra["openai_apikey_responses_websockets_v2_mode"] = mode
				results := make(chan *OpenAIForwardResult, 2)
				turnErrors := make(chan error, 2)
				server, done := startPassthroughLifecycleServer(t, context.Background(), svc, account, &OpenAIWSIngressHooks{AfterTurn: func(_ int, result *OpenAIForwardResult, err error) { results <- result; turnErrors <- err }})
				defer server.Close()
				client := dialPassthroughLifecycleClient(t, server)
				defer func() { _ = client.CloseNow() }()
				if mode != OpenAIWSIngressModeHTTPBridge {
					requirePassthroughUpstreamWrite(t, upstream, time.Second)
				} else {
					_, err := io.WriteString(writer, ": reading\n\n")
					require.NoError(t, err)
				}
				require.NoError(t, client.Close(code, "client ended session"))
				select {
				case err := <-done:
					require.NoError(t, err)
				case <-time.After(4 * time.Second):
					t.Fatal("peer close drain did not finish")
				}
				require.NoError(t, <-turnErrors)
				require.Nil(t, <-results)
				require.Empty(t, results)
				require.Empty(t, turnErrors)
			})
		}
	}
}

type gatedBridgeFailoverUpstream struct {
	httpUpstreamRecorder
	started chan struct{}
	proceed <-chan struct{}
}

func (u *gatedBridgeFailoverUpstream) Do(req *http.Request, proxy string, account int64, concurrency int) (*http.Response, error) {
	close(u.started)
	select {
	case <-u.proceed:
	case <-req.Context().Done():
		return nil, req.Context().Err()
	}
	return u.httpUpstreamRecorder.Do(req, proxy, account, concurrency)
}

func TestOpenAIWSFailoverGateRejectsDepartedClient(t *testing.T) {
	for _, mode := range []string{OpenAIWSIngressModeCtxPool, OpenAIWSIngressModeHTTPBridge, OpenAIWSIngressModePassthrough} {
		for _, departed := range []bool{true, false} {
			name := "live"
			if departed {
				name = "departed"
			}
			t.Run(mode+"/"+name, func(t *testing.T) {
				cfg := passthroughLifecycleConfig()
				cfg.Gateway.OpenAIFirstOutputTimeoutSeconds = 60
				cfg.Gateway.OpenAIWS.ReadTimeoutSeconds = 60
				upstream := newStagedPassthroughConn()
				pool := newOpenAIWSConnPool(cfg)
				pool.setClientDialerForTest(&stagedPassthroughDialer{conn: &ingressDrainTestConn{upstream}})
				defer pool.Close()
				svc := newPassthroughLifecycleService(cfg, upstream)
				svc.openaiWSPool = pool
				proceed := make(chan struct{})
				httpStarted := make(chan struct{})
				svc.httpUpstream = &gatedBridgeFailoverUpstream{httpUpstreamRecorder: httpUpstreamRecorder{resp: &http.Response{StatusCode: 429, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"error":{"type":"rate_limit_error"}}`))}}, started: httpStarted, proceed: proceed}
				account := passthroughLifecycleAccount()
				account.Extra["openai_apikey_responses_websockets_v2_mode"] = mode
				readers := make(chan *openAIWSIngressReader, 1)
				done := make(chan error, 1)
				attempts := atomic.Int32{}
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
					conn, err := coderws.Accept(w, req, nil)
					if err != nil {
						done <- err
						return
					}
					defer func() { _ = conn.CloseNow() }()
					c, _ := gin.CreateTestContext(httptest.NewRecorder())
					c.Request = req
					readers <- openAIWSGetIngressReader(c, conn)
					first := []byte(`{"type":"response.create","model":"gpt-5.1"}`)
					attempts.Add(1)
					err = svc.ProxyResponsesWebSocketFromClient(req.Context(), c, conn, account, "sk-test", first, nil)
					var failover *UpstreamFailoverError
					// Same shared gate as handleWSFailover: preserve the actual
					// error, but never select/forward to another account for a dead reader.
					if errors.As(err, &failover) && OpenAIWSIngressCanFailover(req.Context(), c) {
						attempts.Add(1)
						next := *account
						next.ID++
						next.Extra = map[string]any{"openai_apikey_responses_websockets_v2_mode": OpenAIWSIngressModeHTTPBridge}
						nextSvc := newPassthroughLifecycleService(cfg, newStagedPassthroughConn())
						nextSvc.httpUpstream = &httpUpstreamRecorder{resp: &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_second_account\"}}\n\n"))}}
						_ = nextSvc.ProxyResponsesWebSocketFromClient(req.Context(), c, conn, &next, "sk-test", first, nil)
					}
					done <- err
				}))
				defer server.Close()
				client, _, err := coderws.Dial(context.Background(), "ws"+strings.TrimPrefix(server.URL, "http"), nil)
				require.NoError(t, err)
				defer func() { _ = client.CloseNow() }()
				r := <-readers
				if mode == OpenAIWSIngressModeHTTPBridge {
					<-httpStarted
				} else {
					requirePassthroughUpstreamWrite(t, upstream, time.Second)
				}
				if departed {
					require.NoError(t, client.Close(coderws.StatusNormalClosure, "done"))
					<-r.done
				}
				if mode == OpenAIWSIngressModeHTTPBridge {
					close(proceed)
				} else {
					upstream.Send(`{"type":"error","error":{"code":"rate_limit_exceeded","type":"usage_limit_reached","message":"rate limited"}}`)
				}
				if !departed {
					payload, err := readPassthroughLifecycleFrame(t, client, 3*time.Second)
					require.NoError(t, err)
					require.Contains(t, string(payload), "resp_second_account")
					require.NoError(t, client.Close(coderws.StatusNormalClosure, "done"))
				}
				select {
				case err := <-done:
					var failover *UpstreamFailoverError
					require.ErrorAs(t, err, &failover, "keep substantive upstream failure evidence")
					require.Equal(t, 429, failover.StatusCode)
				case <-time.After(4 * time.Second):
					t.Fatal("account attempts did not stop")
				}
				want := int32(2)
				if departed {
					want = 1
				}
				require.Equal(t, want, attempts.Load())
			})
		}
	}
}

func TestOpenAIWSFailoverGateRejectsControlAndPolicyClose(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	require.True(t, OpenAIWSIngressCanFailover(context.Background(), c))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.False(t, OpenAIWSIngressCanFailover(ctx, c))
	done := make(chan struct{})
	close(done)
	c.Set(openAIWSIngressReaderKey, &openAIWSIngressReader{done: done, err: NewOpenAIWSClientCloseError(coderws.StatusPolicyViolation, "too many pending websocket requests", nil)})
	require.False(t, OpenAIWSIngressCanFailover(context.Background(), c))
}

func TestOpenAIWSFailoverGateRejectsInvalidReaderState(t *testing.T) {
	for _, value := range []any{"invalid", (*openAIWSIngressReader)(nil)} {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Set(openAIWSIngressReaderKey, value)
		require.False(t, OpenAIWSIngressCanFailover(context.Background(), c))
		reader := openAIWSGetIngressReader(c, nil)
		require.Error(t, reader.err)
		select {
		case <-reader.done:
		default:
			t.Fatal("invalid cached state must not start another reader")
		}
		require.Same(t, reader, openAIWSGetIngressReader(c, nil))
	}
}

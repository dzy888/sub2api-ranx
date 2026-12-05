package service

import (
	"net/http"
	"strings"

	"github.com/google/uuid"
)

// Latest Codex HTTP envelope markers. A real Codex client always declares the
// response fields it can omit; relays that only imitate the older handshake are
// easy to separate from the official client on these two headers alone.
const (
	openAICodexExcludeHeader             = "x-codex-exclude"
	openAICodexExcludeValue              = "tools,usage.attribution"
	openAICodexExcludeStreamFieldsHeader = "x-codex-exclude-stream-fields"
	openAICodexExcludeStreamFieldsValue  = "delta.sequence_number,reasoning.added.encrypted_content"
	openAICodexWindowIDSuffix            = ":0"
)

// applyCodexOutboundEnvelope makes the session identity triple self-consistent
// on the wire. A real Codex client always sends session-id, thread-id,
// x-client-request-id and x-codex-window-id together, and the turn metadata
// carries the same values. Builders that only forwarded whichever identity the
// caller happened to send produced mismatched pairs that upstream can correlate
// cheaply.
func applyCodexOutboundEnvelope(h http.Header) {
	if h == nil {
		return
	}
	// The builder-owned underscore header is authoritative: it carries the
	// API-key/account-scoped session. The hyphen form is the client's own value
	// and is only a fallback.
	sessionID := firstNonEmptyHeaderValue(h, "session_id", "session-id", "conversation_id")
	threadID := firstNonEmptyHeaderValue(h, "thread-id")
	if threadID == "" {
		threadID = codexTurnMetadataThreadID(h.Get("x-codex-turn-metadata"))
	}
	if threadID == "" {
		threadID = codexWindowIDThreadID(h.Get("x-codex-window-id"))
	}
	if sessionID == "" {
		sessionID = threadID
	}
	if threadID == "" {
		threadID = sessionID
	}
	if sessionID == "" {
		sessionID = uuid.NewString()
		threadID = sessionID
	}
	windowID := h.Get("x-codex-window-id")
	if codexWindowIDThreadID(windowID) != threadID {
		windowID = threadID + openAICodexWindowIDSuffix
	}
	h.Set("session-id", sessionID)
	h.Set("session_id", sessionID)
	h.Set("thread-id", threadID)
	h.Set("x-client-request-id", threadID)
	h.Set("x-codex-window-id", windowID)
	h.Set(openAICodexExcludeHeader, openAICodexExcludeValue)
	h.Set(openAICodexExcludeStreamFieldsHeader, openAICodexExcludeStreamFieldsValue)
	rewriteCodexTurnMetadataFields(h, map[string]any{
		"session_id": sessionID,
		"thread_id":  threadID,
		"window_id":  windowID,
	})
}

func firstNonEmptyHeaderValue(h http.Header, names ...string) string {
	for _, name := range names {
		if value := strings.TrimSpace(h.Get(name)); value != "" {
			return value
		}
	}
	return ""
}

func codexWindowIDThreadID(window string) string {
	window = strings.TrimSpace(window)
	if window == "" {
		return ""
	}
	thread, _, _ := strings.Cut(window, ":")
	return strings.TrimSpace(thread)
}

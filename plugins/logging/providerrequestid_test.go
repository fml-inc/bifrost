package logging

import (
	"context"
	"testing"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/logstore"
)

func TestProviderRequestID(t *testing.T) {
	withHeaders := func(headers map[string]string) *schemas.BifrostContext {
		ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
		ctx.SetValue(schemas.BifrostContextKeyProviderResponseHeaders, headers)
		return ctx
	}
	long := make([]byte, maxPersistedProviderResponseIDLen+1)
	for i := range long {
		long[i] = 'a'
	}
	cases := []struct {
		name string
		ctx  *schemas.BifrostContext
		want string
	}{
		{name: "anthropic header, any case", ctx: withHeaders(map[string]string{"Request-Id": "req_01", "Content-Type": "text/event-stream"}), want: "req_01"},
		{name: "x-request-id when there is no request-id", ctx: withHeaders(map[string]string{"X-Request-Id": "abc"}), want: "abc"},
		{name: "request-id wins over x-request-id", ctx: withHeaders(map[string]string{"x-request-id": "abc", "request-id": "req_02"}), want: "req_02"},
		{name: "x-oai-request-id when it is the only one, as chatgpt.com sends", ctx: withHeaders(map[string]string{"X-Oai-Request-Id": "3490c5d9", "Cf-Ray": "a67d-ORD"}), want: "3490c5d9"},
		{name: "x-request-id wins over x-oai-request-id", ctx: withHeaders(map[string]string{"x-oai-request-id": "oai", "x-request-id": "abc"}), want: "abc"},
		{name: "a value too long for the column is not recorded", ctx: withHeaders(map[string]string{"request-id": string(long)}), want: ""},
		{name: "no headers on the context", ctx: withHeaders(nil), want: ""},
		{name: "no context", ctx: nil, want: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := providerRequestID(tc.ctx); got != tc.want {
				t.Errorf("providerRequestID = %q, want %q", got, tc.want)
			}
		})
	}

	entry := &logstore.Log{}
	applyProviderRequestID(entry, "")
	if entry.ProviderRequestID != nil {
		t.Errorf("an empty id was recorded")
	}
	applyProviderRequestID(entry, "req_01")
	if entry.ProviderRequestID == nil || *entry.ProviderRequestID != "req_01" {
		t.Errorf("the id was not recorded: %v", entry.ProviderRequestID)
	}
}

// TestPostLLMHookRecordsProviderRequestID drives the hook the way core does, with the provider's
// response headers on the context, and reads the stored row back. Content logging is off, so
// the column is the only place the id can come from.
func TestPostLLMHookRecordsProviderRequestID(t *testing.T) {
	streamRequest := func() *schemas.BifrostRequest {
		return &schemas.BifrostRequest{
			RequestType: schemas.ResponsesStreamRequest,
			ResponsesRequest: &schemas.BifrostResponsesRequest{
				Provider: schemas.Anthropic,
				Model:    "claude-haiku-4-5",
				Params:   &schemas.ResponsesParameters{},
			},
		}
	}
	finalChunk := func(headers map[string]string) *schemas.BifrostResponse {
		responseID := "msg_011ChQENCy5gjziK91snE7MY"
		return &schemas.BifrostResponse{ResponsesStreamResponse: &schemas.BifrostResponsesStreamResponse{
			Response: &schemas.BifrostResponsesResponse{ID: &responseID, Model: "claude-haiku-4-5"},
			ExtraFields: schemas.BifrostResponseExtraFields{
				RequestType:             schemas.ResponsesStreamRequest,
				Provider:                schemas.Anthropic,
				ProviderResponseHeaders: headers,
			},
		}}
	}
	for _, tc := range []struct {
		name string
		// rowID is the id the row is stored under: the request id, or the fallback's own.
		rowID    string
		fallback bool
		// onContext is what the provider left on the context for this attempt.
		onContext map[string]string
		terminal  func() (*schemas.BifrostResponse, *schemas.BifrostError)
		want      string
	}{
		{
			name: "a completed stream", rowID: "req-request-id-stream",
			onContext: map[string]string{"Request-Id": "req_011CZx"},
			terminal:  func() (*schemas.BifrostResponse, *schemas.BifrostError) { return finalChunk(nil), nil },
			want:      "req_011CZx",
		},
		{
			name: "an error response", rowID: "req-request-id-error",
			onContext: map[string]string{"request-id": "req_011CZy", "retry-after": "60"},
			terminal: func() (*schemas.BifrostResponse, *schemas.BifrostError) {
				return nil, &schemas.BifrostError{Error: &schemas.ErrorField{Message: "overloaded"}}
			},
			want: "req_011CZy",
		},
		{
			// Core clears the primary's headers before each fallback (clearCtxForFallback), so a
			// fallback that fails before any response has none: its row must not record an id.
			name: "a fallback that got no response", rowID: "fallback-request-id-none", fallback: true,
			onContext: nil,
			terminal: func() (*schemas.BifrostResponse, *schemas.BifrostError) {
				return nil, &schemas.BifrostError{Error: &schemas.ErrorField{Message: "dial tcp: connection refused"}}
			},
			want: "",
		},
		{
			// The Codex WebSocket relay puts the connection's handshake headers on every turn's
			// final chunk and none on the context.
			name: "headers only on the response itself", rowID: "req-request-id-relay",
			onContext: nil,
			terminal: func() (*schemas.BifrostResponse, *schemas.BifrostError) {
				return finalChunk(map[string]string{"x-request-id": "handshake"}), nil
			},
			want: "",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newTestStore(t)
			disabled := true
			plugin, err := Init(context.Background(), &Config{DisableContentLogging: &disabled}, testLogger{}, store, nil, nil, nil)
			if err != nil {
				t.Fatalf("Init() error = %v", err)
			}
			ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
			if tc.fallback {
				ctx.SetValue(schemas.BifrostContextKeyRequestID, "req-request-id-primary")
				ctx.SetValue(schemas.BifrostContextKeyFallbackRequestID, tc.rowID)
			} else {
				ctx.SetValue(schemas.BifrostContextKeyRequestID, tc.rowID)
			}
			if _, _, err = plugin.PreLLMHook(ctx, streamRequest()); err != nil {
				t.Fatalf("PreLLMHook() error = %v", err)
			}
			if tc.onContext != nil {
				ctx.SetValue(schemas.BifrostContextKeyProviderResponseHeaders, tc.onContext)
			}
			ctx.SetValue(schemas.BifrostContextKeyStreamEndIndicator, true)
			result, bifrostErr := tc.terminal()
			if _, _, err = plugin.PostLLMHook(ctx, result, bifrostErr); err != nil {
				t.Fatalf("PostLLMHook() error = %v", err)
			}
			if err := plugin.Cleanup(); err != nil {
				t.Fatalf("Cleanup() error = %v", err)
			}

			logEntry, err := store.FindByID(context.Background(), tc.rowID)
			if err != nil {
				t.Fatalf("FindByID() error = %v", err)
			}
			got := ""
			if logEntry.ProviderRequestID != nil {
				got = *logEntry.ProviderRequestID
			}
			if got != tc.want {
				t.Fatalf("provider_request_id = %q, want %q", got, tc.want)
			}
		})
	}
}

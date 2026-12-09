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
		name   string
		ctx    *schemas.BifrostContext
		result *schemas.BifrostResponse
		want   string
	}{
		{name: "anthropic header from the context, any case", ctx: withHeaders(map[string]string{"Request-Id": "req_01", "Content-Type": "text/event-stream"}), want: "req_01"},
		{name: "x-request-id when there is no request-id", ctx: withHeaders(map[string]string{"X-Request-Id": "abc"}), want: "abc"},
		{name: "request-id wins over x-request-id", ctx: withHeaders(map[string]string{"x-request-id": "abc", "request-id": "req_02"}), want: "req_02"},
		{name: "passthrough response headers when the context has none", ctx: withHeaders(nil), result: &schemas.BifrostResponse{PassthroughResponse: &schemas.BifrostPassthroughResponse{Headers: map[string]string{"x-request-id": "pt_1"}}}, want: "pt_1"},
		{name: "a value too long for the column is not recorded", ctx: withHeaders(map[string]string{"request-id": string(long)}), want: ""},
		{name: "no headers at all", ctx: nil, result: nil, want: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := providerRequestID(tc.ctx, tc.result); got != tc.want {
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

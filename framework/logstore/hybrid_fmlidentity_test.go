package logstore

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/bytedance/sonic"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// storedObjectFields reads a log's object once it contains marker.
func storedObjectFields(t *testing.T, objects interface {
	Get(ctx context.Context, key string) ([]byte, error)
}, ts time.Time, id, marker string) map[string]string {
	t.Helper()
	ctx := context.Background()
	key := ObjectKey("test", ts, id)
	waitForUploads(t, func() bool {
		data, err := objects.Get(ctx, key)
		return err == nil && strings.Contains(string(data), marker)
	})
	data, err := objects.Get(ctx, key)
	require.NoError(t, err)
	fields := map[string]string{}
	require.NoError(t, sonic.Unmarshal(data, &fields))
	return fields
}

// A partial update merged into a stored object must not reset the request's
// stream flag and retry count, which a partial Log reports as false and 0.
func TestHybrid_FMLIdentitySurvivesASparseUpdate(t *testing.T) {
	hybrid, inner, objStore := newTestHybrid(t)
	defer hybrid.Close(context.Background())
	ctx := context.Background()
	ts := time.Now().UTC()

	input := "the question"
	session := "session-1"
	require.NoError(t, hybrid.CreateIfNotExists(ctx, &Log{
		ID: "sparse", Timestamp: ts, CreatedAt: ts, Object: "responses_stream", Provider: "anthropic", Model: "claude-haiku-5-5",
		Status: "success", Stream: true, NumberOfRetries: 2, SessionID: &session,
		InputHistoryParsed: []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: &input}}},
	}))
	waitForOffload(t, inner, "sparse")
	before := storedObjectFields(t, objStore, ts, "sparse", input)
	require.Equal(t, "true", before["stream"])
	require.Equal(t, "2", before["number_of_retries"])

	// Only the id and the new content, as the realtime transcript correction sends.
	output := "a late correction"
	require.NoError(t, hybrid.BatchUpdate(ctx, []*Log{{
		ID:                  "sparse",
		OutputMessageParsed: &schemas.ChatMessage{Role: schemas.ChatMessageRoleAssistant, Content: &schemas.ChatMessageContent{ContentStr: &output}},
	}}))

	after := storedObjectFields(t, objStore, ts, "sparse", output)
	assert.Equal(t, "true", after["stream"], "a partial update must not reset the stream flag")
	assert.Equal(t, "2", after["number_of_retries"], "a partial update must not reset the retry count")
	assert.Equal(t, "session-1", after["session_id"])
	assert.Equal(t, "sparse", after["id"])
	assert.Equal(t, "responses_stream", after["object_type"])
	assert.Contains(t, after["input_history"], input)
}

// The completion is itself an update: when it carries the stream flag, retry
// count and late identity, the object takes them.
func TestHybrid_FMLIdentityTakesValuesTheCompletionBrings(t *testing.T) {
	hybrid, inner, objStore := newTestHybrid(t)
	defer hybrid.Close(context.Background())
	ctx := context.Background()
	ts := time.Now().UTC()

	input := "the question"
	require.NoError(t, hybrid.CreateIfNotExists(ctx, &Log{
		ID: "late", Timestamp: ts, CreatedAt: ts, Object: "responses_stream", Provider: "anthropic", Model: "claude-haiku-5-5",
		Status:             "processing",
		InputHistoryParsed: []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: &input}}},
	}))
	waitForOffload(t, inner, "late")

	output := "the answer"
	responseID := "msg_01"
	stop := "stop"
	require.NoError(t, hybrid.BatchUpdate(ctx, []*Log{{
		ID: "late", Status: "success", Stream: true, NumberOfRetries: 3,
		ProviderResponseID:  &responseID,
		StopReason:          &stop,
		OutputMessageParsed: &schemas.ChatMessage{Role: schemas.ChatMessageRoleAssistant, Content: &schemas.ChatMessageContent{ContentStr: &output}},
	}}))

	after := storedObjectFields(t, objStore, ts, "late", output)
	assert.Equal(t, "true", after["stream"])
	assert.Equal(t, "3", after["number_of_retries"])
	assert.Equal(t, "msg_01", after["provider_response_id"])
	assert.Equal(t, "stop", after["stop_reason"])
	assert.Equal(t, "success", after["status"])
}

package logstore

import (
	"context"
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// With object storage on, the feed must still list a request, with the metadata that stays
// on the row after its content has moved to the object.
func TestHybrid_ServesFMLRequestMetadataFeed(t *testing.T) {
	hybrid, inner, _ := newTestHybrid(t)
	defer hybrid.Close(context.Background())
	ctx := context.Background()
	ts := time.Now().UTC()

	input := "the question"
	session := "session-1"
	require.NoError(t, hybrid.CreateIfNotExists(ctx, &Log{
		ID: "fed", Timestamp: ts, CreatedAt: ts, Object: "responses_stream", Provider: "anthropic", Model: "claude-haiku-5-5",
		Status: "success", Stream: true, SessionID: &session, PromptTokens: 11, CompletionTokens: 3,
		TokenUsageParsed: &schemas.BifrostLLMUsage{
			PromptTokens: 11, CompletionTokens: 3, TotalTokens: 14,
			PromptTokensDetails:     &schemas.ChatPromptTokensDetails{CachedWriteTokens: 7},
			CompletionTokensDetails: &schemas.ChatCompletionTokensDetails{ReasoningTokens: 2},
		},
		InputHistoryParsed: []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: &input}}},
	}))
	waitForOffload(t, inner, "fed")

	var store LogStore = hybrid
	feed, ok := store.(interface {
		ListFMLRequestMetadata(ctx context.Context, afterSeq int64, limit int) ([]FMLRequestMetadata, error)
	})
	require.True(t, ok, "the hybrid store must expose the feed, or the transport registers no route")

	rows, err := feed.ListFMLRequestMetadata(ctx, 0, 10)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.Equal(t, "fed", rows[0].ID)
	assert.Positive(t, rows[0].Seq)
	assert.True(t, rows[0].Stream)
	require.NotNil(t, rows[0].SessionID)
	assert.Equal(t, "session-1", *rows[0].SessionID)
	// These two are read from token_usage, which must stay on the row when the rest of the
	// request's content is offloaded.
	require.NotNil(t, rows[0].CachedWriteTokens, "token_usage must stay in the database")
	assert.Equal(t, int64(7), *rows[0].CachedWriteTokens)
	require.NotNil(t, rows[0].ReasoningTokens)
	assert.Equal(t, int64(2), *rows[0].ReasoningTokens)

	after, err := feed.ListFMLRequestMetadata(ctx, rows[0].Seq, 10)
	require.NoError(t, err)
	assert.Empty(t, after)
}

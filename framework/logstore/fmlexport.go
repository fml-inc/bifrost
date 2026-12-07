package logstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"gorm.io/gorm"
)

// FML request-metadata feed.
//
// FML copies one metadata record per model request out of the gateway. Two properties make
// that safe, and both live here rather than in the dashboard's log API:
//
//   - The feed returns an explicit allowlist of metadata columns. It never selects prompt,
//     response, tool, or summary columns, so no message content can leave through it.
//   - Rows are paged by fml_export_seq, a number the store assigns each time it inserts or
//     updates a row. A log row is written when its request finishes but is stamped with the
//     time the request started, so a reader paging by timestamp would step past a long
//     request that finishes late. Paging by write order cannot miss it, and a row that is
//     updated later reappears with a higher number.
//
// The sequence is assigned in application code; the database only stores it.

// fmlExportSequencer hands out fml_export_seq values and serializes the log writes that use
// them. A reader that has seen sequence n may assume every lower sequence is either already
// committed or will never be: that holds only if writes commit in the order their sequences
// were allocated, which is what holding the lock across the write guarantees. A failed write
// leaves a gap; a retry draws a fresh, higher number.
//
// The guarantee is per process. Several gateway processes sharing one log database would
// each count from the same starting point, so the feed supports a single writer only.
type fmlExportSequencer struct {
	mu    sync.Mutex
	last  int64
	ready bool
}

// write runs fn while holding the sequencer. fn calls next once per row it writes.
func (q *fmlExportSequencer) write(ctx context.Context, db *gorm.DB, fn func(next func() int64) error) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.ready {
		var highest sql.NullInt64
		row := db.WithContext(ctx).Model(&Log{}).Select("MAX(fml_export_seq)").Row()
		if err := row.Scan(&highest); err != nil {
			return fmt.Errorf("read highest fml_export_seq: %w", err)
		}
		q.last = highest.Int64
		q.ready = true
	}
	return fn(func() int64 {
		q.last++
		return q.last
	})
}

// FMLRequestMetadata is one row of the feed: what a request was, never what it said.
type FMLRequestMetadata struct {
	Seq                int64     `json:"seq"`
	ID                 string    `json:"id"`
	Timestamp          time.Time `json:"timestamp"`
	ObjectType         string    `json:"object,omitempty"`
	Provider           string    `json:"provider"`
	Model              string    `json:"model"`
	ServedModel        *string   `json:"served_model,omitempty"`
	Status             string    `json:"status"`
	StopReason         *string   `json:"stop_reason,omitempty"`
	Stream             bool      `json:"stream"`
	NumberOfRetries    int       `json:"number_of_retries"`
	VirtualKeyID       *string   `json:"virtual_key_id,omitempty"`
	VirtualKeyName     *string   `json:"virtual_key_name,omitempty"`
	SessionID          *string   `json:"session_id,omitempty"`
	AgentCorrelationID *string   `json:"agent_correlation_id,omitempty"`
	ProviderResponseID *string   `json:"provider_response_id,omitempty"`
	UserAgent          *string   `json:"user_agent,omitempty"`
	Latency            *float64  `json:"latency,omitempty"`
	UpstreamLatency    *float64  `json:"upstream_latency,omitempty"`
	OverheadLatency    *float64  `json:"overhead_latency,omitempty"`
	Cost               *float64  `json:"cost,omitempty"`
	PromptTokens       int       `json:"prompt_tokens"`
	CompletionTokens   int       `json:"completion_tokens"`
	CachedReadTokens   int       `json:"cached_read_tokens"`
	CachedWriteTokens  *int64    `json:"cached_write_tokens,omitempty"`
	ReasoningTokens    *int64    `json:"reasoning_tokens,omitempty"`
}

// fmlRequestMetadataColumns is the allowlist. Every column the feed reads is named here;
// nothing is selected with a wildcard, so a content column added to the table later is not
// picked up by accident. token_usage holds token counts and costs only, and is reduced to
// two numbers before it leaves the store.
var fmlRequestMetadataColumns = []string{
	"fml_export_seq",
	"id",
	"timestamp",
	"object_type",
	"provider",
	"model",
	"served_model",
	"status",
	"stop_reason",
	"stream",
	"number_of_retries",
	"virtual_key_id",
	"virtual_key_name",
	"session_id",
	"agent_correlation_id",
	"provider_response_id",
	"user_agent",
	"latency",
	"upstream_latency",
	"overhead_latency",
	"cost",
	"prompt_tokens",
	"completion_tokens",
	"cached_read_tokens",
	"token_usage",
}

// MaxFMLRequestMetadataPage bounds one page of the feed.
const MaxFMLRequestMetadataPage = 1000

type fmlRequestMetadataRow struct {
	Seq                int64     `gorm:"column:fml_export_seq"`
	ID                 string    `gorm:"column:id"`
	Timestamp          time.Time `gorm:"column:timestamp"`
	ObjectType         string    `gorm:"column:object_type"`
	Provider           string    `gorm:"column:provider"`
	Model              string    `gorm:"column:model"`
	ServedModel        *string   `gorm:"column:served_model"`
	Status             string    `gorm:"column:status"`
	StopReason         *string   `gorm:"column:stop_reason"`
	Stream             bool      `gorm:"column:stream"`
	NumberOfRetries    int       `gorm:"column:number_of_retries"`
	VirtualKeyID       *string   `gorm:"column:virtual_key_id"`
	VirtualKeyName     *string   `gorm:"column:virtual_key_name"`
	SessionID          *string   `gorm:"column:session_id"`
	AgentCorrelationID *string   `gorm:"column:agent_correlation_id"`
	ProviderResponseID *string   `gorm:"column:provider_response_id"`
	UserAgent          *string   `gorm:"column:user_agent"`
	Latency            *float64  `gorm:"column:latency"`
	UpstreamLatency    *float64  `gorm:"column:upstream_latency"`
	OverheadLatency    *float64  `gorm:"column:overhead_latency"`
	Cost               *float64  `gorm:"column:cost"`
	PromptTokens       int       `gorm:"column:prompt_tokens"`
	CompletionTokens   int       `gorm:"column:completion_tokens"`
	CachedReadTokens   int       `gorm:"column:cached_read_tokens"`
	TokenUsage         string    `gorm:"column:token_usage"`
}

// fmlTokenUsageDetails reads the two counts the denormalized columns do not carry. Providers
// spell the cache-write count differently in the serialized usage.
type fmlTokenUsageDetails struct {
	PromptTokensDetails *struct {
		CachedWriteTokens *int64 `json:"cached_write_tokens"`
		CacheWriteTokens  *int64 `json:"cache_write_tokens"`
	} `json:"prompt_tokens_details"`
	CompletionTokensDetails *struct {
		ReasoningTokens *int64 `json:"reasoning_tokens"`
	} `json:"completion_tokens_details"`
}

// ListFMLRequestMetadata returns up to limit rows written after afterSeq, in write order.
// Rows written before the fml_export_seq column existed have no sequence and are not
// returned.
func (s *RDBLogStore) ListFMLRequestMetadata(ctx context.Context, afterSeq int64, limit int) ([]FMLRequestMetadata, error) {
	if limit <= 0 || limit > MaxFMLRequestMetadataPage {
		limit = MaxFMLRequestMetadataPage
	}
	var rows []fmlRequestMetadataRow
	err := s.db.WithContext(ctx).
		Table("logs").
		Select(fmlRequestMetadataColumns).
		Where("fml_export_seq > ?", afterSeq).
		Order("fml_export_seq ASC").
		Limit(limit).
		Scan(&rows).Error
	if err != nil {
		return nil, err
	}
	result := make([]FMLRequestMetadata, 0, len(rows))
	for _, row := range rows {
		item := FMLRequestMetadata{
			Seq:                row.Seq,
			ID:                 row.ID,
			Timestamp:          row.Timestamp,
			ObjectType:         row.ObjectType,
			Provider:           row.Provider,
			Model:              row.Model,
			ServedModel:        row.ServedModel,
			Status:             row.Status,
			StopReason:         row.StopReason,
			Stream:             row.Stream,
			NumberOfRetries:    row.NumberOfRetries,
			VirtualKeyID:       row.VirtualKeyID,
			VirtualKeyName:     row.VirtualKeyName,
			SessionID:          row.SessionID,
			AgentCorrelationID: row.AgentCorrelationID,
			ProviderResponseID: row.ProviderResponseID,
			UserAgent:          row.UserAgent,
			Latency:            row.Latency,
			UpstreamLatency:    row.UpstreamLatency,
			OverheadLatency:    row.OverheadLatency,
			Cost:               row.Cost,
			PromptTokens:       row.PromptTokens,
			CompletionTokens:   row.CompletionTokens,
			CachedReadTokens:   row.CachedReadTokens,
		}
		if row.TokenUsage != "" {
			var details fmlTokenUsageDetails
			// A usage record that does not parse costs the two detail counts, not the row.
			if json.Unmarshal([]byte(row.TokenUsage), &details) == nil {
				if details.PromptTokensDetails != nil {
					item.CachedWriteTokens = details.PromptTokensDetails.CachedWriteTokens
					if item.CachedWriteTokens == nil {
						item.CachedWriteTokens = details.PromptTokensDetails.CacheWriteTokens
					}
				}
				if details.CompletionTokensDetails != nil {
					item.ReasoningTokens = details.CompletionTokensDetails.ReasoningTokens
				}
			}
		}
		result = append(result, item)
	}
	return result, nil
}

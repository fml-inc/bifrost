package logstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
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
// A number is never handed out twice, across restarts included. The log rows cannot be the
// record of what has been handed out: retention and stale-row cleanup delete them, and the
// row holding the highest number may be the one deleted. A reader that had already passed
// that number would then never see the request that reused it. So the highest number that
// may have been issued is kept in its own table, fml_export_state, and is written there
// before any number at or below it is used. It is reserved fmlExportSeqBlock at a time, so
// most writes do not touch it; a restart skips whatever was left of the block.
//
// The guarantee is per process. Several gateway processes sharing one log database would
// each count from the same starting point, so the feed supports a single writer only.
type fmlExportSequencer struct {
	mu sync.Mutex
	// last is the highest number handed out by this process, or the point to resume from.
	last int64
	// reserved is the stored high-water mark: no number above it has been handed out.
	reserved int64
	ready    bool
	// beforeRowRead runs before the one read of the log rows that a store without a
	// mark needs. Postgres uses it to make sure the index that serves the read exists.
	beforeRowRead func(ctx context.Context) error
}

// fmlExportSeqBlock is how far past the current need each reservation reaches.
const fmlExportSeqBlock = 1024

// fmlExportStateName is the key of the feed's one row in fml_export_state.
const fmlExportStateName = "request_metadata"

// FMLExportState stores the feed's high-water mark apart from the log rows.
type FMLExportState struct {
	Name        string `gorm:"column:name;primaryKey;type:varchar(64)"`
	ReservedSeq int64  `gorm:"column:reserved_seq;not null"`
}

// TableName sets the table name.
func (FMLExportState) TableName() string { return "fml_export_state" }

// FMLExportSeqFloorEnv names an environment variable holding a number the sequence must
// start above: the cursor of a reader that existed before the mark did. The rows such a
// reader passed may have been deleted before the mark was first stored, and then nothing
// in the store says how far it read. Set it to the reader's cursor for the first start of
// a build that keeps the mark. The store records it when it opens, before any write, so
// one start with it set is enough; it does nothing once the mark is past it, and can be
// left set or removed. The gateway does not start with a value it cannot use.
const FMLExportSeqFloorEnv = "BIFROST_FML_EXPORT_SEQ_FLOOR"

// fmlExportSeqFloor reads FMLExportSeqFloorEnv. Only a variable that is absent is zero. One
// that is present must hold a non-negative integer: a blank value is what a script leaves
// when the cursor it meant to pass expanded to nothing, and treating that as unset would
// quietly drop the protection the operator asked for.
func fmlExportSeqFloor() (int64, error) {
	raw, present := os.LookupEnv(FMLExportSeqFloorEnv)
	if !present {
		return 0, nil
	}
	value := strings.TrimSpace(raw)
	if value == "" {
		return 0, fmt.Errorf("%s is set but empty; give the reader's cursor, or unset the variable", FMLExportSeqFloorEnv)
	}
	floor, err := strconv.ParseInt(value, 10, 64)
	if err != nil || floor < 0 {
		return 0, fmt.Errorf("%s must be a non-negative integer, got %q", FMLExportSeqFloorEnv, raw)
	}
	return floor, nil
}

// storeFMLExportMark writes the mark, and does not return until it would survive a crash.
// It is only ever called with a value above the one stored, by the single writer that
// holds the sequencer.
//
// The mark is the promise that no number at or below it is handed out again, so it has to
// outlive a host crash or power loss. The SQLite store runs in WAL mode with
// synchronous=NORMAL, where a committed transaction can still be lost with the unsynced
// tail of the WAL: the store would reopen at an older mark and reuse numbers a reader has
// passed. So this one write is committed with synchronous=FULL, on a connection held for
// the purpose and set back afterwards. It happens once per reservation block, not per log
// write. On Postgres the same write is made with synchronous_commit on for its transaction.
func storeFMLExportMark(db *gorm.DB, reserved int64) error {
	write := func(tx *gorm.DB) error {
		return tx.Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "name"}},
			DoUpdates: clause.AssignmentColumns([]string{"reserved_seq"}),
		}).Create(&FMLExportState{Name: fmlExportStateName, ReservedSeq: reserved}).Error
	}
	switch db.Dialector.Name() {
	case "sqlite":
		return withSQLiteDurableCommit(db, write)
	case "postgres":
		return withPostgresDurableCommit(db, write)
	default:
		return write(db)
	}
}

// withPostgresDurableCommit runs fn in a transaction that is flushed to disk before its
// commit returns, whatever the session inherited. A database or role can set
// synchronous_commit to off, and a commit acknowledged under that setting can be lost in a
// crash. SET LOCAL lasts for this transaction only, so ordinary log writes keep the commit
// mode they were configured with.
func withPostgresDurableCommit(db *gorm.DB, fn func(tx *gorm.DB) error) error {
	return db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec("SET LOCAL synchronous_commit = on").Error; err != nil {
			return fmt.Errorf("set synchronous_commit for the fml_export_seq mark: %w", err)
		}
		return fn(tx)
	})
}

// withSQLiteDurableCommit runs fn on one connection with synchronous=FULL, so that what fn
// commits is synced to disk before it returns, then puts the connection back to the mode it
// had. If the mode cannot be restored the connection stays at FULL: slower, never less safe.
func withSQLiteDurableCommit(db *gorm.DB, fn func(tx *gorm.DB) error) error {
	return db.Connection(func(conn *gorm.DB) error {
		// Each statement gets a fresh session on the held connection; chaining on conn
		// itself would carry one statement's clauses into the next.
		tx := conn.Session(&gorm.Session{NewDB: true})
		var previous int
		if err := tx.Raw("PRAGMA synchronous").Scan(&previous).Error; err != nil {
			return fmt.Errorf("read the SQLite synchronous mode: %w", err)
		}
		if err := tx.Exec("PRAGMA synchronous = FULL").Error; err != nil {
			return fmt.Errorf("set SQLite synchronous=FULL: %w", err)
		}
		defer tx.Exec(fmt.Sprintf("PRAGMA synchronous = %d", previous))
		return fn(tx)
	})
}

// highestFMLExportSeqOnRows returns the highest number on the log rows, or zero when no
// row carries one. The IS NOT NULL predicate changes nothing about the answer; it is what
// lets the partial index idx_logs_fml_export_seq serve the query. It runs once in a
// store's life, the first time a build that keeps the mark opens it.
func highestFMLExportSeqOnRows(db *gorm.DB) (int64, error) {
	var highest sql.NullInt64
	row := db.Model(&Log{}).Where("fml_export_seq IS NOT NULL").Select("MAX(fml_export_seq)").Row()
	if err := row.Scan(&highest); err != nil {
		return 0, fmt.Errorf("read highest fml_export_seq: %w", err)
	}
	return highest.Int64, nil
}

// errFMLExportSeqExhausted reports that no number is left to hand out. It is returned
// before anything is written: a number that wrapped would never reach a reader.
var errFMLExportSeqExhausted = errors.New("fml_export_seq is exhausted: no sequence number above the current one can be represented")

// reserve stores a high-water mark that covers through, plus a block where one fits.
func (q *fmlExportSequencer) reserve(ctx context.Context, db *gorm.DB, through int64) error {
	reserved := int64(math.MaxInt64)
	if through <= math.MaxInt64-fmlExportSeqBlock {
		reserved = through + fmlExportSeqBlock
	}
	if err := storeFMLExportMark(db.WithContext(ctx), reserved); err != nil {
		return fmt.Errorf("store the fml_export_seq high-water mark: %w", err)
	}
	q.reserved = reserved
	return nil
}

// start works out where the sequence resumes and stores it. The log store calls it when
// it opens, before it serves or writes anything and before any cleanup can delete a row,
// so that what it learns is durable even if the process exits without writing a log row:
// the highest number on a legacy store's rows and a floor given for one start are on
// record for every later start, and a floor that cannot be used stops the gateway from
// starting.
func (q *fmlExportSequencer) start(ctx context.Context, db *gorm.DB) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.prepare(ctx, db)
}

// prepare is start without the lock. write calls it too, for a store that was built
// without going through its constructor.
func (q *fmlExportSequencer) prepare(ctx context.Context, db *gorm.DB) error {
	if q.ready {
		return nil
	}
	db = db.WithContext(ctx)
	// The migration creates the table. A store opened without migrations, as some
	// tests build one, gets it here, so a missing table never costs a log write.
	if !db.Migrator().HasTable(&FMLExportState{}) {
		if err := db.Migrator().CreateTable(&FMLExportState{}); err != nil {
			return fmt.Errorf("create fml_export_state: %w", err)
		}
	}
	var stored FMLExportState
	found := db.Where("name = ?", fmlExportStateName).Limit(1).Find(&stored)
	if found.Error != nil {
		return fmt.Errorf("read the fml_export_seq high-water mark: %w", found.Error)
	}
	floor, err := fmlExportSeqFloor()
	if err != nil {
		return err
	}
	last := max(stored.ReservedSeq, floor)
	if found.RowsAffected == 0 {
		// No mark has ever been stored: this is a new store, or one written by a build
		// that kept none, whose rows are then the only record. Read them once. Every
		// later start finds the mark and does not touch the log table at all.
		if q.beforeRowRead != nil {
			if err := q.beforeRowRead(ctx); err != nil {
				return err
			}
		}
		highest, err := highestFMLExportSeqOnRows(db)
		if err != nil {
			return err
		}
		last = max(last, highest)
	}
	if found.RowsAffected == 0 || last > stored.ReservedSeq {
		if err := storeFMLExportMark(db, last); err != nil {
			return fmt.Errorf("store the fml_export_seq high-water mark: %w", err)
		}
	}
	q.last = last
	q.reserved = last
	q.ready = true
	return nil
}

// write runs fn while holding the sequencer. fn calls next once per row it writes; count is
// how many times it will. Every number fn is expected to draw is covered by the stored mark
// before fn runs, and nothing is written if the mark cannot be stored or the numbers do not
// fit.
func (q *fmlExportSequencer) write(ctx context.Context, db *gorm.DB, count int, fn func(next func() int64) error) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := q.prepare(ctx, db); err != nil {
		return err
	}
	if count < 0 || q.last > math.MaxInt64-int64(count) {
		return errFMLExportSeqExhausted
	}
	if need := q.last + int64(count); need > q.reserved {
		if err := q.reserve(ctx, db, need); err != nil {
			return err
		}
	}
	// A caller that draws more than it declared still gets a covered number: the mark is
	// extended first. If that fails, or no number is left, the write reports it.
	var uncovered error
	err := fn(func() int64 {
		if q.last == math.MaxInt64 {
			if uncovered == nil {
				uncovered = errFMLExportSeqExhausted
			}
			return q.last
		}
		if q.last >= q.reserved {
			if err := q.reserve(ctx, db, q.last+1); err != nil && uncovered == nil {
				uncovered = err
			}
		}
		q.last++
		return q.last
	})
	if err != nil {
		return err
	}
	return uncovered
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

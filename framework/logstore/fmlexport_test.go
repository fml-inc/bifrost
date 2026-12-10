package logstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/maximhq/bifrost/framework/migrator"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

const fmlContentSentinel = "SENTINEL-MESSAGE-CONTENT"

func newFMLExportStore(t *testing.T, name string) *RDBLogStore {
	t.Helper()
	store, err := newSqliteLogStore(context.Background(), &SQLiteConfig{Path: filepath.Join(t.TempDir(), name)}, testLogger{})
	require.NoError(t, err)
	return store
}

func fmlLog(id string, startedAt time.Time) *Log {
	key := "fml-user-user_1"
	session := "session-1"
	response := "msg_" + id
	latency := 1234.5
	cost := 0.01
	return &Log{
		ID:                    id,
		Timestamp:             startedAt,
		CreatedAt:             startedAt,
		Object:                "responses_stream",
		Provider:              "anthropic",
		Model:                 "claude-haiku-4-5",
		Status:                "success",
		Stream:                true,
		VirtualKeyName:        &key,
		SessionID:             &session,
		ProviderResponseID:    &response,
		Latency:               &latency,
		Cost:                  &cost,
		PromptTokens:          100,
		CompletionTokens:      20,
		CachedReadTokens:      60,
		TokenUsage:            `{"prompt_tokens":100,"prompt_tokens_details":{"cached_read_tokens":60,"cached_write_tokens":30},"completion_tokens":20,"completion_tokens_details":{"reasoning_tokens":7}}`,
		InputHistory:          `[{"role":"user","content":"` + fmlContentSentinel + `"}]`,
		ResponsesInputHistory: `[{"role":"user","content":"` + fmlContentSentinel + `"}]`,
		OutputMessage:         `{"role":"assistant","content":"` + fmlContentSentinel + `"}`,
		ResponsesOutput:       `[{"content":"` + fmlContentSentinel + `"}]`,
		ContentSummary:        fmlContentSentinel,
		RawRequest:            fmlContentSentinel,
		RawResponse:           fmlContentSentinel,
	}
}

// unsetFMLExportSeqFloor removes the floor variable for the rest of the test. t.Setenv
// registers the restore; an empty value would not do, because it is rejected.
func unsetFMLExportSeqFloor(t *testing.T) {
	t.Helper()
	t.Setenv(FMLExportSeqFloorEnv, "0")
	require.NoError(t, os.Unsetenv(FMLExportSeqFloorEnv))
}

func fmlIDs(rows []FMLRequestMetadata) []string {
	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		ids = append(ids, row.ID)
	}
	return ids
}

func TestFMLExportSeqMigration(t *testing.T) {
	store := newFMLExportStore(t, "migration.db")
	assert.True(t, store.db.Migrator().HasColumn(&Log{}, "fml_export_seq"), "the migration adds the column")
	assert.True(t, store.db.Migrator().HasIndex(&Log{}, "idx_logs_fml_export_seq"), "the migration adds the index")
	require.NoError(t, migrationAddFMLExportSeqColumn(context.Background(), store.db, testLogger{}), "the migration is idempotent")
}

// A log row is written when its request finishes but carries the time the request started. A
// reader paging by that timestamp steps past a long request that finishes late; the feed must
// still deliver it.
func TestFMLRequestMetadata_DeliversARequestThatFinishesLate(t *testing.T) {
	ctx := context.Background()
	store := newFMLExportStore(t, "late.db")
	base := time.Date(2026, 12, 5, 19, 0, 0, 0, time.UTC)

	// A short request that started at 19:04 finishes, and is written, first.
	require.NoError(t, store.BatchCreateIfNotExists(ctx, []*Log{fmlLog("short", base.Add(4*time.Minute))}))
	first, err := store.ListFMLRequestMetadata(ctx, 0, 10)
	require.NoError(t, err)
	require.Equal(t, []string{"short"}, fmlIDs(first))
	cursor := first[0].Seq

	// The stream that started at 19:00 only finishes now. Its timestamp is older than
	// everything the reader has already consumed.
	require.NoError(t, store.BatchCreateIfNotExists(ctx, []*Log{fmlLog("long", base)}))
	next, err := store.ListFMLRequestMetadata(ctx, cursor, 10)
	require.NoError(t, err)
	require.Equal(t, []string{"long"}, fmlIDs(next), "the late row arrives after the cursor")
	assert.True(t, next[0].Timestamp.Before(first[0].Timestamp), "even though it started earlier")
	assert.Greater(t, next[0].Seq, cursor)
}

// A row first written unfinished reappears, complete, when it is updated.
func TestFMLRequestMetadata_RedeliversAnUpdatedRow(t *testing.T) {
	ctx := context.Background()
	store := newFMLExportStore(t, "update.db")
	started := time.Date(2026, 12, 5, 19, 0, 0, 0, time.UTC)

	partial := fmlLog("request", started)
	partial.Status = "processing"
	partial.CompletionTokens = 0
	require.NoError(t, store.CreateIfNotExists(ctx, partial))
	require.NoError(t, store.CreateIfNotExists(ctx, fmlLog("other", started.Add(time.Minute))))

	first, err := store.ListFMLRequestMetadata(ctx, 0, 10)
	require.NoError(t, err)
	require.Equal(t, []string{"request", "other"}, fmlIDs(first))
	assert.Equal(t, "processing", first[0].Status)
	cursor := first[1].Seq

	require.NoError(t, store.Update(ctx, "request", map[string]any{"status": "success", "completion_tokens": 20}))
	afterUpdate, err := store.ListFMLRequestMetadata(ctx, cursor, 10)
	require.NoError(t, err)
	require.Equal(t, []string{"request"}, fmlIDs(afterUpdate))
	assert.Equal(t, "success", afterUpdate[0].Status)
	assert.Equal(t, 20, afterUpdate[0].CompletionTokens)

	// The batch update path moves the row too.
	cursor = afterUpdate[0].Seq
	require.NoError(t, store.BatchUpdate(ctx, []*Log{{ID: "other", Status: "error"}}))
	afterBatch, err := store.ListFMLRequestMetadata(ctx, cursor, 10)
	require.NoError(t, err)
	require.Equal(t, []string{"other"}, fmlIDs(afterBatch))
	assert.Equal(t, "error", afterBatch[0].Status)

	assert.ErrorIs(t, store.Update(ctx, "missing", map[string]any{"status": "success"}), ErrNotFound)
}

// A reader that has already taken a row must be given it again when a repricing changes
// its cost, or when token usage recovered from object storage is written back to it.
func TestFMLRequestMetadata_RedeliversARepricedOrBackfilledRow(t *testing.T) {
	ctx := context.Background()
	store := newFMLExportStore(t, "reprice.db")
	started := time.Date(2026, 12, 5, 19, 0, 0, 0, time.UTC)
	require.NoError(t, store.CreateIfNotExists(ctx, fmlLog("repriced", started)))
	require.NoError(t, store.CreateIfNotExists(ctx, fmlLog("backfilled", started.Add(time.Minute))))
	require.NoError(t, store.CreateIfNotExists(ctx, fmlLog("untouched", started.Add(2*time.Minute))))

	first, err := store.ListFMLRequestMetadata(ctx, 0, 10)
	require.NoError(t, err)
	require.Len(t, first, 3)
	cursor := first[2].Seq

	require.NoError(t, store.BulkUpdateCost(ctx, map[string]CostUpdate{"repriced": {Total: 0.5, Input: 0.4, Output: 0.1}}))
	afterReprice, err := store.ListFMLRequestMetadata(ctx, cursor, 10)
	require.NoError(t, err)
	require.Equal(t, []string{"repriced"}, fmlIDs(afterReprice))
	require.NotNil(t, afterReprice[0].Cost)
	assert.Equal(t, 0.5, *afterReprice[0].Cost)
	cursor = afterReprice[0].Seq

	recovered := `{"prompt_tokens":100,"prompt_tokens_details":{"cached_read_tokens":60,"cached_write_tokens":45},"completion_tokens":20,"total_tokens":120}`
	require.NoError(t, store.BulkBackfillBillingPayloads(ctx, map[string]BillingPayloadBackfill{"backfilled": {TokenUsage: recovered}}))
	afterBackfill, err := store.ListFMLRequestMetadata(ctx, cursor, 10)
	require.NoError(t, err)
	require.Equal(t, []string{"backfilled"}, fmlIDs(afterBackfill))
	require.NotNil(t, afterBackfill[0].CachedWriteTokens)
	assert.EqualValues(t, 45, *afterBackfill[0].CachedWriteTokens)
}

// An entry handed to BatchUpdate may already carry the row's sequence, because it was read
// from the store or passed to Create earlier. The update must still move the row.
func TestFMLRequestMetadata_BatchUpdateIgnoresASequenceOnTheEntry(t *testing.T) {
	ctx := context.Background()
	store := newFMLExportStore(t, "stale-seq.db")
	entry := fmlLog("request", time.Date(2026, 12, 5, 19, 0, 0, 0, time.UTC))
	require.NoError(t, store.Create(ctx, entry))
	require.NotNil(t, entry.FMLExportSeq, "Create leaves the sequence it drew on the entry")

	first, err := store.ListFMLRequestMetadata(ctx, 0, 10)
	require.NoError(t, err)
	require.Len(t, first, 1)
	cursor := first[0].Seq

	entry.Status = "error"
	require.NoError(t, store.BatchUpdate(ctx, []*Log{entry}))
	after, err := store.ListFMLRequestMetadata(ctx, cursor, 10)
	require.NoError(t, err)
	require.Equal(t, []string{"request"}, fmlIDs(after))
	assert.Equal(t, "error", after[0].Status)
	assert.Greater(t, after[0].Seq, cursor)
}

func TestBuildFMLExportSeqPostgresSQL(t *testing.T) {
	seq := int64(40)
	query, args := buildFMLExportSeqPostgresSQL([]string{"a", "b"}, func() int64 { seq++; return seq })
	assert.Equal(t, "UPDATE logs SET fml_export_seq = v.seq FROM (VALUES ($1::text,$2::bigint),($3::text,$4::bigint)) AS v(id, seq) WHERE logs.id = v.id", query)
	assert.Equal(t, []interface{}{"a", int64(41), "b", int64(42)}, args)
}

// The feed is the one log route published outside the gateway, so nothing a user or model
// wrote may appear in it.
func TestFMLRequestMetadata_CarriesNoMessageContent(t *testing.T) {
	ctx := context.Background()
	store := newFMLExportStore(t, "content.db")
	require.NoError(t, store.CreateIfNotExists(ctx, fmlLog("request", time.Date(2026, 12, 5, 19, 0, 0, 0, time.UTC))))

	var stored Log
	require.NoError(t, store.db.First(&stored, "id = ?", "request").Error)
	require.Contains(t, stored.ContentSummary, fmlContentSentinel, "the row does hold content")

	rows, err := store.ListFMLRequestMetadata(ctx, 0, 10)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	wire, err := json.Marshal(rows)
	require.NoError(t, err)
	assert.NotContains(t, string(wire), fmlContentSentinel)

	var fields []map[string]any
	require.NoError(t, json.Unmarshal(wire, &fields))
	keys := make([]string, 0, len(fields[0]))
	for key := range fields[0] {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	assert.Equal(t, []string{
		"cached_read_tokens", "cached_write_tokens", "completion_tokens", "cost", "id", "latency",
		"model", "number_of_retries", "object", "prompt_tokens", "provider", "provider_response_id",
		"reasoning_tokens", "seq", "session_id", "status", "stream", "timestamp", "virtual_key_name",
	}, keys, "exactly the allowlisted metadata fields")
	for _, column := range fmlRequestMetadataColumns {
		for _, content := range []string{"history", "output", "summary", "raw_", "message", "content", "params", "tools"} {
			assert.False(t, strings.Contains(column, content), "content column %q is in the allowlist", column)
		}
	}

	row := rows[0]
	assert.Equal(t, "msg_request", *row.ProviderResponseID)
	assert.Equal(t, "fml-user-user_1", *row.VirtualKeyName)
	assert.Equal(t, 100, row.PromptTokens)
	assert.Equal(t, 60, row.CachedReadTokens)
	assert.Equal(t, int64(30), *row.CachedWriteTokens)
	assert.Equal(t, int64(7), *row.ReasoningTokens)
}

func TestFMLRequestMetadata_ReadsEitherCacheWriteSpellingAndToleratesBadUsage(t *testing.T) {
	ctx := context.Background()
	store := newFMLExportStore(t, "usage.db")
	started := time.Date(2026, 12, 5, 19, 0, 0, 0, time.UTC)

	openai := fmlLog("openai", started)
	openai.TokenUsage = `{"prompt_tokens_details":{"cache_write_tokens":0},"completion_tokens_details":{}}`
	broken := fmlLog("broken", started)
	broken.TokenUsage = `{not json`
	empty := fmlLog("empty", started)
	empty.TokenUsage = ""
	require.NoError(t, store.BatchCreateIfNotExists(ctx, []*Log{openai, broken, empty}))

	rows, err := store.ListFMLRequestMetadata(ctx, 0, 10)
	require.NoError(t, err)
	require.Equal(t, []string{"openai", "broken", "empty"}, fmlIDs(rows))
	require.NotNil(t, rows[0].CachedWriteTokens)
	assert.Equal(t, int64(0), *rows[0].CachedWriteTokens)
	assert.Nil(t, rows[0].ReasoningTokens)
	assert.Nil(t, rows[1].CachedWriteTokens, "an unreadable usage record costs the detail, not the row")
	assert.Nil(t, rows[2].CachedWriteTokens)
}

func TestFMLRequestMetadata_PagesInWriteOrderAndBoundsThePage(t *testing.T) {
	ctx := context.Background()
	store := newFMLExportStore(t, "paging.db")
	started := time.Date(2026, 12, 5, 19, 0, 0, 0, time.UTC)
	// Written newest-first, so write order is the reverse of timestamp order.
	entries := []*Log{fmlLog("c", started.Add(2*time.Minute)), fmlLog("b", started.Add(time.Minute)), fmlLog("a", started)}
	require.NoError(t, store.BatchCreateIfNotExists(ctx, entries))

	page, err := store.ListFMLRequestMetadata(ctx, 0, 2)
	require.NoError(t, err)
	require.Equal(t, []string{"c", "b"}, fmlIDs(page))
	rest, err := store.ListFMLRequestMetadata(ctx, page[1].Seq, 2)
	require.NoError(t, err)
	require.Equal(t, []string{"a"}, fmlIDs(rest))
	none, err := store.ListFMLRequestMetadata(ctx, rest[0].Seq, 2)
	require.NoError(t, err)
	assert.Empty(t, none)

	all, err := store.ListFMLRequestMetadata(ctx, 0, 0)
	require.NoError(t, err)
	assert.Len(t, all, 3, "a non-positive limit falls back to the maximum page")
}

// A restarted gateway continues the sequence instead of reusing numbers a reader has passed.
func TestFMLExportSequence_ContinuesAfterRestartAndIgnoresUnsequencedRows(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "restart.db")
	started := time.Date(2026, 12, 5, 19, 0, 0, 0, time.UTC)

	store, err := newSqliteLogStore(ctx, &SQLiteConfig{Path: path}, testLogger{})
	require.NoError(t, err)
	// A row from before the column existed has no sequence.
	legacy := fmlLog("legacy", started)
	require.NoError(t, store.db.Omit("fml_export_seq").Create(legacy).Error)
	require.NoError(t, store.CreateIfNotExists(ctx, fmlLog("first", started)))
	before, err := store.ListFMLRequestMetadata(ctx, 0, 10)
	require.NoError(t, err)
	require.Equal(t, []string{"first"}, fmlIDs(before), "an unsequenced row is not part of the feed")
	require.NoError(t, store.Close(ctx))

	reopened, err := newSqliteLogStore(ctx, &SQLiteConfig{Path: path}, testLogger{})
	require.NoError(t, err)
	require.NoError(t, reopened.CreateIfNotExists(ctx, fmlLog("second", started)))
	after, err := reopened.ListFMLRequestMetadata(ctx, before[0].Seq, 10)
	require.NoError(t, err)
	require.Equal(t, []string{"second"}, fmlIDs(after))
	assert.Greater(t, after[0].Seq, before[0].Seq)
}

// The row holding the highest number can be deleted by cleanup after a reader has passed it.
// A restarted gateway must not hand that number out again: the reader asks for rows after
// it, and would never see the request that reused it.
func TestFMLExportSequence_DoesNotReuseANumberWhoseRowWasDeleted(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "deleted.db")
	started := time.Date(2026, 12, 5, 19, 0, 0, 0, time.UTC)

	store, err := newSqliteLogStore(ctx, &SQLiteConfig{Path: path}, testLogger{})
	require.NoError(t, err)
	require.NoError(t, store.CreateIfNotExists(ctx, fmlLog("kept", started)))
	stale := fmlLog("stale", started)
	stale.Status = "processing"
	require.NoError(t, store.CreateIfNotExists(ctx, stale))

	// The reader copies everything and remembers the highest number it saw.
	read, err := store.ListFMLRequestMetadata(ctx, 0, 10)
	require.NoError(t, err)
	require.Equal(t, []string{"kept", "stale"}, fmlIDs(read))
	cursor := read[len(read)-1].Seq

	// Cleanup deletes the row with the highest number, then the gateway restarts.
	require.NoError(t, store.Flush(ctx, started.Add(time.Hour)))
	left, err := store.ListFMLRequestMetadata(ctx, 0, 10)
	require.NoError(t, err)
	require.Equal(t, []string{"kept"}, fmlIDs(left))
	require.NoError(t, store.Close(ctx))

	reopened, err := newSqliteLogStore(ctx, &SQLiteConfig{Path: path}, testLogger{})
	require.NoError(t, err)
	require.NoError(t, reopened.CreateIfNotExists(ctx, fmlLog("next", started)))
	after, err := reopened.ListFMLRequestMetadata(ctx, cursor, 10)
	require.NoError(t, err)
	require.Equal(t, []string{"next"}, fmlIDs(after), "the request after the restart is delivered")
	assert.Greater(t, after[0].Seq, cursor)
}

// The same, when every sequenced row is gone: an empty table must not restart the count.
func TestFMLExportSequence_SurvivesAnEmptiedTable(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "emptied.db")
	started := time.Date(2026, 12, 5, 19, 0, 0, 0, time.UTC)

	store, err := newSqliteLogStore(ctx, &SQLiteConfig{Path: path}, testLogger{})
	require.NoError(t, err)
	require.NoError(t, store.BatchCreateIfNotExists(ctx, []*Log{fmlLog("a", started), fmlLog("b", started)}))
	read, err := store.ListFMLRequestMetadata(ctx, 0, 10)
	require.NoError(t, err)
	cursor := read[len(read)-1].Seq
	require.NoError(t, store.DeleteLogs(ctx, []string{"a", "b"}))
	require.NoError(t, store.Close(ctx))

	reopened, err := newSqliteLogStore(ctx, &SQLiteConfig{Path: path}, testLogger{})
	require.NoError(t, err)
	require.NoError(t, reopened.CreateIfNotExists(ctx, fmlLog("c", started)))
	after, err := reopened.ListFMLRequestMetadata(ctx, cursor, 10)
	require.NoError(t, err)
	require.Equal(t, []string{"c"}, fmlIDs(after))
}

// A store written by a build that kept no mark has rows above it. The count resumes from
// the rows, and a mark is stored before the next number is used.
func TestFMLExportSequence_AdoptsRowsWrittenBeforeTheMarkExisted(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "adopted.db")
	started := time.Date(2026, 12, 5, 19, 0, 0, 0, time.UTC)

	// What the previous build left: a sequenced row and no mark.
	legacy, err := newSqliteLogStore(ctx, &SQLiteConfig{Path: path}, testLogger{})
	require.NoError(t, err)
	old := fmlLog("old", started)
	seq := int64(5000)
	old.FMLExportSeq = &seq
	require.NoError(t, legacy.db.Create(old).Error)
	require.NoError(t, legacy.db.Where("name = ?", fmlExportStateName).Delete(&FMLExportState{}).Error)
	require.NoError(t, legacy.Close(ctx))

	store, err := newSqliteLogStore(ctx, &SQLiteConfig{Path: path}, testLogger{})
	require.NoError(t, err)
	var opened FMLExportState
	require.NoError(t, store.db.Where("name = ?", fmlExportStateName).First(&opened).Error)
	assert.GreaterOrEqual(t, opened.ReservedSeq, seq, "the mark is stored when the store opens")
	require.NoError(t, store.CreateIfNotExists(ctx, fmlLog("new", started)))

	after, err := store.ListFMLRequestMetadata(ctx, seq, 10)
	require.NoError(t, err)
	require.Equal(t, []string{"new"}, fmlIDs(after))
	var state FMLExportState
	require.NoError(t, store.db.Where("name = ?", fmlExportStateName).First(&state).Error)
	assert.GreaterOrEqual(t, state.ReservedSeq, after[0].Seq, "the stored mark covers every number handed out")
}

// Upgrading from a build that kept no mark: the reader has passed the highest row, the
// migration runs, and cleanup deletes that row before the first new write. The number must
// already be on record by then.
func TestFMLExportSequence_UpgradeRecordsTheHighestRowBeforeCleanupCanDeleteIt(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "upgrade.db")
	started := time.Date(2026, 12, 5, 19, 0, 0, 0, time.UTC)

	// The store as the previous build left it: sequenced rows, no state table, and the
	// migration not yet applied.
	legacy, err := newSqliteLogStore(ctx, &SQLiteConfig{Path: path}, testLogger{})
	require.NoError(t, err)
	require.NoError(t, legacy.db.Migrator().DropTable(&FMLExportState{}))
	require.NoError(t, legacy.db.Table(migrator.DefaultOptions.TableName).Where("id = ?", "fml_export_state_init").Delete(nil).Error)
	for index, id := range []string{"kept", "stale"} {
		row := fmlLog(id, started)
		seq := int64(72 + index)
		row.FMLExportSeq = &seq
		if id == "stale" {
			row.Status = "processing"
		}
		require.NoError(t, legacy.db.Create(row).Error)
	}
	require.NoError(t, legacy.Close(ctx))
	const cursor = int64(73) // the reader has copied through the highest row

	// The new build starts: the migration runs, then startup cleanup removes the highest
	// row before anything new is written.
	store, err := newSqliteLogStore(ctx, &SQLiteConfig{Path: path}, testLogger{})
	require.NoError(t, err)
	require.NoError(t, store.Flush(ctx, started.Add(time.Hour)))

	require.NoError(t, store.CreateIfNotExists(ctx, fmlLog("next", started)))
	after, err := store.ListFMLRequestMetadata(ctx, cursor, 10)
	require.NoError(t, err)
	require.Equal(t, []string{"next"}, fmlIDs(after), "the first request after the upgrade is delivered")
}

// Once a mark is stored, opening the store does not read the log rows again: the mark is
// the record. This is what keeps a later start off the log table.
func TestFMLExportSequence_AStoredMarkIsNotReadFromRowsAgain(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "mark-only.db")
	store, err := newSqliteLogStore(ctx, &SQLiteConfig{Path: path}, testLogger{})
	require.NoError(t, err)
	var first FMLExportState
	require.NoError(t, store.db.Where("name = ?", fmlExportStateName).First(&first).Error, "a new store gets its mark when it opens")
	require.NoError(t, store.Close(ctx))

	reopened, err := newSqliteLogStore(ctx, &SQLiteConfig{Path: path}, testLogger{})
	require.NoError(t, err)
	reads := 0
	probe := fmlExportSequencer{beforeRowRead: func(context.Context) error { reads++; return nil }}
	require.NoError(t, probe.start(ctx, reopened.db))
	assert.Zero(t, reads)
}

// Rows a reader passed can have been deleted before the mark was ever stored. Nothing in the
// store records them, so the operator supplies the reader's cursor as a floor.
func TestFMLExportSequence_StartsAboveAConfiguredFloor(t *testing.T) {
	ctx := context.Background()
	started := time.Date(2026, 12, 5, 19, 0, 0, 0, time.UTC)

	t.Setenv(FMLExportSeqFloorEnv, "5000")
	store := newFMLExportStore(t, "floor.db")
	require.NoError(t, store.CreateIfNotExists(ctx, fmlLog("a", started)))
	rows, err := store.ListFMLRequestMetadata(ctx, 5000, 10)
	require.NoError(t, err)
	require.Equal(t, []string{"a"}, fmlIDs(rows))

	// A floor below the mark changes nothing, so it is safe to leave set.
	t.Setenv(FMLExportSeqFloorEnv, "10")
	lowerPath := filepath.Join(t.TempDir(), "floor-lower.db")
	seeded, err := newSqliteLogStore(ctx, &SQLiteConfig{Path: lowerPath}, testLogger{})
	require.NoError(t, err)
	seq := int64(900)
	old := fmlLog("old", started)
	old.FMLExportSeq = &seq
	require.NoError(t, seeded.db.Create(old).Error)
	// A legacy store: rows, and no mark yet.
	require.NoError(t, seeded.db.Where("name = ?", fmlExportStateName).Delete(&FMLExportState{}).Error)
	require.NoError(t, seeded.Close(ctx))
	lower, err := newSqliteLogStore(ctx, &SQLiteConfig{Path: lowerPath}, testLogger{})
	require.NoError(t, err)
	require.NoError(t, lower.CreateIfNotExists(ctx, fmlLog("b", started)))
	rows, err = lower.ListFMLRequestMetadata(ctx, 900, 10)
	require.NoError(t, err)
	require.Equal(t, []string{"b"}, fmlIDs(rows))

	// A floor that is not a number stops the store from opening instead of being ignored.
	t.Setenv(FMLExportSeqFloorEnv, "seventy-three")
	badPath := filepath.Join(t.TempDir(), "floor-bad.db")
	_, err = newSqliteLogStore(ctx, &SQLiteConfig{Path: badPath}, testLogger{})
	require.ErrorContains(t, err, FMLExportSeqFloorEnv)
	// So does one that is present but blank: that is a cursor that expanded to nothing,
	// not a request for no floor.
	for _, blank := range []string{"", "   ", "\t"} {
		t.Setenv(FMLExportSeqFloorEnv, blank)
		_, err = newSqliteLogStore(ctx, &SQLiteConfig{Path: badPath}, testLogger{})
		require.ErrorContains(t, err, "is set but empty", "value %q", blank)
	}
	// The failed open released its pool: with the value corrected, the same file opens.
	unsetFMLExportSeqFloor(t)
	retried, err := newSqliteLogStore(ctx, &SQLiteConfig{Path: badPath}, testLogger{})
	require.NoError(t, err)
	require.NoError(t, retried.Close(ctx))
}

// Opening the store reads the highest number on the rows. That read must be served by the
// partial index, not by a scan of the log table.
func TestFMLExportSequence_StartupReadUsesTheSequenceIndex(t *testing.T) {
	store := newFMLExportStore(t, "plan.db")
	query := store.db.ToSQL(func(tx *gorm.DB) *gorm.DB {
		var highest sql.NullInt64
		return tx.Model(&Log{}).Where("fml_export_seq IS NOT NULL").Select("MAX(fml_export_seq)").Scan(&highest)
	})
	rows, err := store.db.Raw("EXPLAIN QUERY PLAN " + query).Rows()
	require.NoError(t, err)
	defer rows.Close()
	var plan strings.Builder
	for rows.Next() {
		var id, parent, unused int
		var detail string
		require.NoError(t, rows.Scan(&id, &parent, &unused, &detail))
		plan.WriteString(detail + "\n")
	}
	assert.Contains(t, plan.String(), "idx_logs_fml_export_seq")
}

// The operator sets the floor for one start. If that process exits before it writes a log
// row, the floor must already be on record: the next start, without the variable, has
// nothing else to go by.
func TestFMLExportSequence_AFloorIsRecordedEvenIfNothingIsWritten(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "floor-restart.db")
	started := time.Date(2026, 12, 5, 19, 0, 0, 0, time.UTC)
	const cursor = int64(73) // a legacy reader's cursor; no row survives to show it

	t.Setenv(FMLExportSeqFloorEnv, "73")
	store, err := newSqliteLogStore(ctx, &SQLiteConfig{Path: path}, testLogger{})
	require.NoError(t, err)
	require.NoError(t, store.Close(ctx))

	unsetFMLExportSeqFloor(t)
	reopened, err := newSqliteLogStore(ctx, &SQLiteConfig{Path: path}, testLogger{})
	require.NoError(t, err)
	require.NoError(t, reopened.CreateIfNotExists(ctx, fmlLog("next", started)))
	rows, err := reopened.ListFMLRequestMetadata(ctx, cursor, 10)
	require.NoError(t, err)
	require.Equal(t, []string{"next"}, fmlIDs(rows))
}

// At the top of the range there is no number left. The write must fail before it touches
// the mark or the rows, not wrap around to a number no reader will reach.
func TestFMLExportSequence_RefusesToWrapAround(t *testing.T) {
	ctx := context.Background()
	started := time.Date(2026, 12, 5, 19, 0, 0, 0, time.UTC)
	mark := func(store *RDBLogStore) int64 {
		var state FMLExportState
		require.NoError(t, store.db.Where("name = ?", fmlExportStateName).First(&state).Error)
		return state.ReservedSeq
	}
	count := func(store *RDBLogStore) int64 {
		var rows int64
		require.NoError(t, store.db.Model(&Log{}).Count(&rows).Error)
		return rows
	}

	// Nothing left at all.
	t.Setenv(FMLExportSeqFloorEnv, strconv.FormatInt(math.MaxInt64, 10))
	full := newFMLExportStore(t, "exhausted.db")
	require.Equal(t, int64(math.MaxInt64), mark(full))
	require.ErrorIs(t, full.CreateIfNotExists(ctx, fmlLog("a", started)), errFMLExportSeqExhausted)
	require.ErrorIs(t, full.BatchCreateIfNotExists(ctx, []*Log{fmlLog("b", started)}), errFMLExportSeqExhausted)
	assert.Equal(t, int64(0), count(full), "no row is written")
	assert.Equal(t, int64(math.MaxInt64), mark(full))

	// Two left: a reservation block does not fit, so the mark stops at the maximum
	// instead of going negative, and a batch of three is refused whole.
	t.Setenv(FMLExportSeqFloorEnv, strconv.FormatInt(math.MaxInt64-2, 10))
	nearly := newFMLExportStore(t, "nearly.db")
	require.ErrorIs(t, nearly.BatchCreateIfNotExists(ctx, []*Log{fmlLog("a", started), fmlLog("b", started), fmlLog("c", started)}), errFMLExportSeqExhausted)
	assert.Equal(t, int64(0), count(nearly))
	require.NoError(t, nearly.BatchCreateIfNotExists(ctx, []*Log{fmlLog("d", started), fmlLog("e", started)}))
	assert.Equal(t, int64(math.MaxInt64), mark(nearly))
	rows, err := nearly.ListFMLRequestMetadata(ctx, math.MaxInt64-2, 10)
	require.NoError(t, err)
	require.Equal(t, []string{"d", "e"}, fmlIDs(rows))
	assert.Equal(t, int64(math.MaxInt64), rows[1].Seq)
	require.ErrorIs(t, nearly.CreateIfNotExists(ctx, fmlLog("f", started)), errFMLExportSeqExhausted)
}

// The SQLite store commits with synchronous=NORMAL, which can lose a committed write with
// the unsynced tail of the WAL. The mark must not be lost that way, so it is committed with
// synchronous=FULL, and the connection goes back to NORMAL for ordinary log writes.
func TestFMLExportSequence_TheMarkIsCommittedDurablyOnSQLite(t *testing.T) {
	store := newFMLExportStore(t, "durable.db")
	const normal, full = 1, 2
	mode := func(db *gorm.DB) int {
		var value int
		require.NoError(t, db.Raw("PRAGMA synchronous").Scan(&value).Error)
		return value
	}
	// One connection, so the mode seen afterwards is the mode of the connection used.
	sqlDB, err := store.db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	require.Equal(t, normal, mode(store.db), "the store's ordinary mode")

	during := 0
	require.NoError(t, withSQLiteDurableCommit(store.db, func(tx *gorm.DB) error {
		during = mode(tx)
		return nil
	}))
	assert.Equal(t, full, during, "the mark is written with synchronous=FULL")
	assert.Equal(t, normal, mode(store.db), "and the connection is put back")

	// The mode is put back when the write fails, too.
	require.Error(t, withSQLiteDurableCommit(store.db, func(*gorm.DB) error { return errors.New("no") }))
	assert.Equal(t, normal, mode(store.db))

	// storeFMLExportMark goes through it: a callback sees FULL while the row is written.
	seen := 0
	require.NoError(t, store.db.Callback().Create().Before("gorm:create").Register("fml:probe_sync", func(tx *gorm.DB) {
		if tx.Statement.Table == "fml_export_state" {
			var value int
			if tx.Session(&gorm.Session{NewDB: true}).Raw("PRAGMA synchronous").Scan(&value).Error == nil {
				seen = value
			}
		}
	}))
	require.NoError(t, storeFMLExportMark(store.db, 4096))
	assert.Equal(t, full, seen)
	assert.Equal(t, normal, mode(store.db))
}

// A batch larger than a reservation block is covered before any of it is written.
func TestFMLExportSequence_CoversABatchLargerThanABlock(t *testing.T) {
	ctx := context.Background()
	store := newFMLExportStore(t, "large-batch.db")
	started := time.Date(2026, 12, 5, 19, 0, 0, 0, time.UTC)
	entries := make([]*Log, 0, fmlExportSeqBlock+10)
	for i := 0; i < fmlExportSeqBlock+10; i++ {
		entries = append(entries, fmlLog(fmt.Sprintf("row-%04d", i), started))
	}
	require.NoError(t, store.BatchCreateIfNotExists(ctx, entries))
	var highest int64
	require.NoError(t, store.db.Model(&Log{}).Select("MAX(fml_export_seq)").Row().Scan(&highest))
	var state FMLExportState
	require.NoError(t, store.db.Where("name = ?", fmlExportStateName).First(&state).Error)
	assert.Equal(t, int64(len(entries)), highest)
	assert.GreaterOrEqual(t, state.ReservedSeq, highest)
}

// Concurrent writers must commit in sequence order, or a reader could pass a number that is
// committed afterwards.
func TestFMLExportSequence_IsGapFreeAndUniqueUnderConcurrentWrites(t *testing.T) {
	ctx := context.Background()
	store := newFMLExportStore(t, "concurrent.db")
	started := time.Date(2026, 12, 5, 19, 0, 0, 0, time.UTC)

	const writers, perWriter = 8, 10
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				id := string(rune('a'+w)) + "-" + string(rune('0'+i))
				assert.NoError(t, store.CreateIfNotExists(ctx, fmlLog(id, started)))
			}
		}(w)
	}
	wg.Wait()

	rows, err := store.ListFMLRequestMetadata(ctx, 0, MaxFMLRequestMetadataPage)
	require.NoError(t, err)
	require.Len(t, rows, writers*perWriter)
	for index, row := range rows {
		assert.Equal(t, int64(index+1), row.Seq)
	}
}

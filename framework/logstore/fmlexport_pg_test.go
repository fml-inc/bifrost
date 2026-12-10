package logstore

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// A Postgres store upgraded from before the feed has the fml_export_seq column but not yet
// its index, which is built outside the migrations. The first start reads the highest
// sequence once. That read must not be a scan of the log table under the runtime pool's
// statement_timeout, or startup fails on every attempt and never reaches the index build.
func TestFMLExportSequencePG_FirstStartDoesNotScanLogsWithoutTheIndex(t *testing.T) {
	_, db := setupPerfTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC()

	// The upgraded state: many rows, two of them sequenced by the previous build, no
	// index, and no mark.
	require.NoError(t, db.Exec("DROP INDEX IF EXISTS "+fmlExportSeqIndexName).Error)
	require.NoError(t, db.Exec("DROP TABLE IF EXISTS fml_export_state").Error)
	require.NoError(t, db.Exec(`
		INSERT INTO logs (id, timestamp, object_type, provider, model, status, created_at, fml_export_seq)
		SELECT 'fes-' || g, ?::timestamp, 'chat_completion', 'openai', 'gpt-4o', 'success', ?::timestamp,
		       CASE WHEN g > 299998 THEN g - 299926 END
		FROM generate_series(1, 300000) AS g
	`, now, now).Error)
	require.NoError(t, db.Exec("ANALYZE logs").Error)
	t.Cleanup(func() {
		_ = db.Exec("DELETE FROM logs WHERE id LIKE 'fes-%'").Error
		_ = db.Exec("DROP TABLE IF EXISTS fml_export_state").Error
	})

	// Every connection of this pool has a short statement_timeout, like a runtime pool.
	tight, err := gorm.Open(postgres.Open(postgresDSN+" statement_timeout=15"), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)
	tightSQL, err := tight.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = tightSQL.Close() })

	// How long a scan takes depends on the machine, so the plan is what is asserted:
	// without the index the read walks the whole table, which is what a timeout cuts.
	plan := func() string {
		var lines []string
		require.NoError(t, db.Raw("EXPLAIN SELECT MAX(fml_export_seq) FROM logs WHERE fml_export_seq IS NOT NULL").Scan(&lines).Error)
		return strings.Join(lines, "\n")
	}
	require.Contains(t, plan(), "Seq Scan", "without the index the read is a table scan, or this test proves nothing")

	sequencer := fmlExportSequencer{beforeRowRead: func(ctx context.Context) error {
		return ensureFMLExportSeqIndex(ctx, tight, testLogger{})
	}}
	require.NoError(t, sequencer.start(ctx, tight), "the first start builds the index, then reads through it")

	assert.Contains(t, plan(), fmlExportSeqIndexName, "the read is served by the index")
	assert.NotContains(t, plan(), "Seq Scan")

	var state FMLExportState
	require.NoError(t, tight.Where("name = ?", fmlExportStateName).First(&state).Error)
	assert.Equal(t, int64(74), state.ReservedSeq, "the highest sequence the previous build wrote is on record")
	var timeout string
	require.NoError(t, tight.Raw("SHOW statement_timeout").Scan(&timeout).Error)
	assert.Equal(t, "15ms", timeout, "the pool keeps its timeout")

	// A later start finds the mark and does not read the rows, index or not.
	require.NoError(t, db.Exec("DROP INDEX IF EXISTS "+fmlExportSeqIndexName).Error)
	again := fmlExportSequencer{beforeRowRead: func(context.Context) error {
		t.Fatal("a store with a mark must not read the log rows on start")
		return nil
	}}
	require.NoError(t, again.start(ctx, tight))
	assert.Equal(t, int64(74), again.last)
}

// A Postgres database or role can run with synchronous_commit off, where an acknowledged
// commit can be lost in a crash. The mark is committed with it on, for that transaction
// only: the session's own setting is what ordinary log writes keep using.
func TestFMLExportSequencePG_TheMarkIsCommittedWithSynchronousCommitOn(t *testing.T) {
	_, db := setupPerfTestDB(t)
	t.Cleanup(func() { _ = db.Exec("DROP TABLE IF EXISTS fml_export_state").Error })

	relaxed, err := gorm.Open(postgres.Open(postgresDSN+" synchronous_commit=off"), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)
	relaxedSQL, err := relaxed.DB()
	require.NoError(t, err)
	relaxedSQL.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = relaxedSQL.Close() })
	setting := func(db *gorm.DB) string {
		var value string
		require.NoError(t, db.Raw("SHOW synchronous_commit").Scan(&value).Error)
		return value
	}
	require.Equal(t, "off", setting(relaxed), "the session inherits a relaxed commit mode")

	during := ""
	require.NoError(t, relaxed.Callback().Create().Before("gorm:create").Register("fml:probe_commit", func(tx *gorm.DB) {
		if tx.Statement.Table == "fml_export_state" {
			var value string
			if tx.Session(&gorm.Session{NewDB: true}).Raw("SHOW synchronous_commit").Scan(&value).Error == nil {
				during = value
			}
		}
	}))
	require.NoError(t, storeFMLExportMark(relaxed, 4096))
	assert.Equal(t, "on", during, "the mark's transaction is flushed before it returns")
	assert.Equal(t, "off", setting(relaxed), "and the session's own mode is untouched")

	var state FMLExportState
	require.NoError(t, relaxed.Where("name = ?", fmlExportStateName).First(&state).Error)
	assert.Equal(t, int64(4096), state.ReservedSeq)
}

// The Postgres cost update is one statement per chunk; each row in it takes a new sequence
// in the same transaction.
func TestFMLExportSequencePG_BulkUpdateCostMovesEachRow(t *testing.T) {
	store, db := setupPerfTestDB(t)
	ctx := context.Background()
	started := time.Now().UTC()
	t.Cleanup(func() { _ = db.Exec("DELETE FROM logs WHERE id LIKE 'fbc-%'").Error })
	for _, id := range []string{"fbc-a", "fbc-b", "fbc-c"} {
		require.NoError(t, store.CreateIfNotExists(ctx, fmlLog(id, started)))
	}
	first, err := store.ListFMLRequestMetadata(ctx, 0, 10)
	require.NoError(t, err)
	require.Len(t, first, 3)
	cursor := first[2].Seq

	require.NoError(t, store.BulkUpdateCost(ctx, map[string]CostUpdate{
		"fbc-a": {Total: 0.5, Input: 0.5},
		"fbc-c": {Total: 0.7, Input: 0.7},
	}))
	after, err := store.ListFMLRequestMetadata(ctx, cursor, 10)
	require.NoError(t, err)
	require.Equal(t, []string{"fbc-a", "fbc-c"}, fmlIDs(after))
	require.NotNil(t, after[1].Cost)
	assert.Equal(t, 0.7, *after[1].Cost)
	assert.NotEqual(t, after[0].Seq, after[1].Seq)
}

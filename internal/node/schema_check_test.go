package node

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ft "github.com/mrz1836/go-flywheel/flywheeltest"
	core "github.com/mrz1836/go-flywheel/internal/core"
	"github.com/mrz1836/go-flywheel/internal/stmthook"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// catalogReads counts the reads of the catalog that the startup checks make on
// db from now on.
func catalogReads(t *testing.T, db core.Executor) *atomic.Int64 {
	t.Helper()
	var reads atomic.Int64
	stmthook.Install(t, db, stmthook.Hook{Before: func(_ context.Context, query string, _ []any) error {
		if strings.Contains(query, "information_schema.columns") || strings.Contains(query, "pragma_table_info") {
			reads.Add(1)
		}
		return nil
	}})
	return &reads
}

// timesRead is how often a process reads the catalog of db besides, to find the
// times an earlier release stored on SQLite: once, whoever starts first on it.
func timesRead(db core.Executor) int64 {
	if isSQLite(db) {
		return 1
	}
	return 0
}

// crowdedNode is a node over db as a busy host builds one: three runners, two of
// them with a DBLimiter, and a scheduler. register is whether it registers.
func crowdedNode(t *testing.T, db core.Executor, register bool) *Node {
	t.Helper()
	driver := registryRunner(t, db).cfg.Driver
	limiter, err := core.NewDBLimiter(db, core.DBLimiterConfig{MaxConcurrent: 4, HoldTTL: time.Minute})
	require.NoError(t, err)
	runners := make([]core.RunnerConfig, 0, 3)
	for _, name := range []string{"a", "b", "c"} {
		cfg := baseRunner(db, driver)
		cfg.Name, cfg.Queues = name, []string{name}
		if name != "a" {
			cfg.Limiter, cfg.Resource = limiter, name
		}
		runners = append(runners, cfg)
	}
	cfg := NodeConfig{Runners: runners, Scheduler: &core.SchedulerConfig{DB: db, Client: core.NewClient(db), Driver: driver}}
	if register {
		cfg.RegistryInterval = time.Hour
	}
	n, err := NewNode(cfg)
	require.NoError(t, err)
	return n
}

// startsWhole runs n until each of its runners has run a job and its scheduler
// leads, so that every one is past its startup check, and stops it.
func startsWhole(t *testing.T, db core.Executor, n *Node) {
	t.Helper()
	for _, queue := range []string{"a", "b", "c"} {
		_, err := core.Insert(context.Background(), core.NewClient(db), ft.SuccessArgs{V: queue}, core.InsertOpts{Queue: queue})
		require.NoError(t, err)
	}
	cancel, run := startNode(t, n)
	require.Eventually(t, func() bool {
		var ran, leaders int
		return db.QueryRow(context.Background(), `SELECT count(*) FROM jobs WHERE state = 'succeeded'`).Scan(&ran) == nil && ran == 3 &&
			db.QueryRow(context.Background(), `SELECT count(*) FROM job_leaders`).Scan(&leaders) == nil && leaders == 1
	}, nodeHung, 5*time.Millisecond, "each runner runs its job, and the scheduler leads")
	cancel()
	require.NoError(t, awaitRun(t, run))
}

// schemaCheckSuite proves how often a node reads the catalog as it starts, on a
// database open opens.
func schemaCheckSuite(t *testing.T, open registryOpener) {
	t.Helper()
	for name, register := range map[string]bool{"a registering node": true, "a node that doesn't register": false} {
		t.Run(name+" reads the catalog once for all it runs", func(t *testing.T) {
			t.Parallel()
			db := open(t)
			n, reads := crowdedNode(t, db, register), catalogReads(t, db)

			startsWhole(t, db, n)

			assert.Equal(t, 1+timesRead(db), reads.Load())
		})
	}
	t.Run("a database that lacks something is checked by each, for what it uses", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		mustExec(t, db, "DROP TABLE job_audit") // nothing this node runs uses it
		n, reads := crowdedNode(t, db, true), catalogReads(t, db)

		startsWhole(t, db, n)

		assert.Equal(t, 1+3+2+1+timesRead(db), reads.Load(), "the node, its runners, their two limiters, and the scheduler")
	})
	t.Run("a gap a runner can't work with still stops the node", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		n := crowdedNode(t, db, false)
		mustExec(t, db, "DROP TABLE limiter_buckets")

		_, run := startNode(t, n)

		require.ErrorIs(t, awaitRun(t, run), core.ErrSchemaOutdated)
	})
	t.Run("a runner on another database, and one added later, check for themselves", func(t *testing.T) {
		t.Parallel()
		db, other := open(t), open(t)
		cfg := baseRunner(other, registryRunner(t, other).cfg.Driver)
		cfg.Name = "elsewhere"
		n := crowdedNode(t, db, true)
		_, err := n.AddRunner(cfg)
		require.NoError(t, err)
		reads, elsewhere := catalogReads(t, db), catalogReads(t, other)
		cancel, run := startNode(t, n)
		require.Eventually(t, func() bool { return elsewhere.Load() == 1+timesRead(other) }, nodeHung, 5*time.Millisecond, "the other database is read")

		late := baseRunner(db, registryRunner(t, db).cfg.Driver)
		late.Name, late.Queues = "late", []string{"late"}
		_, err = n.AddRunner(late)
		require.NoError(t, err)
		require.Eventually(t, func() bool { return reads.Load() == 2+timesRead(db) }, nodeHung, 5*time.Millisecond, "the runner added later reads again")
		cancel()
		require.NoError(t, awaitRun(t, run))
	})
}

func TestNodeReadsTheCatalogOnce(t *testing.T) {
	t.Parallel()
	schemaCheckSuite(t, sqliteRegistryDB)
}

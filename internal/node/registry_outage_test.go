package node

import (
	"bytes"
	"context"
	"errors"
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

// The tests in this file pin what a registering Node does while its database
// answers nothing: it logs, keeps going, and writes what it owes once the
// database is back. Each runs on SQLite here and on PostgreSQL in
// registry_sql_pg_test.go.

// errDatabaseDown is the error of every statement sent during an outage.
var errDatabaseDown = errors.New("the database is down")

func TestNodeRegistryOutage(t *testing.T) {
	t.Parallel()
	registryOutageSuite(t, sqliteRegistryDB)
}

// registryOutageSuite drives a node's row upkeep through an outage: a schema
// check, a first insert and a prune that fail, and the insert and the prune
// made good on a later beat.
func registryOutageSuite(t *testing.T, open registryOpener) {
	t.Helper()
	const retention = 24 * time.Hour
	now := registryClock()
	// outage returns a registration over a fresh database, its log, and the
	// switch that takes the database down.
	outage := func(t *testing.T) (*registration, *bytes.Buffer, *atomic.Bool) {
		t.Helper()
		db := open(t)
		down := &atomic.Bool{}
		stmthook.Install(t, db, stmthook.Hook{Before: func(context.Context, string, []any) error {
			if down.Load() {
				return errDatabaseDown
			}
			return nil
		}})
		logs := &bytes.Buffer{}
		g, _ := testRegistration(db, logs, retention, registryRunner(t, db))
		return g, logs, down
	}
	// warned asserts that logs holds one warning, msg, carrying the outage's
	// error, and empties it.
	warned := func(t *testing.T, logs *bytes.Buffer, msg string) {
		t.Helper()
		out := logs.String()
		logs.Reset()
		assert.Equal(t, 1, strings.Count(out, "\n"), "one line: %s", out)
		assert.Contains(t, out, "level=WARN")
		assert.Contains(t, out, msg)
		assert.Contains(t, out, errDatabaseDown.Error())
	}

	t.Run("a schema check that cannot run is logged, not a refusal", func(t *testing.T) {
		t.Parallel()
		g, logs, down := outage(t)
		down.Store(true)
		drift, err := core.InspectSchema(context.Background(), g.db)
		require.NoError(t, g.judgeSchema(context.Background(), drift, err), "no answer is not a verdict on the schema")
		warned(t, logs, "flywheel: node registry schema check failed")

		down.Store(false)
		drift, err = core.InspectSchema(context.Background(), g.db)
		require.NoError(t, g.judgeSchema(context.Background(), drift, err))
		assert.Empty(t, logs.String(), "a schema check that runs and finds nothing missing logs nothing")
	})

	t.Run("a failed insert is made good by a later beat, with the first start", func(t *testing.T) {
		t.Parallel()
		g, logs, down := outage(t)
		count := func() int64 { return nodeRowCount(t, g.db, []string{g.id}) }
		down.Store(true)
		g.start(clockAt(now))
		warned(t, logs, "flywheel: node registry heartbeat failed")
		g.beat(clockAt(now.Add(time.Minute)))
		warned(t, logs, "flywheel: node registry heartbeat failed")

		down.Store(false)
		assert.Zero(t, count(), "neither write landed")
		g.beat(clockAt(now.Add(2 * time.Minute)))
		require.EqualValues(t, 1, count(), "the first beat to reach the database writes the row")
		assert.Empty(t, logs.String())
		row := readNodeRow(t, g.db, g.id)
		assert.True(t, row.StartedAt.Equal(now), "it keeps the start, not the beat: %s", row.StartedAt)
		assert.True(t, row.HeartbeatAt.Equal(now.Add(2*time.Minute)), "it beats as of its write: %s", row.HeartbeatAt)

		g.beat(clockAt(now.Add(3 * time.Minute)))
		require.EqualValues(t, 1, count(), "a later beat updates that row")
		row = readNodeRow(t, g.db, g.id)
		assert.True(t, row.StartedAt.Equal(now))
		assert.True(t, row.HeartbeatAt.Equal(now.Add(3*time.Minute)), "%s", row.HeartbeatAt)
	})

	t.Run("a failed prune keeps the rows and runs again an hour later", func(t *testing.T) {
		t.Parallel()
		g, logs, down := outage(t)
		ctx := context.Background()
		old := mintedIDs(2)
		seedNodeRows(t, g.db, time.Now().UTC().Add(-2*retention), old...)
		g.start(ctx)

		// With no clock on the context, the prune's first statement is its clock
		// read on PostgreSQL and its delete on SQLite.
		down.Store(true)
		g.mu.Lock()
		g.prune(ctx)
		g.mu.Unlock()
		warned(t, logs, "flywheel: node registry prune failed")

		down.Store(false)
		g.beat(ctx)
		assert.EqualValues(t, 2, nodeRowCount(t, g.db, old), "a beat within the hour does not prune again")
		g.lastPrune = g.lastPrune.Add(-nodePruneInterval)
		g.beat(ctx)
		assert.Zero(t, nodeRowCount(t, g.db, old), "the prune an hour on deletes what the failed one left")
		assert.Empty(t, logs.String())
	})
}

// TestANodeStartsThroughARegistryOutage proves a Node whose row cannot be
// written still starts and works its queues, and registers once the insert
// lands.
func TestANodeStartsThroughARegistryOutage(t *testing.T) {
	t.Parallel()
	inner := ft.NewDB(t)
	registry := stmthook.Wrap(inner)
	var down atomic.Bool
	var refused atomic.Int32
	down.Store(true)
	stmthook.Install(t, registry, stmthook.Hook{Before: func(_ context.Context, query string, _ []any) error {
		if down.Load() && strings.HasPrefix(query, "INSERT INTO job_nodes") {
			refused.Add(1)
			return errDatabaseDown
		}
		return nil
	}})
	n, err := NewNode(NodeConfig{
		Runners:          []core.RunnerConfig{sqliteRunner(t, registry, successRegistry())},
		RegistryInterval: time.Millisecond,
	})
	require.NoError(t, err)
	id, err := core.Insert(context.Background(), core.NewClient(inner), ft.SuccessArgs{}, core.InsertOpts{})
	require.NoError(t, err)
	cancel, run := startNode(t, n)

	require.Eventually(t, func() bool {
		view, err := core.FindJob(context.Background(), inner, id)
		return err == nil && view.State == string(core.StateSucceeded) && refused.Load() > 1
	}, 10*time.Second, 2*time.Millisecond, "the node works its queue while each registry write fails")
	nodes, err := core.ListNodes(context.Background(), inner, core.ListNodesParams{})
	require.NoError(t, err)
	assert.Empty(t, nodes, "nothing is registered yet")

	down.Store(false)
	_ = onlyNode(t, inner)
	cancel()
	require.NoError(t, awaitRun(t, run))
}

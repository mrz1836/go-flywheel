package core

import (
	"context"
	"encoding/json"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// workerReadsInsertMetadataCase enqueues a job with metadata and a request id,
// and asserts the worker reads both through Job.Metadata and MetadataValue.
func workerReadsInsertMetadataCase(t *testing.T, db *gorm.DB) {
	reg := NewRegistry()
	var meta json.RawMessage
	var tenant, count, absent any
	var tenantOK, countOK, absentOK bool
	Register(reg, stampTestWorker{kind: "meta.read", fn: func(_ context.Context, job *Job[json.RawMessage]) (Result, error) {
		meta = slices.Clone(job.Metadata)
		tenant, tenantOK = job.MetadataValue("tenant")
		count, countOK = job.MetadataValue("count")
		absent, absentOK = job.MetadataValue("absent")
		return Result{}, nil
	}})
	enqueueTraced(t, db, "meta.read", "req-meta", map[string]any{"tenant": "t1", "count": 2})
	require.NoError(t, drainWithin(stampRunner(t, db, reg, nil, "default")))

	assert.JSONEq(t, `{"tenant":"t1","count":2,"request_id":"req-meta"}`, string(meta),
		"the worker reads the metadata its job was enqueued with")
	assert.True(t, tenantOK)
	assert.Equal(t, "t1", tenant)
	assert.True(t, countOK)
	assert.InDelta(t, 2, count, 0, "a number decodes as encoding/json decodes one into an any")
	assert.False(t, absentOK)
	assert.Nil(t, absent)
}

// TestWorkerReadsInsertMetadata proves a key stamped at insert reaches the
// worker, and that MetadataValue reports a key it cannot read as absent.
func TestWorkerReadsInsertMetadata(t *testing.T) {
	t.Parallel()
	workerReadsInsertMetadataCase(t, newDB(t))

	t.Run("metadata_that_is_not_an_object", func(t *testing.T) {
		t.Parallel()
		for name, raw := range map[string]json.RawMessage{
			"none":    nil,
			"empty":   json.RawMessage(`{}`),
			"array":   json.RawMessage(`["tenant"]`),
			"string":  json.RawMessage(`"tenant"`),
			"invalid": json.RawMessage(`{"tenant":`),
		} {
			v, ok := (&Job[struct{}]{Metadata: raw}).MetadataValue("tenant")
			assert.False(t, ok, name)
			assert.Nil(t, v, name)
		}
	})
}

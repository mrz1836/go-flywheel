//go:build loadtest

package loadtest

import (
	"context"
	"testing"
	"time"
)

// TestSamplerReadsPgstattupleFromItsOwnSchema proves the sampler finds
// pgstattuple_approx where the extension is installed. The harness's connections
// search only the run's own schema, and CREATE EXTENSION puts the function in the
// database's default schema, so an unqualified call fails on every sample.
//
// It needs a target with the extension installed (CREATE EXTENSION pgstattuple),
// and skips without one.
func TestSamplerReadsPgstattupleFromItsOwnSchema(t *testing.T) {
	dsn := requireDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	h, err := newHarness(ctx, Config{DSN: dsn, Jobs: 1, Timeout: time.Minute})
	if h != nil {
		defer func() { _ = h.Close(context.WithoutCancel(ctx)) }()
	}
	if err != nil {
		t.Fatalf("newHarness: %v", err)
	}
	var installed int
	if err := h.probe.WithContext(ctx).
		Raw(`SELECT count(*) FROM pg_extension WHERE extname = 'pgstattuple'`).Scan(&installed).Error; err != nil {
		t.Fatalf("look for pgstattuple: %v", err)
	}
	if installed == 0 {
		t.Skip("pgstattuple is not installed in the target database")
	}

	if !h.pgstattupleAvailable(ctx) {
		t.Fatal("pgstattupleAvailable = false with the extension installed")
	}
	var sample StorageSample
	if err := h.sampleBloat(ctx, &sample); err != nil {
		t.Fatalf("sampleBloat: %v", err)
	}
	for _, table := range sampledTables {
		if _, ok := sample.FreePercent[table]; !ok {
			t.Errorf("no free-space figure for %s", table)
		}
	}
}

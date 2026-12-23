package flywheel_test

import (
	"context"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/require"
)

// TestSchemaSetupSnippetsRun runs the schema-setup guide's marked Go blocks, which
// TestGuideSnippetsCompile holds to this file, on a fresh database.
func TestSchemaSetupSnippetsRun(t *testing.T) {
	t.Parallel()
	ctx, db := t.Context(), flywheeltest.NewBareSQLite(t)
	require.NoError(t, schemaSetupLibraryOwned(ctx, db))
	require.NoError(t, schemaSetupHostOwned(ctx, db))
	required, err := schemaSetupIndexSet()
	require.NoError(t, err)
	require.Contains(t, required, "jobs_unique_key")
}

func schemaSetupLibraryOwned(ctx context.Context, db flywheel.Executor) error {
	// snippet:library-owned
	if err := flywheel.Migrate(ctx, db); err != nil {
		return err
	}
	// end snippet
	return nil
}

func schemaSetupHostOwned(ctx context.Context, db flywheel.Executor) error {
	// snippet:host-owned-install
	// 2. In your install or deploy path, right after you apply your migrations.
	if err := flywheel.InstallStorageParameters(ctx, db); err != nil {
		return err
	}
	if err := flywheel.InstallIndexes(ctx, db); err != nil {
		return err
	}
	// end snippet
	return nil
}

func schemaSetupIndexSet() (required []string, err error) {
	// snippet:index-set
	indexes, err := flywheel.IndexSet("postgres")
	if err != nil {
		return nil, err
	}
	for _, idx := range indexes {
		if idx.Kind == flywheel.IndexCorrectness {
			required = append(required, idx.Name) // without it, a guarantee is gone, not just speed
		}
	}
	// end snippet
	return required, nil
}

package core

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// deadlineProbeDriver records whether RenewLease's context carried a deadline.
type deadlineProbeDriver struct {
	Driver
	hadDeadline bool
}

// RenewLease records the context's deadline, then renews.
func (d *deadlineProbeDriver) RenewLease(ctx context.Context, jobID, token string, until time.Time) (bool, error) {
	_, d.hadDeadline = ctx.Deadline()
	return d.Driver.RenewLease(ctx, jobID, token, until)
}

// TestRenewalOnAWrappedSQLiteDriverIsNotBounded proves a driver that wraps the
// built-in SQLite one still renews without a deadline: a cancelled statement
// would make database/sql discard a bare in-memory database's only connection.
func TestRenewalOnAWrappedSQLiteDriverIsNotBounded(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	r := newRunner(t, db, NewRegistry())
	probe := &deadlineProbeDriver{Driver: r.cfg.Driver}
	r.cfg.Driver = probe

	_, err := r.renewLeaseBounded(context.Background(), RawJob{ID: "none", LeaseToken: "none"}, time.Now().Add(time.Minute), 4*time.Second)
	require.NoError(t, err)
	assert.False(t, probe.hadDeadline, "no deadline on SQLite, wrapped or not")
}

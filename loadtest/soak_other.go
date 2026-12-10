//go:build loadtest && !unix

package loadtest

import (
	"context"
	"fmt"
	"io"
)

// runSoak refuses: the soak kills its worker processes with unix signals and
// process groups, which this system does not have.
func runSoak(context.Context, Config) (Report, error) {
	return Report{}, fmt.Errorf("loadtest: %w", ErrSoakUnsupported)
}

// RunSoakChild refuses, as runSoak does.
func RunSoakChild(_ context.Context, _ io.Reader, _, stderr io.Writer) int {
	_, _ = fmt.Fprintf(stderr, "loadtest: %v\n", ErrSoakUnsupported)
	return 1
}

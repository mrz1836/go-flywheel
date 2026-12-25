//go:build unix

package workers_test

import (
	"testing"
	"time"

	"github.com/mrz1836/go-flywheel/workers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSecretsCheckRefusesAFIFOAndADevice proves neither is opened: opening a FIFO
// with no writer never returns, and a device can have no end.
func TestSecretsCheckRefusesAFIFOAndADevice(t *testing.T) {
	t.Parallel()
	for name, path := range map[string]string{"a FIFO": newFIFO(t), "a device": "/dev/zero"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s, err := workers.NewSecrets(map[string]workers.SecretSource{"db_password": {File: path}})
			require.NoError(t, err)
			checked := make(chan []error, 1)
			go func() { checked <- s.Check() }()
			select {
			case errs := <-checked:
				assert.Equal(t, []string{`secret "db_password": not a regular file`}, errorTexts(errs))
			case <-time.After(processTestTimeout):
				t.Fatal("Check still waits on the file")
			}
		})
	}
}

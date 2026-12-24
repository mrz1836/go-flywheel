package docstest

import (
	"fmt"
	"os"
	"testing"
)

// TestMain moves to the repository's root, where the pages' paths start.
func TestMain(m *testing.M) {
	if err := os.Chdir("../.."); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Exit(m.Run())
}

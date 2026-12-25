package main

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
)

// TestGreet runs one greet job as the program's own runner would, and reads what it
// logged. Nothing has to be started, waited for or stopped.
func TestGreet(t *testing.T) {
	var log bytes.Buffer
	db := flywheeltest.NewDB(t)
	env := flywheeltest.New(t, flywheeltest.Config{
		Runner: runnerConfig(db, slog.New(slog.NewTextHandler(&log, nil))),
	})

	got := flywheeltest.Work(env, GreetArgs{Name: "Ada"}, flywheel.InsertOpts{})

	got.Require(t, flywheel.StateSucceeded)
	if !strings.Contains(log.String(), "hello Ada") {
		t.Errorf("the job did not greet Ada, it logged:\n%s", log.String())
	}
}

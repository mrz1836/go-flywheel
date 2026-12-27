package main

import (
	"bytes"
	"slices"
	"strings"
	"testing"

	"github.com/mrz1836/go-flywheel/flywheeltest"
)

// TestRun runs the whole program on a database of its own, and reads what it printed. The
// images of a batch are resized in no fixed order, so those two lines are sorted.
func TestRun(t *testing.T) {
	var out bytes.Buffer
	if err := run(t.Context(), flywheeltest.NewDB(t), &out); err != nil {
		t.Fatal(err)
	}
	got := strings.Split(strings.TrimSpace(out.String()), "\n")
	want := []string{
		"reserved stock for order 1042, but its address is unknown",
		"released the stock of order 1042",
		"orders that still hold stock: 0",
		"resized beach.jpg",
		"resized forest.jpg",
		"the gallery summer is not complete: 1 of its images failed",
		"resized tower.jpg",
		"published the gallery summer",
	}
	if len(got) == len(want) {
		slices.Sort(got[3:5])
	}
	if !slices.Equal(got, want) {
		t.Errorf("the program printed:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

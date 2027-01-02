//go:build loadtest && previous

package main

import (
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
)

// This is the previous release's side of a comparison. It is built in a worktree of that release, from
// this file and round.go alone, and doesn't compile in this one, which has no DBLimiter:
//
//	git worktree add ../previous v0.53.1
//	mkdir ../previous/loadtest/cmd/limits
//	cp loadtest/cmd/limits/{round,previous}.go ../previous/loadtest/cmd/limits/
//	(cd ../previous && go build -tags=loadtest,previous -o limits ./loadtest/cmd/limits)

func init() {
	limiter := none
	limiter.runner = func(cfg *flywheel.RunnerConfig, r round) (err error) {
		cfg.Resource = "limits"
		cfg.Limiter, err = flywheel.NewDBLimiter(cfg.DB, flywheel.DBLimiterConfig{MaxConcurrent: r.Cap, HoldTTL: 5 * time.Minute})
		return err
	}
	gates["limiter"] = limiter
}

func main() { roundMain() }

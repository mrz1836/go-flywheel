// Command undo-and-batch shows what can run after a job. It prints what happens and
// ends by itself:
//
//  1. A reservation fails for good, after it has taken stock. The job that undoes it
//     gives the stock back.
//  2. A gallery is resized as a batch. One image is broken, so the job for a batch that
//     failed runs.
//  3. The image is repaired and the batch replayed, so the job for a batch that
//     succeeded runs.
//
// Run it:
//
//	go run ./examples/undo-and-batch
//
// Its jobs stay in undo-and-batch.db. With the flywheel CLI, look at what followed what:
//
//	echo 'db: {sqlite: undo-and-batch.db}' > flywheel.yaml
//	flywheel jobs ls
//	flywheel jobs tree <id>
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "github.com/glebarez/go-sqlite" // the pure-Go SQLite driver, registered as "sqlite"
	flywheel "github.com/mrz1836/go-flywheel"
)

// ReserveStock is the payload of two kinds: reserve_stock, and release_stock, which undoes it.
type ReserveStock struct {
	OrderID int `json:"order_id"`
}

// ResizeImage is the payload of one item of the batch.
type ResizeImage struct {
	Image string `json:"image"`
}

// Kind names the job, for the insert and for the worker.
func (ResizeImage) Kind() string { return "resize_image" }

// Gallery is the payload of the two jobs that can follow the batch.
type Gallery struct {
	Name string `json:"name"`
}

// reserveTimeout is how long one attempt at a reservation may take.
const reserveTimeout = time.Minute

// shop stands in for what the jobs act on: a warehouse, and the images on a disk.
type shop struct {
	db     flywheel.Executor
	out    io.Writer
	held   map[int]bool    // the orders that stock is held for
	broken map[string]bool // the images that can't be read
}

// say prints one line.
func (s *shop) say(format string, args ...any) { _, _ = fmt.Fprintf(s.out, format+"\n", args...) }

// reserveWorker takes stock for an order. Its Defaults name the job that undoes it.
type reserveWorker struct{ *shop }

// Kind names the kind the worker runs.
func (reserveWorker) Kind() string { return "reserve_stock" }

// Defaults is what every job of the kind has: its timeout, and what follows a failure.
func (reserveWorker) Defaults() flywheel.InsertOpts {
	return flywheel.InsertOpts{
		Timeout: reserveTimeout,
		OnEnd:   []flywheel.Continuation{{On: flywheel.EndFailure, Kind: "release_stock"}},
	}
}

// Work takes the stock, and then finds that the order can't be sent. The error is
// Permanent, so the job isn't retried.
func (w reserveWorker) Work(_ context.Context, job *flywheel.Job[ReserveStock]) (flywheel.Result, error) {
	w.held[job.Args.OrderID] = true
	w.say("reserved stock for order %d, but its address is unknown", job.Args.OrderID)
	return flywheel.Result{}, flywheel.Permanent(errors.New("the address is unknown"))
}

// release undoes a reservation. It gets the reservation's payload, and releasing an
// order that has no stock does nothing.
func (s *shop) release(ctx context.Context, job *flywheel.Job[ReserveStock]) (flywheel.Result, error) {
	if ended, ok := job.Ended(); ok {
		// Somebody may have retried the reservation since: then it stands.
		if still, err := ended.StillEnded(ctx, s.db); err != nil || !still {
			return flywheel.Result{}, err
		}
		// A cancel, or a lost process, may leave its worker running until its time is up.
		if wait := reserveTimeout - time.Since(ended.EndedAt); ended.AttemptMayRun && wait > 0 {
			return flywheel.Result{}, flywheel.Snooze(wait)
		}
	}
	delete(s.held, job.Args.OrderID)
	s.say("released the stock of order %d", job.Args.OrderID)
	return flywheel.Result{}, nil
}

// resize is one item of the batch.
func (s *shop) resize(_ context.Context, job *flywheel.Job[ResizeImage]) (flywheel.Result, error) {
	if s.broken[job.Args.Image] {
		return flywheel.Result{}, flywheel.Permanent(fmt.Errorf("%s is broken", job.Args.Image))
	}
	s.say("resized %s", job.Args.Image)
	return flywheel.Result{}, nil
}

// publish follows a batch of which every item succeeded.
func (s *shop) publish(_ context.Context, job *flywheel.Job[Gallery]) (flywheel.Result, error) {
	s.say("published the gallery %s", job.Args.Name)
	return flywheel.Result{}, nil
}

// alert follows a batch of which an item failed. Ended says how many did.
func (s *shop) alert(_ context.Context, job *flywheel.Job[Gallery]) (flywheel.Result, error) {
	ended, _ := job.Ended()
	s.say("the gallery %s is not complete: %d of its images failed", job.Args.Name, ended.Children[flywheel.StateDiscarded])
	return flywheel.Result{}, nil
}

// registry registers the workers. Three kinds have a payload that names another kind, or
// none, so RegisterKindFunc says which they are.
func (s *shop) registry() *flywheel.Registry {
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, reserveWorker{s})
	flywheel.RegisterKindFunc(reg, "release_stock", s.release)
	flywheel.RegisterFunc(reg, s.resize)
	flywheel.RegisterKindFunc(reg, "publish_gallery", s.publish)
	flywheel.RegisterKindFunc(reg, "alert_gallery", s.alert)
	return reg
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	sqlDB, err := sql.Open("sqlite", "file:undo-and-batch.db?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)&_txlock=immediate")
	if err != nil {
		logger.Error("open db", "error", err)
		os.Exit(1)
	}
	db := flywheel.WrapSQL(sqlDB)
	if err := flywheel.Migrate(ctx, db); err != nil {
		logger.Error("migrate", "error", err)
		os.Exit(1)
	}
	err = run(ctx, db, os.Stdout)
	// The last connection to close takes the -wal and -shm files of WAL mode with it.
	if err = errors.Join(err, sqlDB.Close()); err != nil {
		logger.Error("run", "error", err)
		os.Exit(1)
	}
}

// run enqueues the reservation and the batch, and runs jobs until none is left, each time.
//
// A bare Runner is enough here, since nothing kills this program. One that runs for long is a
// Node with a Scheduler: that ends the last attempt of a job whose process died, and only then
// does what follows it run.
func run(ctx context.Context, db flywheel.Executor, out io.Writer) error {
	s := &shop{db: db, out: out, held: map[int]bool{}, broken: map[string]bool{"tower.jpg": true}}
	reg := s.registry()
	// With the registry, the client gives each job what its worker's Defaults say.
	client := flywheel.NewClientWithOptions(db, flywheel.ClientOpts{Registry: reg})
	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
		DB: db, Registry: reg, Queues: []string{"default"}, ClaimAnyClass: true,
		Logger: slog.New(slog.DiscardHandler), // the workers print what matters here
	})
	if err != nil {
		return err
	}

	// 1. A job, and the one that undoes it.
	payload, err := json.Marshal(ReserveStock{OrderID: 1042})
	if err != nil {
		return err
	}
	if _, err = flywheel.Enqueue(ctx, client, "reserve_stock", payload, flywheel.InsertOpts{}); err != nil {
		return err
	}
	if err = runner.RunUntilIdle(ctx); err != nil {
		return err
	}
	s.say("orders that still hold stock: %d", len(s.held))

	// 2. A batch, and what follows all of it.
	images := []string{"beach.jpg", "tower.jpg", "forest.jpg"}
	items := make([]flywheel.BatchItem, len(images))
	for i, image := range images {
		if payload, err = json.Marshal(ResizeImage{Image: image}); err != nil {
			return err
		}
		items[i] = flywheel.BatchItem{Kind: ResizeImage{}.Kind(), Args: payload}
	}
	gallery := Gallery{Name: "summer"}
	batch, err := flywheel.InsertBatch(ctx, client, flywheel.BatchSpec{
		Items: items,
		OnEnd: []flywheel.Continuation{
			{On: flywheel.EndSuccess, Kind: "publish_gallery", Args: gallery},
			{On: flywheel.EndFailure, Kind: "alert_gallery", Args: gallery},
		},
	})
	if err != nil {
		return err
	}
	if err = runner.RunUntilIdle(ctx); err != nil {
		return err
	}

	// 3. The same batch again: only the image that failed.
	delete(s.broken, "tower.jpg")
	if _, err = flywheel.ReplayByParent(ctx, db, batch.BatchID, flywheel.ReplayOpts{}); err != nil {
		return err
	}
	return runner.RunUntilIdle(ctx)
}

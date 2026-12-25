package flywheelotel_test

import (
	"context"
	"database/sql"
	"fmt"

	_ "github.com/glebarez/go-sqlite" // the SQLite database/sql driver, registered as "sqlite"
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheelotel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// WelcomeArgs are the arguments of a job that emails a new account.
type WelcomeArgs struct {
	Email string `json:"email"`
}

// Kind names the worker for these args.
func (WelcomeArgs) Kind() string { return "send_welcome" }

// welcomeWorker renders and sends the email, in a span of its own.
type welcomeWorker struct{ tracer trace.Tracer }

func (welcomeWorker) Kind() string { return "send_welcome" }

// Work starts its span on the context the middleware gave it, so the span
// nests under the attempt's.
func (w welcomeWorker) Work(ctx context.Context, _ *flywheel.Job[WelcomeArgs]) (flywheel.Result, error) {
	_, span := w.tracer.Start(ctx, "render welcome email")
	defer span.End()
	return flywheel.Result{}, nil
}

// ExampleNewMiddleware traces a job from the request that enqueued it into its
// worker: the insert hook carries the request's trace context into the job, the
// middleware starts the attempt's span under it, and the worker's span nests
// under that. The three spans share one trace.
func ExampleNewMiddleware() {
	spans := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	defer func() { _ = tp.Shutdown(context.Background()) }()
	tracer := tp.Tracer("example")

	sqlDB, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		panic(err)
	}
	defer func() { _ = sqlDB.Close() }()
	sqlDB.SetMaxOpenConns(1) // each connection to :memory: is a database of its own
	db := flywheel.WrapSQL(sqlDB)
	if err = flywheel.Migrate(context.Background(), db); err != nil {
		panic(err)
	}
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, welcomeWorker{tracer: tracer})

	// The request that enqueues the job, under its own span.
	client := flywheel.NewClientWithOptions(db, flywheel.ClientOpts{InsertHook: flywheelotel.NewInsertHook()})
	ctx, request := tracer.Start(context.Background(), "POST /signup")
	if _, err = flywheel.Insert(ctx, client, WelcomeArgs{Email: "new@example.com"}, flywheel.InsertOpts{}); err != nil {
		panic(err)
	}
	request.End()

	// The Runner that runs it, every attempt in a consumer span.
	driver, err := flywheel.NewSQLiteDriver(db)
	if err != nil {
		panic(err)
	}
	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
		DB:            db,
		Driver:        driver,
		Registry:      reg,
		Queues:        []string{"default"},
		ClaimAnyClass: true,
		Middleware: []flywheel.Middleware{
			flywheelotel.NewMiddlewareWithOptions(flywheelotel.MiddlewareOpts{TracerProvider: tp}),
		},
	})
	if err != nil {
		panic(err)
	}
	if err = runner.RunUntilIdle(context.Background()); err != nil {
		panic(err)
	}

	ended := spans.Ended()
	for _, s := range ended {
		fmt.Println(s.Name(), s.SpanContext().TraceID() == ended[0].SpanContext().TraceID())
	}
	// Output:
	// POST /signup true
	// render welcome email true
	// process send_welcome true
}

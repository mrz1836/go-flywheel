package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
)

// hangup is what a SIGHUP does to a serve. It is settled once, when serve starts.
type hangup string

const (
	// hangupReloads makes serve read its config file again.
	hangupReloads hangup = "reload"
	// hangupStops makes serve stop as on a SIGTERM: it was started from a terminal, and
	// the signal says that the terminal closed.
	hangupStops hangup = "stop"
	// hangupIgnored leaves serve running: whatever started it had the signal ignored,
	// as nohup does.
	hangupIgnored hangup = "ignored"
	// hangupUnsupported is a system that has no SIGHUP.
	hangupUnsupported hangup = "unsupported"
)

// serveSignals are the signals that reach a serve.
type serveSignals struct {
	// stop brings SIGINT and SIGTERM, and SIGHUP when it is a stop too.
	stop <-chan os.Signal
	// reload brings SIGHUP when it reloads the config. It holds one, so that any number
	// sent during a reload make one more, and one sent during the start waits.
	reload <-chan os.Signal
	// hangup is what SIGHUP does.
	hangup hangup
}

// listenForSignals takes this process's signals until release is called. Call it before
// anything that can take long: a SIGHUP that arrives earlier ends the process. The
// returned context ends on a signal that stops serve, which ends the start; main's own
// ends it on SIGINT and SIGTERM already.
//
// It also takes SIGPIPE, for nobody. Go ends a process that writes to a broken stderr,
// unless it takes that signal, and in `serve 2>&1 | tee log` a Ctrl+C, or the terminal's
// closing, ends tee before serve logs that it stops. Taken, the write fails and serve
// drains. Ignored, it would stay so in the commands of the jobs too.
//
// SIGPIPE, and a SIGHUP that serve minds, stay taken after release, until the process
// exits. A SIGHUP can still be on its way when serve ends, as the second one of a terminal
// that closes, and main has yet to print serve's error. Given back, either signal would
// end the process in place of its own exit code.
func listenForSignals(ctx context.Context) (_ context.Context, _ serveSignals, release func()) {
	stop, reload, nobody := make(chan os.Signal, 2), make(chan os.Signal, 1), make(chan os.Signal, 1)
	signals := serveSignals{stop: stop, reload: reload, hangup: hangupNow()}
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	signal.Notify(nobody, syscall.SIGPIPE)
	ended := func() {}
	switch signals.hangup {
	case hangupStops:
		signal.Notify(nobody, syscall.SIGHUP)
		signal.Notify(stop, syscall.SIGHUP)
		ctx, ended = signal.NotifyContext(ctx, syscall.SIGHUP)
	case hangupReloads:
		signal.Notify(nobody, syscall.SIGHUP)
		signal.Notify(reload, syscall.SIGHUP)
	case hangupIgnored, hangupUnsupported:
	}
	return ctx, signals, func() {
		signal.Stop(stop)
		signal.Stop(reload)
		ended()
	}
}

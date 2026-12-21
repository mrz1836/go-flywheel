package core

import (
	"context"
	"errors"
	"time"
)

// listenTimings are the listener's timings.
type listenTimings struct {
	connect     time.Duration
	probe       time.Duration
	probeRetry  time.Duration
	backoffBase time.Duration
	backoffMax  time.Duration
	idle        time.Duration
	ping        time.Duration
	logEvery    time.Duration
}

// defaultListenTimings returns the listener's timings.
func defaultListenTimings() listenTimings {
	return listenTimings{
		connect: 10 * time.Second, probe: 5 * time.Second, probeRetry: 5 * time.Minute,
		backoffBase: 100 * time.Millisecond, backoffMax: 30 * time.Second,
		idle: time.Minute, ping: 5 * time.Second, logEvery: time.Minute,
	}
}

// listener receives the notifications other processes' hubs send.
type listener struct {
	timings listenTimings
}

// ListenerState reports the state of w's listener, and whether w listens.
func ListenerState(*Wakeups) (state string, listens bool) { return "", false }

// waitForDriverNotification waits for a notification on a database/sql driver
// connection.
func waitForDriverNotification(context.Context, any) (*Notification, error) {
	return nil, errors.ErrUnsupported
}

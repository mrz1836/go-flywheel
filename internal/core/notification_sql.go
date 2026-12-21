package core

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
)

// WaitForNotification implements NotificationWaiter for a connection of the
// pgx database/sql driver (github.com/jackc/pgx/v5/stdlib), the driver GORM's
// PostgreSQL dialector opens. Any other driver returns an error that satisfies
// errors.Is(err, errors.ErrUnsupported).
//
// Each wait reaches the driver's connection through (*sql.Conn).Raw, which
// holds the connection for as long as its function runs, so the wait takes it
// afresh each time rather than once for good: Close, which needs it too, never
// waits behind more than the wait in flight.
func (p *sqlPinnedConn) WaitForNotification(ctx context.Context) (*Notification, error) {
	var n *Notification
	err := p.conn.Raw(func(driverConn any) error {
		var err error
		n, err = waitForDriverNotification(ctx, driverConn)
		return err
	})
	return n, err
}

// notificationShape is where a driver connection's type keeps what a wait
// needs: the index of its Conn method, the index of WaitForNotification on
// what Conn returns, and the indexes of the notification's PID, Channel and
// Payload fields. err is set when the type does not have that shape.
type notificationShape struct {
	err                   error
	conn, wait            int
	pid, channel, payload []int
}

// notificationShapes caches each driver connection type's notificationShape:
// a type's methods cannot change while the process runs, so it is read once.
//
//nolint:gochecknoglobals // a cache of a property of the linked drivers' types, which a process cannot change
var notificationShapes sync.Map

// waitForDriverNotification waits for a notification on driverConn, a
// database/sql driver connection of pgx's stdlib shape: a Conn method returning
// the connection, whose WaitForNotification(ctx) returns a pointer to a struct
// with a uint32 PID and string Channel and Payload. Reaching it by reflection
// keeps the core free of a driver import. Any other shape returns an error
// that satisfies errors.Is(err, errors.ErrUnsupported).
func waitForDriverNotification(ctx context.Context, driverConn any) (*Notification, error) {
	t := reflect.TypeOf(driverConn)
	if t == nil {
		return nil, fmt.Errorf("jobs: no driver connection to wait on: %w", errors.ErrUnsupported)
	}
	shape := notificationShapeOf(t)
	if shape.err != nil {
		return nil, shape.err
	}
	inner := reflect.ValueOf(driverConn).Method(shape.conn).Call(nil)[0]
	if inner.Kind() == reflect.Pointer && inner.IsNil() {
		return nil, errors.New("jobs: the driver connection is closed")
	}
	out := inner.Method(shape.wait).Call([]reflect.Value{reflect.ValueOf(ctx)})
	var err error
	if !out[1].IsNil() {
		err, _ = out[1].Interface().(error)
	}
	if out[0].IsNil() {
		return nil, err
	}
	v := out[0].Elem()
	return &Notification{
		PID:     uint32(v.FieldByIndex(shape.pid).Uint()), //nolint:gosec // the field is a uint32
		Channel: v.FieldByIndex(shape.channel).String(),
		Payload: v.FieldByIndex(shape.payload).String(),
	}, err
}

// notificationShapeOf returns t's notificationShape, reading it once.
func notificationShapeOf(t reflect.Type) notificationShape {
	if cached, ok := notificationShapes.Load(t); ok {
		return cached.(notificationShape) //nolint:forcetypeassert // only notificationShape values are stored
	}
	shape := readNotificationShape(t)
	notificationShapes.Store(t, shape)
	return shape
}

// readNotificationShape checks that t has pgx's stdlib shape and records where.
func readNotificationShape(t reflect.Type) notificationShape {
	unsupported := func(why string) notificationShape {
		return notificationShape{err: fmt.Errorf("jobs: a %s driver connection cannot wait for notifications (%s): %w",
			t, why, errors.ErrUnsupported)}
	}
	conn, ok := t.MethodByName("Conn")
	if !ok || conn.Type.NumIn() != 1 || conn.Type.NumOut() != 1 {
		return unsupported("no Conn method returning its connection")
	}
	inner := conn.Type.Out(0)
	if inner.Kind() == reflect.Interface {
		return unsupported("Conn returns an interface")
	}
	wait, ok := inner.MethodByName("WaitForNotification")
	contextType, errorType := reflect.TypeFor[context.Context](), reflect.TypeFor[error]()
	if !ok || wait.Type.NumIn() != 2 || wait.Type.In(1) != contextType ||
		wait.Type.NumOut() != 2 || wait.Type.Out(1) != errorType {
		return unsupported("no WaitForNotification(context.Context) (*Notification, error) on its connection")
	}
	note := wait.Type.Out(0)
	if note.Kind() != reflect.Pointer || note.Elem().Kind() != reflect.Struct {
		return unsupported("WaitForNotification returns no pointer to a notification")
	}
	field := func(name string, kind reflect.Kind) ([]int, bool) {
		f, ok := note.Elem().FieldByName(name)
		if !ok || f.Type.Kind() != kind || !f.IsExported() {
			return nil, false
		}
		return f.Index, true
	}
	pid, okPID := field("PID", reflect.Uint32)
	channel, okChannel := field("Channel", reflect.String)
	payload, okPayload := field("Payload", reflect.String)
	if !okPID || !okChannel || !okPayload {
		return unsupported("its notification has no uint32 PID, string Channel and string Payload")
	}
	return notificationShape{conn: conn.Index, wait: wait.Index, pid: pid, channel: channel, payload: payload}
}

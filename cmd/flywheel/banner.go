package main

import (
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
)

// writeServeBanner writes what serve is about to run to w: the version, the
// database, the queues and the schedules. It writes nothing unless w is a
// terminal; the start log line has the same facts for everything else.
func writeServeBanner(w io.Writer, cfg *Config) {
	s := screenFor(w)
	if !s.terminal {
		return
	}
	queues, schedules := strings.Join(cfg.Runtime.Queues, ", "), strconv.Itoa(len(cfg.Schedules))
	if !cfg.Runtime.runsRunner() {
		queues = "none (role " + cfg.Runtime.Role + ")"
	}
	if !cfg.Runtime.runsScheduler() {
		schedules = "none (role " + cfg.Runtime.Role + ")"
	}
	var b strings.Builder
	_, _ = fmt.Fprintf(&b, "%s %s\n%s\n",
		s.paint(sgrBold, "◉ flywheel"), printable(resolveVersion()),
		s.paint(sgrFaint, "Durable background jobs for Go, in the database you already run."))
	for _, line := range [][2]string{
		{"database", databaseTarget(cfg)}, {"queues", queues}, {"schedules", schedules},
	} {
		_, _ = fmt.Fprintf(&b, "  %s %s\n", s.paint(sgrBold, fmt.Sprintf("%-10s", line[0])), printable(line[1]))
	}
	_, _ = fmt.Fprintln(w, b.String())
}

// databaseTarget names the database cfg selects: a SQLite file's path, or a
// PostgreSQL server's host, port and database. It never carries the DSN's user,
// password or parameters.
func databaseTarget(cfg *Config) string {
	if isSQLite(cfg) {
		return dbLabel(cfg)
	}
	pg, err := pgx.ParseConfig(cfg.DB.Postgres)
	if err != nil {
		return dbLabel(cfg)
	}
	server := pg.Host
	if !filepath.IsAbs(server) { // not a unix socket's directory
		server = net.JoinHostPort(server, strconv.Itoa(int(pg.Port)))
	}
	return strings.TrimSuffix("postgres "+server+" "+pg.Database, " ")
}

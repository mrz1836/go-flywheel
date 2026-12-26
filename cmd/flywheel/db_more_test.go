package main

import (
	"math"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOpenDBPostgresParseError(t *testing.T) {
	t.Parallel()
	// A malformed Postgres DSN fails at the parse stage — before any dial — so the
	// Postgres branch's error path is covered with no network or socket connection
	// to a real database.
	//
	// pgx quotes the text in its own error, and finds the password in some forms only.
	for _, dsn := range []string{
		"://bad", "postgres://app:hunter2", "host=db password = hunter2 port=54x", "postgres://app:hunter2@db:54x/app",
	} {
		_, err := openDB(t.Context(), &Config{DB: DBConfig{Postgres: dsn}})
		require.EqualError(t, err, "open postgres: "+badDSN, dsn)
	}
}

// badDSN is what every command says of a db.postgres that is no connection string.
const badDSN = "db.postgres is not a valid connection string; its text is not shown, since it can hold a password"

func TestOpenDBSQLiteDirCreationError(t *testing.T) {
	t.Parallel()
	// A SQLite path whose parent is a regular file cannot have its directory created,
	// hitting openDB's MkdirAll error branch.
	cfg := unopenableSQLiteConfig(t)
	_, err := openDB(t.Context(), cfg)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "create sqlite dir")
}

func TestExpandHomeErrorsWhenHomeUnset(t *testing.T) {
	// Not parallel: it clears HOME so os.UserHomeDir fails.
	t.Setenv("HOME", "")
	_, err := expandHome("~/state")
	require.Error(t, err, "an unresolvable home directory is an error")
	assert.Contains(t, err.Error(), "home dir")

	_, err = expandHome("~")
	require.Error(t, err)
}

func TestSQLitePathErrorsWhenConfigDirUnresolvable(t *testing.T) {
	// Not parallel: it clears the env so os.UserConfigDir fails for the default path.
	t.Setenv("HOME", "")
	t.Setenv("XDG_CONFIG_HOME", "")
	_, err := sqlitePath(&Config{})
	require.Error(t, err, "an unresolvable config dir surfaces as a sqlitePath error")
	assert.Contains(t, err.Error(), "user config dir")
}

func TestIsSQLite(t *testing.T) {
	t.Parallel()
	assert.True(t, isSQLite(&Config{}), "no postgres dsn means sqlite")
	assert.False(t, isSQLite(&Config{DB: DBConfig{Postgres: "postgres://x"}}), "a postgres dsn is not sqlite")
}

// TestPostgresPoolConfigSizesForEveryRunner proves the pool counts every
// runner serve builds: each holds a connection per worker and one for its claim
// loop, and the scheduler holds one more, however large the settings are.
func TestPostgresPoolConfigSizesForEveryRunner(t *testing.T) {
	t.Parallel()
	const dsn = "postgres://flywheel@localhost:5432/flywheel?sslmode=disable&pool_max_conns=1"
	for name, tt := range map[string]struct {
		runners, concurrency int
		want                 int32
	}{
		"one runner":                    {1, 8, 10},
		"three runners":                 {3, 8, 28},
		"past what a pool can count":    {3, math.MaxInt32, math.MaxInt32},
		"past what an integer can hold": {3, math.MaxInt, math.MaxInt32},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg, err := postgresPoolConfig(dsn, tt.runners, tt.concurrency)
			require.NoError(t, err)
			assert.Equal(t, tt.want, cfg.MaxConns)
		})
	}
}

// TestPostgresPoolConfigByDefault proves what serve's pool holds on PostgreSQL with no
// setting at all: four jobs and a claim for each of the two queues, and the scheduler.
func TestPostgresPoolConfigByDefault(t *testing.T) {
	t.Parallel()
	runtime := defaultConfig().Runtime
	cfg, err := postgresPoolConfig("postgres://flywheel@localhost:5432/flywheel?pool_max_conns=1",
		len(runtime.runnerQueues(flywheel.DialectPostgres)), runtime.Concurrency)
	require.NoError(t, err)
	assert.EqualValues(t, 11, cfg.MaxConns)
}

// TestPostgresPoolConfigSizesForTheDaemon proves the PostgreSQL pool never
// makes serve's workers queue for a connection: with one runner it holds at
// least one per worker plus the claim loop and the scheduler, keeps pgx's default when that
// is larger, keeps a size the DSN sets when that is larger, and refuses a DSN
// pgx cannot parse.
func TestPostgresPoolConfigSizesForTheDaemon(t *testing.T) {
	t.Parallel()
	const dsn = "postgres://flywheel@localhost:5432/flywheel?sslmode=disable"
	defaults, err := pgxpool.ParseConfig(dsn)
	require.NoError(t, err)

	t.Run("the floor is the concurrency plus the claim loop and the scheduler", func(t *testing.T) {
		t.Parallel()
		concurrency := int(defaults.MaxConns) + 6
		cfg, err := postgresPoolConfig(dsn, 1, concurrency)
		require.NoError(t, err)
		assert.Equal(t, int32(concurrency+2), cfg.MaxConns)
	})

	t.Run("a larger pgx default is kept", func(t *testing.T) {
		t.Parallel()
		cfg, err := postgresPoolConfig(dsn, 1, 1)
		require.NoError(t, err)
		assert.Equal(t, max(defaults.MaxConns, 3), cfg.MaxConns)
	})

	t.Run("a larger size the DSN sets is kept", func(t *testing.T) {
		t.Parallel()
		cfg, err := postgresPoolConfig(dsn+"&pool_max_conns=40", 1, 4)
		require.NoError(t, err)
		assert.Equal(t, int32(40), cfg.MaxConns)
	})

	t.Run("a malformed DSN is refused", func(t *testing.T) {
		t.Parallel()
		_, err := postgresPoolConfig("://bad", 1, 1)
		require.Error(t, err)
	})
}

// Package modernctest holds tests that run the runtime's writes on
// modernc.org/sqlite's own database/sql driver, which a host can hand
// go-flywheel through WrapSQL.
//
// They live in a package of their own because modernc.org/sqlite and
// github.com/glebarez/go-sqlite, the driver the rest of the module's tests open
// SQLite with, both register the database/sql driver name "sqlite", and a test
// binary that links both panics as it starts. So nothing here imports a
// glebarez package (GORM's SQLite driver is one) or flywheeltest, which
// imports them; the tests create the tables by executing the published schema
// files (flywheel.Migrations) on modernc, which also proves the files run on a
// second SQLite driver.
//
// The package has no code outside its tests. The library imports no SQLite
// driver (see TestCoreImportsNoSQLiteDriver); only these tests import modernc.
package modernctest

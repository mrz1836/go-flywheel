package core

import (
	"reflect"

	"gorm.io/gorm"
)

// sqliteDSN returns the DSN a SQLite dialector was opened with, and whether it
// could be read. It reads the exported string field DSN, which the dialectors of
// github.com/glebarez/sqlite and gorm.io/driver/sqlite both declare, through
// reflection, so the core imports neither driver: a program that uses only
// PostgreSQL links no SQLite engine.
//
// A dialector not named "sqlite", a nil one, or one without such a field (a
// host's wrapper, say) reports false, and the caller skips the check rather than
// guess.
func sqliteDSN(d gorm.Dialector) (string, bool) {
	if d == nil {
		return "", false
	}
	v := reflect.ValueOf(d)
	for v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return "", false
		}
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct || d.Name() != "sqlite" {
		return "", false
	}
	field, ok := v.Type().FieldByName("DSN")
	if !ok || !field.IsExported() || field.Type.Kind() != reflect.String {
		return "", false
	}
	dsn, err := v.FieldByIndexErr(field.Index)
	if err != nil {
		return "", false
	}
	return dsn.String(), true
}

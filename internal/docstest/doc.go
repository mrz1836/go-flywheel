// Package docstest holds the documentation to the code. Its tests compile the
// marked Go blocks of the pages under docs, build and run the README's quick
// start, check that the pages link to each other, and hold the PostgreSQL tests to
// the naming rule in docs/CONVENTIONS.md.
//
// They run from the repository's root, so each names a page as the repository
// does: docs/CONTRACT.md. The package has no code outside its tests.
package docstest

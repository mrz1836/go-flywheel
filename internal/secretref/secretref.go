// Package secretref reads the ${secret:NAME} references in a text.
//
// The workers replace references with values when a job runs, and the CLI checks
// the ones a config file holds. This package is what the two agree on: how a
// reference is written, how it is escaped, what a name may be, and which values are
// too short to look for.
package secretref

import (
	"errors"
	"regexp"
	"strings"
)

// ErrMalformed reports a reference that can name no secret. It does not quote the
// text, which may be a secret in the wrong place.
var ErrMalformed = errors.New("malformed secret reference: want ${secret:NAME}, or $${secret: for the text itself")

// MinMaskedBytes is the shortest value that the workers mask. A shorter one is too
// likely to be ordinary text, so the CLI does not look for it either.
const MinMaskedBytes = 8

// opening starts a reference, which a "}" ends.
const opening = "${secret:"

// validName is what a secret may be called.
var validName = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// ValidName reports whether name can name a secret: 1 to 64 letters, digits, "_"
// or "-".
func ValidName(name string) bool { return validName.MatchString(name) }

// Expand returns text with each reference replaced by what value returns for its
// name, and each $${secret: by the text ${secret: itself. It goes over the text
// once, from left to right, so a value is not searched for references. A malformed
// reference is ErrMalformed, and an error of value is returned as it is.
func Expand(text string, value func(name string) (string, error)) (string, error) {
	var out strings.Builder
	for {
		literal, name, rest, found := next(text)
		out.WriteString(literal)
		if !found {
			return out.String(), nil
		}
		if name == "" {
			return "", ErrMalformed
		}
		v, err := value(name)
		if err != nil {
			return "", err
		}
		out.WriteString(v)
		text = rest
	}
}

// Names returns the name of each reference in text, in order. When some are
// malformed it returns ErrMalformed with the names of the others.
func Names(text string) ([]string, error) {
	var names []string
	var malformed error
	for {
		_, name, rest, found := next(text)
		switch {
		case !found:
			return names, malformed
		case name == "":
			malformed = ErrMalformed
		default:
			names = append(names, name)
		}
		text = rest
	}
}

// next returns the text before the first reference, with its escapes undone, the
// name in the reference, and the text after it. The name is empty when the
// reference is malformed, and rest is then what follows its opening. With no
// reference, found is false and literal is all of the text.
func next(text string) (literal, name, rest string, found bool) {
	var out strings.Builder
	for {
		before, after, ok := strings.Cut(text, opening)
		if !ok {
			out.WriteString(text)
			return out.String(), "", "", false
		}
		if unescaped, escaped := strings.CutSuffix(before, "$"); escaped {
			out.WriteString(unescaped + opening)
			text = after
			continue
		}
		out.WriteString(before)
		name, rest, closed := strings.Cut(after, "}")
		if !closed || !ValidName(name) {
			return out.String(), "", after, true
		}
		return out.String(), name, rest, true
	}
}

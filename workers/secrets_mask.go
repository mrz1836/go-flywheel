package workers

import (
	"encoding/base64"
	"encoding/hex"
	"maps"
	"math"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"unicode"

	"github.com/mrz1836/go-flywheel/internal/secretref"
)

const (
	// minMaskedBytes is the shortest text that is masked.
	minMaskedBytes = secretref.MinMaskedBytes
	// minPartLetters is how many letters or digits a part of a value needs to be
	// told from the punctuation of any other output.
	minPartLetters = 4
	// captureMargin is the most text the first minMaskedBytes bytes of a match can
	// take: six bytes for one, as \u0026, and in base64 a line break before it.
	captureMargin = minMaskedBytes * (6 + 6)
	// maskStepsPerByte bounds the work of masking a text, over 64 KiB at least. Only
	// a text full of near matches of a long secret comes near it, and restMarker
	// then stands for what is left of the text.
	maskStepsPerByte = 1024
	restMarker       = "[rest not shown: too many near matches of a secret]"
)

// cutEscape matches a text that ends inside an escape.
var cutEscape = regexp.MustCompile(`^(%[[:xdigit:]]?|\\(u[[:xdigit:]]{0,3})?)$`)

// maskSet finds the known values in a text, through the escapes a URL, JSON and
// base64 write them in. It never changes, so attempts share it. A nil one masks
// nothing.
type maskSet struct {
	// pairs holds the needles by their first two bytes, as pairOf gives them, the
	// shortest first. first tells which bytes a needle starts with.
	pairs map[[2]byte][]needle
	first [256]bool
	// stepsPerByte is maskStepsPerByte, but in a test.
	stepsPerByte int
}

// needle is a text to look for, and the name of the secret it shows.
type needle struct {
	text, name string
	// whole reports that it is all of a value, and so is masked where a text ends
	// inside it. The start of a mere part of one is more likely ordinary output.
	whole bool
	// wrapped reports that line breaks may stand inside it, as they do in base64.
	wrapped bool
	// literal has an escape that is in it too, as "%25", read as it is.
	literal bool
}

// maskRange is a part of a text to replace: matches that overlap, together. It has
// the name of the longest of them, or none when it is a rest that was not read.
type maskRange struct {
	from, to, longest int
	name              string
}

// newMaskSet returns the masks of the current and previous value of each secret.
// Of two secrets with one value, the first by name is the one shown.
func newMaskSet(known map[string]secretValues) *maskSet {
	var needles []needle
	for _, name := range slices.Sorted(maps.Keys(known)) {
		needles = append(needles, needlesOf(name, known[name].current)...)
		needles = append(needles, needlesOf(name, known[name].previous)...)
	}
	// Of two that match as far as a text goes, the shorter is the one that is there
	// in full, so it comes first.
	slices.SortStableFunc(needles, func(a, b needle) int { return len(a.text) - len(b.text) })
	m := &maskSet{pairs: make(map[[2]byte][]needle), stepsPerByte: maskStepsPerByte}
	seen := make(map[needle]bool, len(needles))
	for _, n := range needles {
		key := n
		if key.name = ""; !seen[key] {
			seen[key] = true
			m.first[plusAsSpace(n.text[0])] = true
			seconds := n.text[1:2]
			if n.wrapped {
				seconds += "\r\n" // the first line can end after one character
			}
			for i := range len(seconds) {
				pair := pairOf(n.text[0], seconds[i])
				m.pairs[pair] = append(m.pairs[pair], n)
			}
		}
	}
	return m
}

// needlesOf returns the texts that show value, none when it is too short to mask:
// the value and its base64, and the parts of it that are printed by themselves, a
// line of several, or the credential or the path of a URL.
func needlesOf(name, value string) []needle {
	var found []needle
	add := func(text string, whole, encode bool) {
		texts := []string{text}
		if decoded, err := url.PathUnescape(text); err == nil && decoded != text {
			texts = append(texts, strings.TrimSpace(decoded)) // as a server reads it
		}
		for _, text := range texts {
			if len(text) < minMaskedBytes {
				continue
			}
			found = append(found, needle{text: text, name: name, whole: whole})
			if strings.ContainsAny(text, `%\`) {
				found = append(found, needle{text: text, name: name, whole: whole, literal: true})
			}
			if encode {
				for _, encoded := range base64Needles(text) {
					found = append(found, needle{text: encoded, name: name, whole: whole, wrapped: true})
				}
			}
		}
	}

	value = strings.TrimSpace(value)
	if len(value) < minMaskedBytes {
		return nil
	}
	add(value, true, true)
	var parts []string
	if strings.Contains(value, "\n") {
		parts = strings.Split(value, "\n")
	} else if u, err := url.Parse(value); err == nil && u.Host != "" {
		// A client sends the credential as HTTP Basic. Only the URL of a web server
		// has a token for a user, or a path that is secret: a database has names.
		if password, ok := u.User.Password(); ok {
			add(password, false, true)
		} else if u.Scheme == "http" || u.Scheme == "https" {
			add(u.User.Username(), false, true)
			parts = []string{u.RequestURI(), u.EscapedPath()}
		}
	}
	for _, part := range parts {
		// The punctuation around a line of JSON or YAML is not the secret's own.
		part = strings.Trim(part, " \t\r{}[](),:;\"'")
		letters := 0
		for _, r := range part {
			if unicode.IsLetter(r) || unicode.IsDigit(r) {
				letters++
			}
		}
		if letters >= minPartLetters {
			add(part, false, false)
		}
	}
	return found
}

// base64Needles returns text in both alphabets of base64, at each of the three
// offsets it can have from the start of what was encoded. Each holds only the
// characters that text alone decides, so what stands around it does not matter.
func base64Needles(text string) []string {
	var found []string
	for offset := range 3 {
		data := append(make([]byte, offset), text...)
		from, to := (offset*8+5)/6, len(data)*8/6
		found = append(found,
			base64.RawStdEncoding.EncodeToString(data)[from:to],
			base64.RawURLEncoding.EncodeToString(data)[from:to])
	}
	return found
}

// captureLimit returns how many bytes to capture of a text that is cut to limit:
// enough to know a match that starts before the limit. One that goes on past what
// was captured is masked for being cut off there.
func (m *maskSet) captureLimit(limit int) int {
	if m == nil || len(m.pairs) == 0 {
		return limit
	}
	return limit + min(captureMargin, math.MaxInt-limit)
}

// mask returns text with each known value replaced by its marker, cut to limit
// bytes. The text is what was captured under captureLimit. The limit counts in it,
// not in the masked one: there a marker can be shorter than its value, and would
// let in a part of a match that was not captured in full.
func (m *maskSet) mask(text string, limit int) string {
	cut := len(text) > limit && len(text) >= m.captureLimit(limit)
	masked := m.replace(text, min(len(text), limit), cut)
	return masked[:min(len(masked), limit)]
}

// maskError returns err with its text masked. The error still unwraps to err, so
// it classifies as before. An error that shows no secret is returned as it is.
func (m *maskSet) maskError(err error) error {
	if err == nil {
		return nil
	}
	text := err.Error()
	masked := m.replace(text, len(text), false)
	if masked == text {
		return err
	}
	return &maskedError{text: masked, err: err}
}

// replace returns text up to end, with a marker in place of each range that
// starts before it. cut reports that the text went on past what was captured.
func (m *maskSet) replace(text string, end int, cut bool) string {
	var out strings.Builder
	done := 0
	for _, r := range m.ranges(text, end, cut) {
		out.WriteString(text[done:r.from])
		if r.name == "" {
			out.WriteString(restMarker)
		} else {
			out.WriteString("[secret:" + r.name + "]")
		}
		done = r.to
	}
	if done < end {
		out.WriteString(text[done:end])
	}
	return out.String()
}

// ranges returns the parts of text to mask that start before end, in order. It
// looks inside a match too: replacing only the first of two that overlap would
// leave the end of the second.
func (m *maskSet) ranges(text string, end int, cut bool) []maskRange {
	if m == nil || len(m.pairs) == 0 {
		return nil
	}
	var found []maskRange
	var candidates [][]needle
	steps := m.stepsPerByte * max(len(text), 64*1024)
	for i := 0; i < end && i+minMaskedBytes <= len(text); i++ {
		rest, match := text[i:], maskRange{}
		candidates = m.candidates(rest, candidates[:0])
		for _, needles := range candidates {
			for _, n := range needles {
				if length := n.match(rest, cut, &steps); length > match.longest {
					match = maskRange{from: i, to: i + length, longest: length, name: n.name}
				}
			}
		}
		last := len(found) - 1
		if steps <= 0 {
			if last >= 0 {
				i = max(i, found[last].to)
			}
			return append(found, maskRange{from: i, to: len(text)})
		}
		if match.longest > 0 && last >= 0 && i < found[last].to {
			found[last].to = max(found[last].to, match.to)
			if match.longest > found[last].longest {
				found[last].longest, found[last].name = match.longest, match.name
			}
		} else if match.longest > 0 {
			found = append(found, match)
		}
	}
	return found
}

// candidates appends to found the needles text may start with, by its first two
// bytes, each as it is or as an escape. The text has at least minMaskedBytes bytes.
func (m *maskSet) candidates(text string, found [][]needle) [][]needle {
	escaped, size := unescape(text)
	switch {
	case len(escaped) > 1:
		found = append(found, m.pairs[pairOf(escaped[0], escaped[1])])
	case size > 0:
		found = m.startingWith(escaped[0], text[size:], found)
	}
	return m.startingWith(text[0], text[1:], found)
}

// startingWith is candidates for a first byte that is known already.
func (m *maskSet) startingWith(first byte, rest string, found [][]needle) [][]needle {
	if !m.first[plusAsSpace(first)] {
		return found
	}
	if escaped, size := unescape(rest); size > 0 {
		found = append(found, m.pairs[pairOf(first, escaped[0])])
	}
	return append(found, m.pairs[pairOf(first, rest[0])])
}

// match returns how much of text the needle takes when text starts with it, each
// byte of it written as it is or as an escape, and 0 when it does not. A text that
// ends inside a whole value matches when it holds minMaskedBytes bytes of it: a
// command that is killed can leave the start of a value behind. One that was cut
// matches any needle so. steps is what may still be spent.
func (n needle) match(text string, cut bool, steps *int) int {
	at, matched := 0, 0
	cut = cut || n.whole
	for matched < len(n.text) && at < len(text) && *steps > 0 {
		want, rest := n.text[matched:], text[at:]
		escaped, size := unescape(rest)
		*steps -= max(size, 1)
		switch {
		case n.wrapped && (rest[0] == '\n' || rest[0] == '\r' || escaped == "\n" || escaped == "\r"):
			at += max(size, 1)
		case cut && matched >= minMaskedBytes && size == 0 && len(rest) < 6 && cutEscape.MatchString(rest):
			return len(text)
		case size > 0 && strings.HasPrefix(want, escaped) && (!n.literal || !isLiteral(want, rest[:size])):
			at, matched = at+size, matched+len(escaped)
		case plusAsSpace(want[0]) == plusAsSpace(rest[0]):
			at, matched = at+1, matched+1
		default:
			return 0
		}
	}
	if matched == len(n.text) || cut && at == len(text) && matched >= minMaskedBytes {
		return at
	}
	return 0
}

// isLiteral reports whether the value itself goes on with the escape a text has, or
// ends inside it.
func isLiteral(want, escape string) bool {
	return len(want) > 1 && strings.HasPrefix(want, escape[:min(len(escape), len(want))])
}

// unescape returns what the escape at the start of text stands for, and its
// length: %XX of a URL, or an escape of JSON. The length is 0 when there is none.
func unescape(text string) (string, int) {
	switch {
	case len(text) >= 3 && text[0] == '%':
		if b, ok := unhex(text[1:3]); ok {
			return string([]byte{byte(b)}), 3
		}
	case len(text) >= 6 && text[0] == '\\' && text[1] == 'u':
		if r, ok := unhex(text[2:6]); ok {
			return string(r), 6
		}
	case len(text) >= 2 && text[0] == '\\':
		if i := strings.IndexByte(`"\/bfnrt`, text[1]); i >= 0 {
			return "\"\\/\b\f\n\r\t"[i : i+1], 2
		}
	}
	return "", 0
}

// unhex returns the number that two or four hexadecimal digits write.
func unhex(digits string) (rune, bool) {
	var b [2]byte
	_, err := hex.Decode(b[2-len(digits)/2:], []byte(digits))
	return rune(b[0])<<8 | rune(b[1]), err == nil
}

// pairOf returns the key of the needles that start with a and b.
func pairOf(a, b byte) [2]byte { return [2]byte{plusAsSpace(a), plusAsSpace(b)} }

// plusAsSpace returns b, or a space for "+", which stands for one in a query.
func plusAsSpace(b byte) byte {
	if b == '+' {
		return ' '
	}
	return b
}

// maskedError is an error whose own text would show a secret.
type maskedError struct {
	text string
	err  error
}

// Error returns the masked text.
func (e *maskedError) Error() string { return e.text }

// Unwrap returns the error as it was, so errors.Is and errors.As reach it.
func (e *maskedError) Unwrap() error { return e.err }

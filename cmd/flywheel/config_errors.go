package main

import (
	"errors"
	"fmt"
	"regexp"
	"strings"

	"go.yaml.in/yaml/v3"
)

// yamlProblem is something wrong at a line of the config.
type yamlProblem struct {
	line int
	text string
}

// yamlProblems are the problems an UnmarshalYAML found.
type yamlProblems []yamlProblem

// err returns p as the decoder's own kind of error, which it reports together with
// the others in the file, or nil for none.
func (p yamlProblems) err() error {
	if len(p) == 0 {
		return nil
	}
	lines := make([]string, len(p))
	for i, problem := range p {
		lines[i] = fmt.Sprintf("line %d: %s", problem.line, problem.text)
	}
	return &yaml.TypeError{Errors: lines}
}

// The messages of the decoder that quote the file. Each is matched whole, up to the
// last place where its own words end, since what it quotes can hold anything.
var (
	quotedValue  = regexp.MustCompile(`(?s)^(line \d+: cannot unmarshal)( !!(?:str|int|float|bool|null|seq|map|timestamp|binary|merge))?.*( into .*)$`)
	quotedKey    = regexp.MustCompile(`(?s)^(line \d+: )(mapping key|field) (.*) (already defined at line \d+|not found in (?:type \S+|the config))$`)
	quotedAnchor = regexp.MustCompile(`(?s)^yaml: unknown anchor '(.*)' referenced$`)
	quotedCycle  = regexp.MustCompile(`(?s)^yaml: anchor '.*' value contains itself$`)
	quotedScalar = regexp.MustCompile(`(?s)^yaml: cannot decode (!!\w+) \x60.*\x60 as a (!!\w+)$`)
	// Beside a merge, the decoder says this in the words of the Go runtime, which are
	// "runtime error: hash of unhashable type T" or "hash of unhashable type: T".
	quotedMapKey = regexp.MustCompile(`(?s)^yaml: (?:invalid map key: |(?:runtime error: )?hash of unhashable type).*$`)
)

// hideConfigText returns an error of the YAML decoder without the text it quotes from
// data, the file it read: a password at the wrong depth would otherwise be printed,
// and logged. The line number stays, and so does what readsAsKey.
func hideConfigText(err error, data []byte) error {
	if typeErr, ok := errors.AsType[*yaml.TypeError](err); ok {
		lines := make([]string, len(typeErr.Errors))
		for i, line := range typeErr.Errors {
			lines[i] = hideLineText(line, data)
		}
		return &yaml.TypeError{Errors: lines}
	}
	text := err.Error()
	if match := quotedAnchor.FindStringSubmatch(text); match != nil {
		return fmt.Errorf("yaml: %sunknown anchor; put a text that starts with * in quotes", aliasLine(data, match[1]))
	}
	if match := quotedScalar.FindStringSubmatch(text); match != nil {
		return fmt.Errorf("yaml: cannot decode %s as a %s", match[1], match[2])
	}
	if quotedCycle.MatchString(text) {
		return errors.New("yaml: the value of an anchor contains itself")
	}
	if quotedMapKey.MatchString(text) {
		return errors.New("yaml: a map or a list cannot be a key")
	}
	return err
}

// hideLineText is hideConfigText for one line of a *yaml.TypeError.
func hideLineText(line string, data []byte) string {
	if match := quotedValue.FindStringSubmatch(line); match != nil {
		return match[1] + match[2] + match[3]
	}
	if match := quotedKey.FindStringSubmatch(line); match != nil && !readsAsKey(strings.Trim(match[3], `"`), data) {
		return match[1] + "a " + match[2] + " " + match[4]
	}
	return line
}

// readsAsKey reports whether key, which the config does not take, is written as one in
// data, the file: with a colon after it, and then a space or the end of the line. YAML
// also takes a lone word in a map for a key, as in {command: sync, hunter2}, and that
// may be a secret. A !!binary key can hold bytes that are no text: no pattern can be
// made of them, and they do not read as a key.
func readsAsKey(key string, data []byte) bool {
	written, err := regexp.Compile(`(?m)(?:^|[\s,{"'])` + regexp.QuoteMeta(key) + `["']?[ \t]*:(?:\s|$)`)
	return err == nil && written.Match(data)
}

// topLevelLine returns the line of a top-level key of the file, or 1 for a key that a
// merge brings in.
func topLevelLine(data []byte, key string) int {
	var file yaml.Node
	if err := yaml.Unmarshal(data, &file); err != nil {
		return 1
	}
	nodes := file.Content[0].Content
	for i := 0; i < len(nodes); i += 2 {
		if nodes[i].Value == key {
			return nodes[i].Line
		}
	}
	return 1
}

// aliasLine returns where the file first uses an alias by name, as "line N: ", which
// the decoder does not say. It returns nothing when it finds none outside a comment.
func aliasLine(data []byte, name string) string {
	use := regexp.MustCompile(`(?:^|[\s,:\[{-])\*` + regexp.QuoteMeta(name) + `(?:$|[\s,:\]}])`)
	n := 0
	for line := range strings.Lines(string(data)) {
		n++
		if !strings.HasPrefix(strings.TrimSpace(line), "#") && use.MatchString(line) {
			return fmt.Sprintf("line %d: ", n)
		}
	}
	return ""
}

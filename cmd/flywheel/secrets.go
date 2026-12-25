package main

import (
	"errors"
	"fmt"
	"maps"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"unicode"

	"github.com/mrz1836/go-flywheel/internal/secretref"
	"github.com/mrz1836/go-flywheel/workers"
	"go.yaml.in/yaml/v3"
)

// SecretsConfig is the secrets: key: where the value of each secret is, by name.
type SecretsConfig map[string]workers.SecretSource

// UnmarshalYAML decodes the declarations itself, so that an error names the secret
// and its line. It shows no value, and no key or name the config does not allow,
// since that may be a value in the wrong place.
func (c *SecretsConfig) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.MappingNode {
		return yamlProblems{{node.Line, "secrets must be a map from a name to one of env, file and value"}}.err()
	}
	declared := make(SecretsConfig, len(node.Content)/2)
	var problems yamlProblems
	for i := 0; i < len(node.Content); i += 2 {
		key := aliased(node.Content[i])
		name := key.Value
		if key.Kind != yaml.ScalarNode || !secretref.ValidName(name) {
			problems = append(problems, yamlProblem{key.Line, `the name of a secret must be 1 to 64 letters, digits, "_" or "-"`})
			continue
		}
		if aliased(node.Content[i+1]).ShortTag() == "!!null" {
			// Not named: a lone word is a name with nothing under it too, as in {hunter2}.
			problems = append(problems, yamlProblem{key.Line, "a secret needs one of env, file and value"})
			continue
		}
		line, source, err := decodeSecret(node.Content[i+1])
		if _, twice := declared[name]; twice {
			line, err = key.Line, errors.New("declared twice")
		}
		if err != nil {
			problems = append(problems, yamlProblem{line, fmt.Sprintf("secret %q: %v", name, err)})
			continue
		}
		// The rest of the rules are the ones the workers hold a declaration to.
		if _, err = workers.NewSecrets(map[string]workers.SecretSource{name: source}); err != nil {
			problems = append(problems, yamlProblem{line, err.Error()})
		}
		declared[name] = source
	}
	*c = declared
	return problems.err()
}

// decodeSecret decodes one entry of the secrets: key. The line is where the entry
// is, or what is wrong with it.
func decodeSecret(node *yaml.Node) (line int, source workers.SecretSource, err error) {
	line, node = node.Line, aliased(node)
	if node.Kind != yaml.MappingNode {
		return line, source, errors.New("want one of env, file and value, as in {env: API_TOKEN}")
	}
	fields := map[string]*string{"env": &source.Env, "file": &source.File, "value": &source.Value}
	for i := 0; i < len(node.Content); i += 2 {
		key, field := aliased(node.Content[i]), aliased(node.Content[i+1])
		text, known := fields[key.Value]
		if !known {
			return key.Line, source, errors.New("holds a key that is not env, file or value")
		}
		if field.Kind != yaml.ScalarNode || field.Decode(text) != nil || *text == "" {
			return key.Line, source, fmt.Errorf("%s must be a text that is not empty; put it in quotes if it starts with a special character", key.Value)
		}
	}
	if len(node.Content) != 2 {
		return line, source, errors.New("set exactly one of env, file and value")
	}
	return line, source, nil
}

// aliased returns node, or the node it is an alias of.
func aliased(node *yaml.Node) *yaml.Node {
	if node.Kind == yaml.AliasNode {
		return node.Alias
	}
	return node
}

// newServeSecrets returns the secrets serve's workers share, once the schedules
// hold to them (checkScheduleSecrets). It is never nil, though the config declares
// none: a worker without one would send a reference as it is written. It reads no
// value.
func newServeSecrets(cfg *Config) (*workers.Secrets, error) {
	secrets, err := workers.NewSecrets(cfg.Secrets)
	if err != nil {
		return nil, err
	}
	if err := checkScheduleSecrets(cfg); err != nil {
		return nil, err
	}
	return secrets, nil
}

// checkScheduleSecrets refuses a schedule that names a secret the config does not
// declare, names one where no worker looks for it, or holds one in plain text,
// which the database would store with the schedule and with every job it fires.
// The error names the schedule and the field, never the text.
//
// LoadConfig does not run it, so every command but serve and doctor still works on
// such a file: an operator must be able to cancel a job with it.
func checkScheduleSecrets(cfg *Config) error {
	for i := range cfg.Schedules {
		s := &cfg.Schedules[i]
		for _, text := range s.texts() {
			if err := text.check(cfg.Secrets, s.secretFields()); err != nil {
				return fmt.Errorf("schedule %q: %w", s.Slug, err)
			}
		}
	}
	return nil
}

// takesSecrets says of each field of a schedule that holds text, by its YAML name,
// whether a worker resolves the references in it. It is false for a command line,
// which other users of the machine can read, and where ${secret:1} is ordinary
// shell. A field that is not listed takes none.
var takesSecrets = map[string]bool{
	"env": true, "stdin": true, "url": true, "headers": true, "body": true,

	"command": false, "args": false, "script": false, "inline": false, "shell": false, "module": false,
	"interpreter": false, "targets": false, "binary": false, "dir": false, "method": false,

	"slug": false, "cron": false, "queue": false, "worker": false, "overlap": false, "catch_up": false,
}

// scheduleText is one text of a schedule: what it says, and where it is.
type scheduleText struct {
	// field is the YAML name of the field it is in.
	field string
	// key is its name in a map: a header, or a variable.
	key string
	// path names it in an error, as in shell.env.DB_PASSWORD.
	path string
	text string
	// before is the entry ahead of it in a list, which may be a flag it is the value of.
	before string
}

// secretWords are what the name of a secret often ends in, for doctor's notes. The
// names that are refused, below, are fewer, so that ordinary text passes.
const secretWords = `token|secret|password|passwd|passphrase|(?:\b|_|pg|ssh|db)pass|(?:[-_]|db)pwd|` +
	`(?:api|access|auth|private|secret)[-_]?key|signature|credentials|authorization|cookie`

var (
	refusedHeader   = regexp.MustCompile(`(?i)^(?:(?:proxy-)?authorization|cookie)$`)
	refusedVariable = regexp.MustCompile(`(?i)(?:token|secret|password|passwd|api_key|secret_key|secret_access_key)$`)

	// secretName is a name that a secret often has.
	secretName = regexp.MustCompile(`(?i)(?:` + secretWords + `)$`)
	// secretAssigned is such a name with a value: --token=x, "password": "x", ?key=x or
	// Authorization: Bearer x.
	secretAssigned = regexp.MustCompile(`(?i)(?:` + secretWords + `|[?&](?:key|sig|auth))(?:\\?["'])?[ \t]*[=:][ \t]*(?:\\?["'])?` +
		`((?:(?:bearer|basic)[ \t]+)?[^\s"'&=][^\s"'&]*)`)
	// urlPassword is what follows the :// of a URL, up to the end of its password. The
	// password may have a / in it, though the URL is not valid then, since the database
	// would store it all the same. Digits up to a / are a port.
	urlPassword     = regexp.MustCompile(`^[^:/?#\[\s]*:(.+?)@`)
	portNotPassword = regexp.MustCompile(`^\d*[/?#\s]`)
)

// texts returns every text of the entry: its own fields, and those of the spec its
// worker runs with, in the order the types list them.
func (s ScheduleEntry) texts() []scheduleText {
	return append(textsOf("", reflect.ValueOf(s)), textsOf(s.Worker+".", reflect.ValueOf(s.spec()).Elem())...)
}

// textsOf returns the texts of a struct of the config, which it finds by their
// type, so it cannot miss a field that is added later. A field that is itself a
// struct, or a pointer to one, is left out. A name in a map is a text too, of no
// field, since a reference does not work there.
func textsOf(prefix string, spec reflect.Value) []scheduleText {
	var found []scheduleText
	for i := range spec.NumField() {
		field, value := spec.Type().Field(i).Tag.Get("yaml"), spec.Field(i)
		path := prefix + field
		if value.Kind() == reflect.String {
			found = append(found, scheduleText{field: field, path: path, text: value.String()})
			continue
		}
		switch texts := value.Interface().(type) {
		case []string:
			before := ""
			for n, text := range texts {
				found = append(found, scheduleText{field: field, path: fmt.Sprintf("%s[%d]", path, n), text: text, before: before})
				before = text
			}
		case map[string]string:
			for _, key := range slices.Sorted(maps.Keys(texts)) {
				found = append(found, scheduleText{field: field, key: key, path: path + "." + key, text: texts[key]},
					scheduleText{path: "a name in " + path, text: key})
			}
		}
	}
	return found
}

// secretFields lists the fields of the entry's worker that take a reference, for an
// error or a note about one that does not.
func (s ScheduleEntry) secretFields() string {
	var fields []string
	spec := reflect.TypeOf(s.spec()).Elem()
	for i := range spec.NumField() {
		if field := spec.Field(i).Tag.Get("yaml"); takesSecrets[field] {
			fields = append(fields, s.Worker+"."+field)
		}
	}
	last := len(fields) - 1
	if last == 0 {
		return fields[0]
	}
	return strings.Join(fields[:last], ", ") + " or " + fields[last]
}

// check reports what is wrong with t under the declared secrets. fields are the
// ones that take a reference.
func (t scheduleText) check(declared SecretsConfig, fields string) error {
	// With no colon, or no space after it, YAML takes the value for a part of the name,
	// so the name is not shown. One with a colon and a value of its own is sound.
	if strings.ContainsFunc(t.key, unicode.IsSpace) || strings.Contains(t.key, "=") || t.text == "" && strings.Contains(t.key, ":") {
		return fmt.Errorf("%s has a name with a space or = in it, or with a : and no value; "+
			"write NAME: value, with a space after the colon", strings.TrimSuffix(t.path, "."+t.key))
	}
	names, err := secretref.Names(t.text)
	if !takesSecrets[t.field] {
		for _, name := range names {
			if _, ok := declared[name]; ok {
				return fmt.Errorf("%s cannot hold the secret %q; pass it through %s", t.path, name, fields)
			}
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("%s: %w", t.path, err)
	}
	for _, name := range names {
		if _, ok := declared[name]; !ok {
			return fmt.Errorf("%s refers to the secret %q, which is not declared; "+
				"declare it under secrets:, or write $${secret: for the text itself", t.path, name)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(declared)) {
		if slip := "${secrets:" + name + "}"; strings.Contains(t.text, slip) {
			return fmt.Errorf("%s has %s, which is sent as it is; write ${secret:%s}", t.path, slip, name)
		}
	}
	if t.holdsPlainSecret() {
		return fmt.Errorf("%s holds a secret in plain text; declare it under secrets:, and write ${secret:NAME} here", t.path)
	}
	return nil
}

// holdsPlainSecret reports whether t is a secret written out, by the name it goes
// under.
func (t scheduleText) holdsPlainSecret() bool {
	switch t.field {
	case "headers":
		return isPlainText(t.text) && refusedHeader.MatchString(t.key)
	case "env":
		return isPlainText(t.text) && refusedVariable.MatchString(t.key)
	case "url":
		// A reference has a colon in it, so a byte that no URL has stands in for each.
		url, _ := secretref.Expand(t.text, func(string) (string, error) { return "\x00", nil })
		if scheme, rest, found := strings.Cut(url, "://"); found && !strings.ContainsAny(scheme, "/?#") {
			url = rest
		}
		password := passwordIn(url)
		return password != "" && !strings.Contains(password, "\x00")
	}
	return false
}

// isPlainText reports whether text says something with no reference in it.
func isPlainText(text string) bool {
	names, _ := secretref.Names(text)
	return text != "" && len(names) == 0
}

// passwordIn returns the password in what follows the :// of a URL, or nothing.
func passwordIn(url string) string {
	match := urlPassword.FindStringSubmatch(url)
	if match == nil || portNotPassword.MatchString(match[1]) {
		return ""
	}
	return match[1]
}

// scheduleSecretNotes returns a note for each text of the schedules that serve accepts
// and that seems to hold a secret, or to name one where a reference does not work. A
// note gives the place, not the text.
func scheduleSecretNotes(cfg *Config) []string {
	var notes []string
	for i := range cfg.Schedules {
		s := &cfg.Schedules[i]
		for _, t := range s.texts() {
			advice := "write ${secret:NAME} here"
			if !takesSecrets[t.field] {
				advice = "pass it through " + s.secretFields()
				names, _ := secretref.Names(t.text)
				for _, name := range names {
					if strings.Trim(name, "0123456789") != "" { // ${secret:1} is ordinary shell
						notes = append(notes, fmt.Sprintf("schedule %q: %s names the secret %q, which is not declared, "+
							"and a reference does not work here; declare it, and %s", s.Slug, t.path, name, advice))
					}
				}
			}
			if t.seemsPlainSecret(cfg.Secrets) {
				notes = append(notes, fmt.Sprintf("schedule %q: %s seems to hold a secret in plain text, which the database stores; "+
					"declare it under secrets:, and %s", s.Slug, t.path, advice))
			}
		}
	}
	return notes
}

// seemsPlainSecret reports whether t seems to be, or to hold, a secret written out. A
// value with a $ in it is taken for a variable, which is how a command line should get
// a secret, and so is a reference.
func (t scheduleText) seemsPlainSecret(declared SecretsConfig) bool {
	if secretName.MatchString(t.key) && isPlainText(t.text) {
		return true
	}
	for _, source := range declared {
		// A shorter value is likely to be ordinary text too.
		if value := strings.TrimSpace(source.Value); len(value) >= secretref.MinMaskedBytes && strings.Contains(t.text, value) {
			return true
		}
	}
	text := strings.ReplaceAll(t.text, "${secret:", "$")
	if strings.HasPrefix(t.before, "-") && secretName.MatchString(t.before) &&
		text != "" && !strings.HasPrefix(text, "-") && !strings.Contains(text, "$") {
		return true
	}
	for _, match := range secretAssigned.FindAllStringSubmatch(text, -1) {
		if !strings.ContainsAny(match[1], "$([") { // nor is a call, in a script, a value
			return true
		}
	}
	for _, url := range strings.Split(text, "://")[1:] {
		if password := passwordIn(url); password != "" && !strings.Contains(password, "$") {
			return true
		}
	}
	return false
}

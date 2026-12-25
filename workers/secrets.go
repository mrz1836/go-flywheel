package workers

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/internal/secretref"
)

// maxSecretFileBytes bounds a secret's file, so a wrong path cannot fill memory.
const maxSecretFileBytes = 64 * 1024

// Secrets resolves the ${secret:NAME} references in a job's args when an attempt
// starts, and masks their values in what the attempt records. The job's row holds
// the reference, never the value, and the next attempt uses a value that changed.
//
//	secrets, err := workers.NewSecrets(map[string]workers.SecretSource{
//		"api_token":   {Env: "API_TOKEN"},
//		"db_password": {File: "/run/secrets/db_password"},
//	})
//	...
//	flywheel.Register(reg, workers.HTTPWorker{Secrets: secrets})
//
// The command workers resolve the values of Env, and Stdin; HTTPWorker the URL, the
// values of Headers, and Body. No other field takes a reference.
//
// A reference may be part of a longer text, as in "Bearer ${secret:api_token}",
// and $${secret: writes the text ${secret: itself. A value goes in as it is, and
// is not searched for references. Percent-encode one that goes into a URL, in the
// secret itself: a "/", "#", "?" or "@" as it is can change where the request goes.
// A reference to a secret that is not declared or cannot be read fails the attempt,
// which is retried; a malformed one is a permanent failure.
//
// Only a declared secret can be named, but whoever may enqueue a job for a worker
// that has a Secrets may use every one of them, and with HTTPWorker may send it
// anywhere.
//
// Masking replaces a value with [secret:NAME] in the captured output and the error,
// and in the text of a panic in HTTPWorker's Doer. It covers the current and the
// previous value of each secret this Secrets has read, whether or not the job asked
// for it; Check reads them all. It finds a value as it is, percent-encoded or
// decoded, escaped for JSON, and in base64, alone or inside a longer text, as in
// HTTP Basic, with line breaks in it or not. It also finds the first 8 bytes or more
// of a value at the very end of the output, where a command that was killed can
// leave them.
//
// Some parts of a value are found by themselves: each line of a value of several,
// without the spaces, brackets and quotes around it, when 8 bytes with 4 letters or
// digits are left; the password of a URL; and of an http or https URL without a
// password, its user, and its path by the same rule as a line.
//
// It is a safety net, not a boundary. What it does not find: a value under 8
// bytes, since hiding "1234" would hide ordinary output; one that a command
// reverses, splits, hashes or changes the case of; one written in hexadecimal, as
// the numbers of its bytes, for HTML, escaped twice, or in base64 whose lines are
// indented; an emoji escaped for JSON; any other part of a value. So declare the
// part that is secret by itself, a token and not the URL around it. Output with so
// many near matches of a long secret that masking it would take too long ends early,
// in "[rest not shown: too many near matches of a secret]".
//
// A Secrets is safe for concurrent use. Create it with NewSecrets, and do not copy
// it.
type Secrets struct {
	mu sync.Mutex
	// sources is replaced as a whole and never changed, so a reader may keep it.
	sources map[string]SecretSource
	// known holds the values read so far.
	known map[string]secretValues
	// masks is built from known whenever that changes, and shared by attempts.
	masks *maskSet
}

// SecretSource says where a secret's value is. Exactly one field is set. One newline at
// the end of the value is dropped, wherever it comes from: editors, YAML blocks and
// command substitutions leave one, and no header can hold it.
type SecretSource struct {
	// Env names a variable of this process's own environment.
	Env string
	// File is the path of a file that holds the value: absolute, or starting with
	// ~/ for this process's home directory ($HOME on Unix). It must be a regular
	// file of at most 64 KiB.
	File string
	// Value is the value itself. Printing a source, or encoding it as JSON, leaves it
	// out.
	Value string `json:"-"`
}

// String returns where the value is, and never a value: "env API_TOKEN", "file
// /run/secrets/db_password", or "(not shown)".
func (s SecretSource) String() string {
	switch {
	case s.Env != "":
		return "env " + s.Env
	case s.File != "":
		return "file " + s.File
	default:
		return "(not shown)"
	}
}

// GoString returns what String does, so %#v shows no value either.
func (s SecretSource) GoString() string { return s.String() }

// secretValues are the values of one secret that are masked. A command can still
// hold the previous one for a while after a rotation.
type secretValues struct{ current, previous string }

// NewSecrets returns a Secrets over sources, by name. A name is 1 to 64 letters,
// digits, "_" or "-". It checks the names and the shape of each source, and reads no
// value: Check does that.
func NewSecrets(sources map[string]SecretSource) (*Secrets, error) {
	s := &Secrets{}
	if err := s.Replace(sources); err != nil {
		return nil, err
	}
	return s, nil
}

// Replace swaps the declared secrets for sources, or changes nothing and returns an
// error, under the rules of NewSecrets. Attempts already running keep what they
// resolved. The values read for a name that sources leaves out are forgotten, and
// those of a name it keeps are still masked.
func (s *Secrets) Replace(sources map[string]SecretSource) error {
	for _, name := range slices.Sorted(maps.Keys(sources)) {
		if err := sources[name].check(name); err != nil {
			return err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	known := make(map[string]secretValues, len(sources))
	for name := range sources {
		if values, ok := s.known[name]; ok {
			known[name] = values
		}
	}
	s.sources, s.known, s.masks = maps.Clone(sources), known, newMaskSet(known)
	return nil
}

// String returns the declared names with their sources, and never a value.
func (s *Secrets) String() string { return fmt.Sprint(s.declared()) }

// GoString returns what String does, so %#v shows no value either.
func (s *Secrets) GoString() string { return s.String() }

// Check reads every declared secret, and reports each that cannot be read now or
// is too short to mask, in the order of their names. The errors hold no value and
// no path. The values it reads are masked from then on, in the output of jobs that
// do not use them too, so call it at the start and after a Replace.
func (s *Secrets) Check() []error {
	sources := s.declared()
	read := make(map[string]string, len(sources))
	var errs []error
	for _, name := range slices.Sorted(maps.Keys(sources)) {
		value, err := readSecret(sources, name)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		read[name] = value
		if len(strings.TrimSpace(value)) < minMaskedBytes {
			errs = append(errs, fmt.Errorf("secret %q: value is under %d bytes, too short to mask", name, minMaskedBytes))
		}
	}
	s.remember(read)
	return errs
}

// attemptSecrets is what one attempt holds of a Secrets. Its masks never change,
// so a rotation or a Replace while the attempt runs takes nothing from them.
type attemptSecrets struct {
	*maskSet
	// used reports whether a secret's value went into the args.
	used bool
}

// resolve starts an attempt: it replaces the references in texts and in the values
// of a map, and returns what the attempt masks. The map is replaced by a new one,
// so the job's args keep their own. On an error nothing is replaced. Each secret
// is read once, however often it is named. A nil Secrets replaces and masks
// nothing.
func (s *Secrets) resolve(values *map[string]string, texts ...*string) (attemptSecrets, error) {
	if s == nil {
		return attemptSecrets{}, nil
	}
	sources, read := s.declared(), make(map[string]string)
	value := func(name string) (string, error) {
		if v, ok := read[name]; ok {
			return v, nil
		}
		v, err := readSecret(sources, name)
		if err == nil {
			read[name] = v
		}
		return v, err
	}

	var err error
	newTexts := make([]string, len(texts))
	for i, text := range texts {
		if newTexts[i], err = expandReferences(*text, value); err != nil {
			return attemptSecrets{}, err
		}
	}
	newValues := make(map[string]string, len(*values))
	// In order, so that each attempt of a job fails with the same text.
	for _, key := range slices.Sorted(maps.Keys(*values)) {
		if newValues[key], err = expandReferences((*values)[key], value); err != nil {
			return attemptSecrets{}, err
		}
	}

	*values = newValues
	for i, text := range texts {
		*text = newTexts[i]
	}
	return attemptSecrets{maskSet: s.remember(read), used: len(read) > 0}, nil
}

// declared returns the declarations in force.
func (s *Secrets) declared() map[string]SecretSource {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sources
}

// remember stores the values just read, and returns the masks that cover them. It
// is one locked step, so whatever other attempts read, the masks hold these
// values. That includes a name a Replace has dropped since it was read, which
// stays known until the next Replace.
func (s *Secrets) remember(read map[string]string) *maskSet {
	s.mu.Lock()
	defer s.mu.Unlock()
	changed := false
	for name, value := range read {
		if last := s.known[name].current; last != value {
			s.known[name] = secretValues{current: value, previous: last}
			changed = true
		}
	}
	if changed {
		s.masks = newMaskSet(s.known)
	}
	return s.masks
}

// expandReferences returns text with its references replaced by what value returns
// for each. No retry can mend a malformed one.
func expandReferences(text string, value func(name string) (string, error)) (string, error) {
	expanded, err := secretref.Expand(text, value)
	if errors.Is(err, secretref.ErrMalformed) {
		return "", flywheel.Permanent(err)
	}
	return expanded, err
}

// check reports a declaration NewSecrets refuses.
func (s SecretSource) check(name string) error {
	switch {
	case !secretref.ValidName(name):
		return fmt.Errorf(`secret %q: a name is 1 to 64 letters, digits, "_" or "-"`, name)
	case nonEmptyCount(s.Env, s.File, s.Value) != 1:
		return fmt.Errorf("secret %q: set exactly one of env, file and value", name)
	case s.File != "" && !filepath.IsAbs(s.File) && !strings.HasPrefix(s.File, "~/"):
		return fmt.Errorf("secret %q: file must be an absolute path, or start with ~/", name)
	}
	return nil
}

// readSecret returns the value a declared secret has now. Its errors name the
// secret and the reason only.
func readSecret(sources map[string]SecretSource, name string) (string, error) {
	source, ok := sources[name]
	if !ok {
		return "", fmt.Errorf("secret %q: not declared", name)
	}
	value, err := source.read()
	if err == nil && value == "" {
		err = errors.New("value is empty")
	}
	if err != nil {
		return "", fmt.Errorf("secret %q: %w", name, err)
	}
	return value, nil
}

// read returns the value s points at, without one final newline.
func (s SecretSource) read() (string, error) {
	value := s.Value
	switch {
	case s.Env != "":
		var ok bool
		if value, ok = os.LookupEnv(s.Env); !ok {
			return "", errors.New("environment variable is not set")
		}
	case s.File != "":
		var err error
		if value, err = readSecretFile(s.File); err != nil {
			return "", err
		}
	}
	if line, ok := strings.CutSuffix(value, "\n"); ok {
		value = strings.TrimSuffix(line, "\r")
	}
	return value, nil
}

// readSecretFile returns the content of a secret's file.
func readSecretFile(path string) (string, error) {
	if rest, ok := strings.CutPrefix(path, "~/"); ok {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", errors.New("home directory is unknown")
		}
		path = filepath.Join(home, rest)
	}
	// Before the file is opened: opening a FIFO waits for a writer.
	info, err := os.Stat(path)
	if err != nil {
		return "", fileReason(err)
	}
	if !info.Mode().IsRegular() {
		return "", errors.New("not a regular file")
	}
	file, err := os.Open(path) //nolint:gosec // the path is the operator's own declaration
	if err != nil {
		return "", fileReason(err)
	}
	defer func() { _ = file.Close() }()
	// The size is what can be read, not what Stat said: the file may still grow.
	content, err := io.ReadAll(io.LimitReader(file, maxSecretFileBytes+1))
	if err != nil {
		return "", fileReason(err)
	}
	if len(content) > maxSecretFileBytes {
		return "", fmt.Errorf("file is larger than %d KiB", maxSecretFileBytes/1024)
	}
	return string(content), nil
}

// fileReason returns why a file could not be read, without its path.
func fileReason(err error) error {
	if errors.Is(err, fs.ErrNotExist) {
		return errors.New("file not found")
	}
	if pathErr, ok := errors.AsType[*fs.PathError](err); ok {
		return pathErr.Err
	}
	return errors.New("file cannot be read")
}

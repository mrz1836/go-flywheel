package workers

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"net/url"
	"strings"
	"testing"
	"unicode/utf8"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// maskOf returns the masks of one current value per name.
func maskOf(values map[string]string) *maskSet {
	known := make(map[string]secretValues, len(values))
	for name, value := range values {
		known[name] = secretValues{current: value}
	}
	return newMaskSet(known)
}

// TestSecretMaskForms writes each encoded form out by hand, so a form is held to
// what other programs print and not to the encoder that built it.
func TestSecretMaskForms(t *testing.T) {
	t.Parallel()
	const (
		odd    = `pa/ss "w<rd>&é+`
		binary = "~~~???>>>"
		inner  = "inner-value"
		outer  = "outer-inner-value-outer"
		lines  = "first-line-of-key\r\nshort\nsecond-line-of-key"
		twice  = "abcdefgh-abcdefgh"
		long   = "a token that is long enough to be wrapped when it is written in base64, twice over"
		packed = "dXNlcjogYSB0b2tlbiB0aGF0IGlzIGxvbmcgZW5vdWdoIHRvIGJlIHdyYXBwZWQgd2hlbiBpdCBpcyB3cml0dGVuIGluIGJhc2U2NCwgdHdpY2Ugb3Zlcgo=" // "user: ", long and a newline
	)
	tests := []struct {
		name   string
		values map[string]string
		text   string
		want   string
	}{
		{"nothing known", nil, "plain " + odd, "plain " + odd},
		{"no match", map[string]string{"s": odd}, "plain output", "plain output"},
		{"empty text", map[string]string{"s": odd}, "", ""},
		{"the value", map[string]string{"s": odd}, "a " + odd + " b", "a [secret:s] b"},
		{"every occurrence", map[string]string{"s": binary}, binary + " " + binary, "[secret:s] [secret:s]"},
		{"query escaped", map[string]string{"s": odd}, "?q=pa%2Fss+%22w%3Crd%3E%26%C3%A9%2B&r=1", "?q=[secret:s]&r=1"},
		{"path escaped", map[string]string{"s": odd}, "/x/pa%2Fss%20%22w%3Crd%3E&%C3%A9+/y", "/x/[secret:s]/y"},
		{"in JSON", map[string]string{"s": odd}, `{"p":"pa/ss \"w<rd>&é+"}`, `{"p":"[secret:s]"}`},
		{"in JSON escaped for HTML", map[string]string{"s": odd}, `{"p":"pa/ss \"w\u003crd\u003e\u0026é+"}`, `{"p":"[secret:s]"}`},
		{"base64", map[string]string{"s": binary}, "b fn5+Pz8/Pj4+", "b [secret:s]"},
		{"base64 for URLs", map[string]string{"s": binary}, "b fn5-Pz8_Pj4-", "b [secret:s]"},
		{"base64 with padding", map[string]string{"s": binary + "!"}, "b fn5+Pz8/Pj4+IQ==", "b [secret:s]Q=="},
		{"base64 without padding", map[string]string{"s": binary + "!"}, "b fn5-Pz8_Pj4-IQ", "b [secret:s]Q"},
		{"base64 of the value and a newline", map[string]string{"s": binary + "!"}, "b fn5+Pz8/Pj4+IQo=", "b [secret:s]Qo="},
		{"base64 at 64 columns", map[string]string{"s": long}, packed[:64] + "\n" + packed[64:] + " end", "dXNlcjog[secret:s]go= end"},
		{"base64 at 76 columns", map[string]string{"s": long}, packed[:76] + "\r\n" + packed[76:] + " end", "dXNlcjog[secret:s]go= end"},
		{"base64 at 64 columns, in JSON", map[string]string{"s": long}, packed[:64] + `\n` + packed[64:] + `" end`, `dXNlcjog[secret:s]go=" end`},
		{
			"a password in a URL, as HTTP Basic",
			map[string]string{"s": "https://user:p%40ss-word-2024@x.test/a"},
			"Basic dXNlcjpwQHNzLXdvcmQtMjAyNA==, or p@ss-word-2024.", "Basic dXNlcjp[secret:s]A==, or [secret:s].",
		},
		{
			"a token in a URL, as HTTP Basic",
			map[string]string{"s": "https://hunter2-hunter2@x.test/a"},
			"Basic aHVudGVyMi1odW50ZXIyOg==", "Basic [secret:s]Og==",
		},
		{"the user of a URL with a password", map[string]string{"s": "https://postgres:hunter2-hunter2@x.test/a"}, "postgres is up", "postgres is up"},
		{"the user of a database", map[string]string{"s": "postgres://postgres@db:5432/app"}, "postgres is up", "postgres is up"},
		{"the password of a database", map[string]string{"s": "postgres://app:hunter2-hunter2@db/reporting"}, "bad hunter2-hunter2!", "bad [secret:s]!"},
		{"the name of a database", map[string]string{"s": "postgres://app:hunter2-hunter2@db/reporting"}, "wrote /reporting/a", "wrote /reporting/a"},
		{"the path of a URL with a password", map[string]string{"s": "https://app:hunter2-hunter2@x.test/reporting"}, "wrote /reporting/a", "wrote /reporting/a"},
		{
			"the path of a URL without its query",
			map[string]string{"s": "https://x.test/services/T0/B0/xyz?key=v"},
			"Cannot POST /services/T0/B0/xyz.", "Cannot POST [secret:s].",
		},
		{
			"the start of a URL's path, at the end",
			map[string]string{"s": "https://hooks.example.com/services/T0/B0/xyzxyz"},
			"read /etc/services", "read /etc/services",
		},
		{"a value decoded and trimmed", map[string]string{"s": "%20hunter2-hunter2%0A"}, "<hunter2-hunter2>", "<[secret:s]>"},
		{"a line that is a password", map[string]string{"s": "login: app\np@$$w0rd!\n"}, "bad p@$$w0rd! given", "bad [secret:s] given"},
		{
			"a line of JSON, without its punctuation",
			map[string]string{"s": "{\n  \"data\": {\n    \"token\": \"abcdef\"\n  }\n}"},
			"\"data\": {\n\"token\": \"abcdef\",", "\"data\": {\n\"[secret:s]\",",
		},
		{
			"a line with few letters or digits",
			map[string]string{"s": "a token\n--- 1 of 2 ---\n==========\nabcdefgh"},
			"==========\nother\n==========\n", "==========\nother\n==========\n",
		},
		{"several lines, whole", map[string]string{"s": lines}, "k=" + lines + ".", "k=[secret:s]."},
		{
			"several lines, one by one",
			map[string]string{"s": lines},
			"1 second-line-of-key\n2 short\n3 first-line-of-key\r\nend", "1 [secret:s]\n2 short\n3 [secret:s]\r\nend",
		},
		{"the start of a line, at the end", map[string]string{"s": "first line of a key\nsecond line of a key"}, "the second line", "the second line"},
		{"several lines, in JSON", map[string]string{"s": lines}, `"first-line-of-key\r\nshort\nsecond-line-of-key"`, `"[secret:s]"`},
		{"a value that ends in a newline", map[string]string{"s": binary + "\n"}, "b " + binary + " c", "b [secret:s] c"},
		{"8 bytes", map[string]string{"s": "12345678"}, "a 12345678 b", "a [secret:s] b"},
		{"under 8 bytes", map[string]string{"s": "1234567"}, "a 1234567 b", "a 1234567 b"},
		{"under 8 bytes, encoded", map[string]string{"s": "~~~???"}, "a fn5+Pz8/ b", "a fn5+Pz8/ b"},
		{"the longer of two values", map[string]string{"a": inner, "z": outer}, outer + " " + inner, "[secret:z] [secret:a]"},
		{
			"two values that start alike",
			map[string]string{"long": "hunter2-hunter2-and-more", "short": "hunter2-hunter2"},
			"hunter2-hunter2-and-more hunter2-hunter2 hunter2-hunter2-and-less.", "[secret:long] [secret:short] [secret:short]-and-less.",
		},
		{
			"the shorter of two that start alike, at the end",
			map[string]string{"long": "hunter2-hunter2-and-more", "short": "hunter2-hunter2"},
			"it ends in hunter2-hunter2", "it ends in [secret:short]",
		},
		{
			"two values that overlap",
			map[string]string{"a": "abcdefgh12345", "z": "12345ijklmnopq"},
			"x abcdefgh12345ijklmnopq y", "x [secret:z] y",
		},
		{"a value that overlaps itself", map[string]string{"s": twice}, "x abcdefgh-abcdefgh-abcdefgh y", "x [secret:s] y"},
		{"two values that touch", map[string]string{"a": "abcdefgh", "z": "ijklmnop"}, "abcdefghijklmnop", "[secret:a][secret:z]"},
		{"one value under two names", map[string]string{"z": binary, "b": binary, "c": binary}, binary, "[secret:b]"},
		{"a marker is not masked again", map[string]string{"a": "abcdefgh", "b": "[secret:"}, "abcdefgh", "[secret:a]"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, maskOf(tt.values).mask(tt.text, 1000))
		})
	}
}

// TestMaskAtEachOffsetFromTheLimit slides a secret over the limit, with
// earlier secrets before it whose markers are shorter than what they replace.
// Counting the limit in the masked text would then let part of the last one in.
func TestMaskAtEachOffsetFromTheLimit(t *testing.T) {
	t.Parallel()
	const (
		value = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ!"
		mark  = "[secret:s]"
		limit = 400
	)
	masks := maskOf(map[string]string{"s": value})
	for formName, form := range map[string]string{
		"value": value, "base64": base64.RawStdEncoding.EncodeToString([]byte(value)),
	} {
		for earlier := range 4 {
			t.Run(fmt.Sprintf("%s after %d", formName, earlier), func(t *testing.T) {
				t.Parallel()
				head := strings.Repeat(value+" ", earlier)
				maskedHead := strings.Repeat(mark+" ", earlier)
				for start := limit - len(form) - 1; start <= limit+1; start++ {
					filler := strings.Repeat(".", start-len(head))
					text := head + filler + form + " and more output"
					captured := text[:min(len(text), masks.captureLimit(limit))]

					got := masks.mask(captured, limit)

					require.LessOrEqual(t, len(got), limit)
					for i := range len(form) - minMaskedBytes + 1 {
						require.NotContains(t, got, form[i:i+minMaskedBytes], "a secret at %d leaves a part", start)
					}
					want := maskedHead + text[len(head):min(start, limit)]
					if start < limit {
						want += mark
					}
					if end := start + len(form); end < limit {
						want += text[end:limit]
					}
					require.Equal(t, want[:min(len(want), limit)], got, "a secret at %d", start)
				}
			})
		}
	}
}

func TestSecretMaskCutsToTheLimit(t *testing.T) {
	t.Parallel()
	masks := maskOf(map[string]string{"s": "abcdefgh"})
	assert.Equal(t, "[sec", masks.mask("abcdefgh and more", 4), "a marker longer than its value is cut too")
	assert.Equal(t, "plain", masks.mask("plain text", 5))
	assert.Equal(t, "plain", (*maskSet)(nil).mask("plain text", 5), "with nothing known the text is still cut")
}

func TestCaptureLimitHasASmallMargin(t *testing.T) {
	t.Parallel()
	assert.Equal(t, 100, (*maskSet)(nil).captureLimit(100))
	assert.Equal(t, 100, maskOf(map[string]string{"s": "1234567"}).captureLimit(100), "a value that is not masked needs no margin")
	masks := maskOf(map[string]string{"s": strings.Repeat("a long value ", 5000)})
	assert.Equal(t, 100+captureMargin, masks.captureLimit(100), "the margin does not grow with the value")
	assert.Equal(t, math.MaxInt, masks.captureLimit(math.MaxInt), "no limit stays no limit")
}

// TestMaskReadsEachEscape writes each byte of a value in every way it can stand in
// a text, and holds each way to be read alone.
func TestMaskReadsEachEscape(t *testing.T) {
	t.Parallel()
	for value, written := range map[string][]string{
		"/":          {"/", "%2F", "%2f", `\/`, `\u002f`, `\u002F`},
		" ":          {" ", "+", "%20", `\u0020`},
		"+":          {"+", " ", "%2B", "%2b", `\u002b`},
		"%":          {"%", "%25", `\u0025`},
		`\`:          {`\`, "%5C", "%5c", `\\`, `\u005c`},
		`"`:          {`"`, "%22", `\"`, `\u0022`},
		"\n":         {"\n", "%0A", "%0a", `\n`, `\u000a`},
		"\r\t\b\f":   {"\r\t\b\f", "%0D%09%08%0C", `\r\t\b\f`, `\u000d\u0009\u0008\u000c`},
		"é":          {"é", "%C3%A9", "%c3%a9", `\u00e9`, `\u00E9`},
		"\U0001f511": {"\U0001f511", "%F0%9F%94%91"},
		"\xff":       {"\xff", "%FF", "%ff"},
		"%25":        {"%25", "%2525", `\u002525`},
		`\\`:         {`\\`, `\\\\`, "%5C%5C", `\%5C`},
		`\u005c`:     {`\u005c`, `\\u005c`},
	} {
		masks := maskOf(map[string]string{"s": "start" + value + "end", "last": "the end" + value})
		for _, w := range written {
			assert.Equal(t, "<[secret:s]>", masks.mask("<start"+w+"end>", 100), "%q written %q", value, w)
		}
	}
}

// TestMaskEndsInsideAValue cuts a text off at each place inside a written value.
func TestMaskEndsInsideAValue(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "[secret:s]", maskOf(map[string]string{"s": "hunter2-hunter2%secret"}).mask("hunter2-hunter2%2", 100), "a cut %25")
	assert.Equal(t, "[secret:s]", maskOf(map[string]string{"s": `hunter2-hunter2\secret`}).mask(`hunter2-hunter2\u00`, 100), `a cut \u005c`)
	assert.Equal(t, "[secret:s]", maskOf(map[string]string{"s": "1234567%2"}).mask("1234567%2", 100), "a whole value that looks cut")
	assert.Equal(t, "<[secret:s]", maskOf(map[string]string{"s": "one line\nhunter2-hunter2%2"}).mask("<hunter2-hunter2%2", 100), "a whole line that looks cut")
	masks := maskOf(map[string]string{"s": "p@ss/word \U0001f511 2024"})
	for _, written := range []string{"p@ss/word \U0001f511 2024", "p%40ss%2Fword+%F0%9F%94%91+2024", `p\u0040ss\/word 🔑 2024`} {
		eighth := strings.Index(written, "rd") + 1 // the text up to 8 bytes of the value, the first that is masked
		for end := range len(written) {
			got := masks.mask("key="+written[:end], 100)
			if end < eighth {
				assert.Equal(t, "key="+written[:end], got)
			} else {
				assert.Equal(t, "key=[secret:s]", got, "cut to %q", written[:end])
			}
		}
	}
}

// TestMaskBase64InsideAText encodes a value with each kind of text around it, and
// allows only the characters that share bits with that text to stay.
func TestMaskBase64InsideAText(t *testing.T) {
	t.Parallel()
	const value = "~~~a value???>>>"
	masks := maskOf(map[string]string{"s": value})
	for _, encoding := range []*base64.Encoding{base64.StdEncoding, base64.URLEncoding} {
		for before := range 4 {
			for after := range 4 {
				head, tail := strings.Repeat("<", before), strings.Repeat(">", after)
				text := encoding.EncodeToString([]byte(head + value + tail))
				got := masks.mask(text, 100)
				left, right, found := strings.Cut(got, "[secret:s]")
				require.True(t, found, text)
				assert.LessOrEqual(t, len(left), (before*8+5)/6)
				assert.LessOrEqual(t, len(right), (after*8+5)/6+3, "with the padding")
			}
		}
	}
}

// TestMaskBase64BrokenAfterItsFirstCharacter breaks the lines of a base64 text
// right behind the first character that a value decides.
func TestMaskBase64BrokenAfterItsFirstCharacter(t *testing.T) {
	t.Parallel()
	const value = "hunter2-hunter2"
	text := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("<", 47) + value))
	for _, lineBreak := range []string{"\n", "\r\n", `\n`, `\r\n`} {
		got := maskOf(map[string]string{"s": value}).mask(text[:64]+lineBreak+text[64:], 200)
		assert.Equal(t, text[:63]+"[secret:s]I=", got, "%q", lineBreak)
	}
}

// TestMaskALongLineAtTheLimit slides a line of a secret over the limit that is
// longer than what is captured past it.
func TestMaskALongLineAtTheLimit(t *testing.T) {
	t.Parallel()
	const limit = 1000
	var line strings.Builder
	for i := range 100 {
		fmt.Fprintf(&line, "%03d-", i)
	}
	masks := maskOf(map[string]string{"s": "a key:\n" + line.String() + "\n"})
	for start := limit - line.Len() - 1; start <= limit; start++ {
		text := strings.Repeat(".", start) + line.String() + " and more output"
		got := masks.mask(text[:min(len(text), masks.captureLimit(limit))], limit)
		want := text[:start] + "[secret:s]"
		if end := start + line.Len(); end < limit {
			want += text[end:limit]
		}
		require.Equal(t, want[:min(len(want), limit)], got, "a line at %d", start)
	}
}

// TestMaskBoundsItsWork gives the masker the text that costs it most: each start
// matches a long value nearly to its end. It stops, and shows no more of the text.
func TestMaskBoundsItsWork(t *testing.T) {
	t.Parallel()
	text := strings.Repeat("a", 64*1024)
	masks := maskOf(map[string]string{"s": strings.Repeat("a", 32*1024) + "b"})
	masks.stepsPerByte = 16 // enough to show it, in little time
	got := masks.mask(text, len(text))
	rest, found := strings.CutSuffix(got, "[rest not shown: too many near matches of a secret]")
	assert.True(t, found, "it says why, and names no secret")
	assert.Less(t, len(rest), 1024)
	assert.Empty(t, strings.Trim(rest, "a"))
}

func TestMaskErrorKeepsTheCause(t *testing.T) {
	t.Parallel()
	masks := maskOf(map[string]string{"a_name_longer_than_its_value": "abcdefgh"})

	cause := flywheel.Permanent(fmt.Errorf("call abcdefgh: %w", context.DeadlineExceeded))
	err := masks.maskError(cause)
	require.EqualError(t, err, "call [secret:a_name_longer_than_its_value]: context deadline exceeded", "the text is not cut")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	permanent, ok := errors.AsType[*flywheel.PermanentError](err)
	require.True(t, ok)
	assert.Equal(t, cause, permanent)

	plain := errors.New("connection refused")
	assert.Same(t, plain, masks.maskError(plain), "an error that holds no secret is returned as it is")
	assert.Same(t, cause, (*maskSet)(nil).maskError(cause))
	assert.NoError(t, masks.maskError(nil))
}

// unfilled returns value without the characters the fuzz test fills its text with,
// and without the space around it.
func unfilled(value string) string {
	return strings.TrimSpace(strings.NewReplacer("^", "", "~", "", "|", "", "\n", "", "\r", "").Replace(value))
}

// written returns value as another program could write it: as it is, percent-encoded
// or as JSON. style chooses, for each character, whether it is escaped and how.
func written(value string, how byte, style []byte) string {
	if how%3 == 0 || len(style) == 0 {
		return value
	}
	var out strings.Builder
	if how%3 == 1 {
		for i := range len(value) {
			switch c, choice := value[i], style[i%len(style)]%4; {
			case c == '%' || choice == 1 && (c < '0' || c > '9'):
				fmt.Fprintf(&out, "%%%02X", c)
			case choice == 2 && (c < '0' || c > '9'):
				fmt.Fprintf(&out, "%%%02x", c)
			case choice == 3 && c == ' ':
				out.WriteByte('+')
			default:
				out.WriteByte(c)
			}
		}
		return out.String()
	}
	for i := 0; i < len(value); {
		r, size := utf8.DecodeRuneInString(value[i:])
		choice := style[i%len(style)] % 4
		switch {
		case r == '\\':
			out.WriteString(`\\`)
		case r == utf8.RuneError || r > 0xffff || choice == 0:
			out.WriteString(value[i : i+size])
		case choice == 1 && r == '/':
			out.WriteString(`\/`)
		default:
			fmt.Fprintf(&out, map[bool]string{true: `\u%04X`, false: `\u%04x`}[choice == 3], r)
		}
		i += size
	}
	return out.String()
}

// FuzzSecretMask writes two values into a text that holds nothing else of them, in
// any mix of escapes. Each copy becomes one marker, and the rest stays as it is.
func FuzzSecretMask(f *testing.F) {
	f.Add("abcdefgh", "a second value", byte(0), byte(1), []byte{1, 2, 3})
	f.Add("abcdefgh", "efghijklmnop", byte(1), byte(2), []byte{0, 1})
	f.Add("aaaaaaaaa", "aaaaaaaaaaaaa", byte(2), byte(0), []byte{3})
	f.Add(`é"<&>/+ \é"`, "p%40ss%2Fword\\", byte(2), byte(1), []byte{2, 0, 1})
	f.Add("https://user:p%40ssword@x.test/a%20path?k=v", "\xff\xfe\xff\xfe\xff\xfe\xff\xfe", byte(2), byte(1), []byte{1, 0, 0, 2})
	f.Add("\\\\\\\\\\\\\\\\", "%25%25%25\U0001f511", byte(2), byte(2), []byte{1, 3})
	f.Add("00000000", "000000000%", byte(0), byte(0), []byte{0})
	f.Add(`\\00000%`, "00000000", byte(1), byte(0), []byte{0})

	f.Fuzz(func(t *testing.T, a, b string, howA, howB byte, style []byte) {
		a, b = unfilled(a), unfilled(b)
		for _, value := range []string{a, b} {
			decoded, err := url.PathUnescape(value)
			switch {
			case len(value) < minMaskedBytes || len(value) > 200:
				t.Skip("too short to mask, or long enough to hit the bound on work")
			case err == nil && unfilled(decoded) != strings.TrimSpace(decoded):
				t.Skip("the decoded value can match the text around a copy")
			case strings.Contains(value, "%25") && strings.Contains(value, `\`):
				t.Skip("a value that holds an escape of each kind itself")
			}
		}
		text := "^~|" + written(a, howA, style) + "|~^" + written(b, howB, style) + "~"

		got := maskOf(map[string]string{"a": a, "b": b}).mask(text, 2*len(text)+100)

		got = strings.NewReplacer("[secret:a]", "#", "[secret:b]", "#").Replace(got)
		require.Equal(t, "^~|#|~^#~", got, "%q", text)
	})
}

// BenchmarkSecretMask masks 64 KiB, the most a stream keeps by default.
func BenchmarkSecretMask(b *testing.B) {
	random := func(n int, seed uint64) string {
		data, source := make([]byte, n*3/4), rand.New(rand.NewPCG(seed, 0)) //nolint:gosec // the same bytes on each run
		for i := range data {
			data[i] = byte(source.Uint32())
		}
		return base64.StdEncoding.EncodeToString(data)
	}
	inLines := func(text string) string {
		var out strings.Builder
		for ; len(text) > 64; text = text[64:] {
			out.WriteString(text[:64] + "\n")
		}
		return out.String() + text
	}
	const size = 64 * 1024
	many := make(map[string]string)
	for i := range uint64(20) {
		many[fmt.Sprint(i)] = random(40, i)
	}
	log := strings.Repeat("2026-01-02T15:04:05Z info sent invoice id=48213 to billing@reports.example.com in 41ms\n", size/80)[:size]
	asJSON := strings.Repeat(`{"msg":"{\"id\":48213,\"path\":\"\/reports\/a%20b\"}","level":"info"}`+"\n", size/60)[:size]
	var fields strings.Builder
	for i := 0; fields.Len() < size-100; i++ {
		fmt.Fprintf(&fields, "\"field%d\": \"the value of field %d\",\n", i, i)
	}
	for name, bc := range map[string]struct {
		values map[string]string
		text   string
	}{
		"1 secret":                  {map[string]string{"s": random(40, 1)}, log},
		"20 secrets":                {many, log},
		"20 secrets, escaped JSON":  {many, asJSON},
		"PEM key":                   {map[string]string{"s": "-----BEGIN PRIVATE KEY-----\n" + inLines(random(1700, 2)) + "\n-----END PRIVATE KEY-----"}, log},
		"64 KiB secret":             {map[string]string{"s": random(size, 3)}, log},
		"64 KiB secret, in lines":   {map[string]string{"s": inLines(random(size-1024, 4))}, log},
		"64 KiB JSON secret":        {map[string]string{"s": fields.String()}, asJSON},
		"near matches of 1 secret":  {map[string]string{"s": strings.Repeat("a", 40) + "b"}, strings.Repeat("a", size)},
		"near matches of 64 KiB":    {map[string]string{"s": strings.Repeat("a", size/2) + "b"}, strings.Repeat("a", size)},
		"near matches of backslash": {map[string]string{"s": strings.Repeat(`\`, size/2) + "b"}, strings.Repeat(`\`, size)},
	} {
		b.Run(name, func(b *testing.B) {
			masks := maskOf(bc.values)
			b.SetBytes(size)
			for b.Loop() {
				masks.mask(bc.text, size)
			}
		})
	}
	b.Run("building the masks of 64 KiB in lines", func(b *testing.B) {
		value := map[string]string{"s": inLines(random(size-1024, 4))}
		for b.Loop() {
			maskOf(value)
		}
	})
}

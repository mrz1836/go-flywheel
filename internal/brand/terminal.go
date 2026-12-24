package brand

import (
	_ "embed" // the captured session
	"fmt"
	"regexp"
	"strings"
)

// sgr matches the escape sequences that style terminal text.
var sgr = regexp.MustCompile("\x1b\\[([0-9;]*)m")

// span is a run of terminal text in one style.
type span struct {
	text  string
	color string
	bold  bool
}

// spans splits a line of terminal output into styled runs, with each ANSI
// color mapped to the theme's color of the same meaning. It panics on a code it
// does not know, so a new color in the CLI cannot be drawn wrongly.
func (t Theme) spans(line string) []span {
	var (
		out  []span
		cur  = span{color: t.Ink}
		last int
	)
	flush := func(text string) {
		if text != "" {
			cur.text = text
			out = append(out, cur)
		}
	}
	for _, m := range sgr.FindAllStringSubmatchIndex(line, -1) {
		flush(line[last:m[0]])
		last = m[1]
		for code := range strings.SplitSeq(line[m[2]:m[3]], ";") {
			switch code {
			case "", "0":
				cur = span{color: t.Ink}
			case "1":
				cur.bold = true
			case "22":
				cur.bold, cur.color = false, t.Ink
			case "2", "90":
				cur.color = t.Muted
			case "31", "91":
				cur.color = t.Bad
			case "32", "92":
				cur.color = t.Good
			case "33", "93":
				cur.color = t.Wait
			case "34", "35", "36", "94", "95", "96":
				cur.color = t.Brand
			case "39":
				cur.color = t.Ink
			default:
				panic(fmt.Sprintf("brand: no color for terminal code %q", code))
			}
		}
	}
	flush(line[last:])
	return out
}

// terminal draws a terminal window showing session, output captured from the
// CLI with its escape sequences.
func terminal(t Theme, title, desc, session string) string {
	const (
		size, leading = 17.0, 26.0
		left, top     = 28.0, 76.0
	)
	lines := strings.Split(strings.TrimRight(session, "\n"), "\n")
	columns := 0
	for _, l := range lines {
		columns = max(columns, len([]rune(sgr.ReplaceAllString(l, ""))))
	}
	advance := mono.width(" ", size)
	c := newCanvas(2*left+advance*float64(columns), top+leading*float64(len(lines))+8, title, desc)
	c.rect(1, 1, c.width-2, c.height-2, 12, t.Card, t.Line)
	for i := range 3 {
		c.addf(`<circle cx="%d" cy="24" r="6" fill="%s"/>`, 28+20*i, t.Line)
	}
	for i, l := range lines {
		x := left
		for _, s := range t.spans(l) {
			f := mono
			if s.bold {
				f = monoBold
			}
			if strings.TrimSpace(s.text) != "" {
				c.text(x, top+leading*float64(i), size, f, s.color, start, s.text)
			}
			x += advance * float64(len([]rune(s.text)))
		}
	}
	return c.String()
}

// session is what the CLI printed for two commands in a terminal, over a
// database in which one job had failed and been retried. To refresh it, run the
// commands in a terminal that records its output, such as script(1).
//
//go:embed session.txt
var session string

// cliSession is the README's picture of the CLI.
func cliSession(t Theme) string {
	return terminal(t, "The flywheel command line",
		"flywheel jobs ls lists five jobs and their states: available, retryable, succeeded twice, and discarded. "+
			"flywheel jobs inspect shows the send_receipt job for order 1042: its first attempt failed with a mail "+
			"server error, and its second succeeded.", session)
}

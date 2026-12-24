package brand

import (
	_ "embed" // the glyph outlines
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
)

// glyphData holds the outlines of the characters the images use, on a
// 1000-unit em. They come from Inter and JetBrains Mono, under OFL.txt. Text is
// drawn as outlines because an SVG in a README cannot load a font, and a
// system font would lay each image out differently on every machine.
//
//go:embed glyphs.json
var glyphData []byte

// glyph is one character's advance width and outline.
type glyph struct {
	Width float64 `json:"w"`
	Path  string  `json:"d"`
}

// A face is a typeface in glyphs.json.
type face string

const (
	regular  face = "regular"
	bold     face = "bold"
	mono     face = "mono"
	monoBold face = "monobold"
)

// glyphs decodes glyphData once.
var glyphs = sync.OnceValue(func() map[face]map[string]glyph { //nolint:gochecknoglobals // a decoded constant
	var out map[face]map[string]glyph
	if err := json.Unmarshal(glyphData, &out); err != nil {
		panic(fmt.Sprintf("brand: glyphs.json: %v", err))
	}
	return out
})

// lookup returns the outline of r, and panics when glyphs.json has none: a
// missing character must stop the drawing rather than leave a gap in it.
func (f face) lookup(r rune) glyph {
	g, ok := glyphs()[f][string(r)]
	if !ok {
		panic(fmt.Sprintf("brand: face %s has no %q", f, r))
	}
	return g
}

// width is the length of s at the given size.
func (f face) width(s string, size float64) float64 {
	var w float64
	for _, r := range s {
		w += f.lookup(r).Width
	}
	return w * size / 1000
}

// align is which point of a text its x coordinate places.
type align float64

const (
	start  align = 0
	middle align = 0.5
	end    align = 1
)

// canvas collects an image's shapes, and the glyphs and styles they use.
type canvas struct {
	width, height float64
	title, desc   string
	css           string
	defs          map[string]string
	body          strings.Builder
}

func newCanvas(width, height float64, title, desc string) *canvas {
	return &canvas{width: width, height: height, title: title, desc: desc, defs: map[string]string{}}
}

// num formats a coordinate with at most two decimals.
func num(v float64) string {
	s := strconv.FormatFloat(v, 'f', 2, 64)
	s = strings.TrimSuffix(strings.TrimRight(s, "0"), ".")
	if s == "-0" {
		return "0"
	}
	return s
}

// addf appends markup. Coordinates are formatted by the caller or are whole.
func (c *canvas) addf(format string, args ...any) {
	fmt.Fprintf(&c.body, format+"\n", args...)
}

// text draws s with its baseline at y.
func (c *canvas) text(x, y, size float64, f face, color string, a align, s string) {
	x -= f.width(s, size) * float64(a)
	c.addf(`<g fill="%s" transform="translate(%s %s) scale(%s)">%s</g>`,
		color, num(x), num(y), strconv.FormatFloat(size/1000, 'f', -1, 64), c.run(f, s, 0))
}

// run places the glyphs of s along a baseline, in em units.
func (c *canvas) run(f face, s string, tracking float64) string {
	var (
		b strings.Builder
		x float64
	)
	for _, r := range s {
		g := f.lookup(r)
		if g.Path != "" {
			id := fmt.Sprintf("%s-%x", f, r)
			c.defs[id] = g.Path
			fmt.Fprintf(&b, `<use href="#%s" x="%s"/>`, id, num(x))
		}
		x += g.Width + tracking
	}
	return b.String()
}

// rect draws a rounded rectangle; an empty stroke draws none.
func (c *canvas) rect(x, y, w, h, radius float64, fill, stroke string) {
	border := ""
	if stroke != "" {
		border = fmt.Sprintf(` stroke="%s" stroke-width="1.5"`, stroke)
	}
	c.addf(`<rect x="%s" y="%s" width="%s" height="%s" rx="%s" fill="%s"%s/>`,
		num(x), num(y), num(w), num(h), num(radius), fill, border)
}

// check draws a tick in a filled disc.
func (c *canvas) check(x, y, r float64, fill, tick string) {
	c.addf(`<circle cx="%s" cy="%s" r="%s" fill="%s"/>`, num(x), num(y), num(r), fill)
	c.addf(`<path d="M%s %sl%s %sl%s %s" fill="none" stroke="%s" stroke-width="%s" stroke-linecap="round" stroke-linejoin="round"/>`,
		num(x-r*0.42), num(y+r*0.04), num(r*0.3), num(r*0.32), num(r*0.54), num(-r*0.66), tick, num(r*0.24))
}

// animate adds styles that apply only where the reader has not asked for less
// motion. The shapes must already be a complete picture without them.
func (c *canvas) animate(css string) {
	c.css += css
}

// String is the finished document.
func (c *canvas) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 %[1]s %[2]s" width="%[1]s" height="%[2]s" role="img" aria-labelledby="title desc">`,
		num(c.width), num(c.height))
	fmt.Fprintf(&b, "\n<title id=\"title\">%s</title>\n<desc id=\"desc\">%s</desc>\n", c.title, c.desc)
	if c.css != "" {
		fmt.Fprintf(&b, "<style>\n@media (prefers-reduced-motion: no-preference) {\n%s}\n</style>\n", c.css)
	}
	if len(c.defs) > 0 {
		b.WriteString("<defs>\n")
		for _, id := range slices.Sorted(maps.Keys(c.defs)) {
			fmt.Fprintf(&b, "<path id=\"%s\" d=\"%s\"/>\n", id, c.defs[id])
		}
		b.WriteString("</defs>\n")
	}
	b.WriteString(c.body.String())
	b.WriteString("</svg>\n")
	return b.String()
}

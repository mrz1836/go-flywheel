package brand

import (
	"fmt"
	"strings"
)

// opening is one of the three gaps between the wheel's spokes, on the mark's
// 64-unit grid. The other two are the same shape a third of a turn on.
const opening = "M35.88 18.28C36.69 17.92 37.39 17.63 37.41 16.59C37.44 15 35.73 14.86 34.55 14.69" +
	"C32.55 14.39 30.55 14.44 28.57 14.84C27.16 15.12 25.8 15.57 24.5 16.19C22.3 17.23 20.33 18.74 18.74 20.58" +
	"C18.25 21.15 17.06 22.56 16.98 23.33C16.9 24.22 17.58 24.83 18.16 25.42C19.89 27.18 22.2 28.47 24.72 28.53" +
	"C25.11 28.54 25.78 28.51 26.14 28.38C26.43 28.28 26.68 28.1 26.87 27.86C27.06 27.62 27.13 27.37 27.25 27.09" +
	"C27.39 26.75 27.54 26.43 27.71 26.1C28.29 24.95 29 23.87 29.83 22.89C31.52 20.88 33.51 19.43 35.88 18.28Z"

// wheelMask is the id of the mask that cuts the openings out of a wheel, so
// what is behind it shows through them.
const wheelMask = "wheel"

// wheel draws the flywheel centered on x, y. class names its animation.
func (c *canvas) wheel(x, y, radius float64, fill, class string) {
	if !strings.Contains(c.body.String(), `<mask id="`+wheelMask+`"`) {
		c.addf(`<mask id="%[1]s"><circle cx="32" cy="32" r="25" fill="#FFFFFF"/><g fill="#000000"><path id="gap" d="%[2]s"/>`+
			`<use href="#gap" transform="rotate(120 32 32)"/><use href="#gap" transform="rotate(240 32 32)"/></g></mask>`,
			wheelMask, opening)
	}
	s := radius / 25
	attr := ""
	if class != "" {
		attr = fmt.Sprintf(` class="%s"`, class)
	}
	c.addf(`<g transform="translate(%s %s) scale(%s)"><g%s><circle cx="32" cy="32" r="25" fill="%s" mask="url(#%s)"/></g></g>`,
		num(x-32*s), num(y-32*s), num(s), attr, fill, wheelMask)
}

// tile draws the mark: a white wheel on a cobalt tile.
func (c *canvas) tile(x, y, size float64) {
	c.rect(x, y, size, size, size*14/64, Cobalt, "")
	c.wheel(x+size/2, y+size/2, size*25/64, White, "")
}

// mark is the logo without the name.
func mark() string {
	c := newCanvas(64, 64, Name, "A white flywheel with three swept spokes on a cobalt tile.")
	c.tile(0, 0, 64)
	return c.String()
}

// wordmark draws the project's name, set tight, and returns its width.
func (c *canvas) wordmark(x, y, size float64, color string) float64 {
	const tracking = -22
	c.addf(`<g fill="%s" transform="translate(%s %s) scale(%s)">%s</g>`,
		color, num(x), num(y), fmt.Sprint(size/1000), c.run(bold, Name, tracking))
	return bold.width(Name, size) + tracking*size/1000*float64(len(Name)-1)
}

// logo is the mark beside the name.
func logo(t Theme) string {
	c := newCanvas(0, 80, Name, "The go-flywheel logo: a white flywheel on a cobalt tile, beside the project's name.")
	c.tile(0, 0, 80)
	c.width = 100 + c.wordmark(98, 59, 62, t.Ink) + 2
	return c.String()
}

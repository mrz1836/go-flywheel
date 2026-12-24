// Package brand draws the project's logo and the images in its documentation.
//
// Each image is Go code here, and the files under .github/IMAGES are its
// output: change the code, then run
//
//	FLYWHEEL_UPDATE_GOLDEN=1 go test ./internal/brand/
//
// share-image.png is the exception: it is artwork in the style the author's
// projects share, so the tests check only that GitHub accepts it.
//
// The tests fail when a committed image differs from what the code draws. No
// other package imports this one, so none of it reaches a program that uses
// the library.
package brand

// Name is the project's name as the logo spells it.
const Name = "go-flywheel"

// Tagline is the one-line description used wherever the project introduces
// itself.
const Tagline = "Durable background jobs for Go, in the database you already run."

// Cobalt is the brand color: the logo's tile in either theme.
const Cobalt = "#1D5BFF"

// White is the wheel on the logo's tile.
const White = "#FFFFFF"

// Theme is the colors an image uses on one of GitHub's two page backgrounds.
type Theme struct {
	Name  string // the suffix of the image's file name
	Page  string // the page behind the image, which is transparent
	Card  string // a panel's fill
	Line  string // a panel's border: decoration, never the only sign of anything
	Ink   string // text
	Muted string // secondary text
	Brand string // cobalt, lightened on dark so lines and text stay legible
	Good  string // a job that succeeded
	Bad   string // a crash or a failure
	Wait  string // a job that is waiting
}

// Light is the theme for GitHub's light background.
func Light() Theme {
	return Theme{
		Name: "light", Page: "#FFFFFF", Card: "#F6F8FA", Line: "#D1D9E0", Ink: "#1F2328", Muted: "#59636E",
		Brand: Cobalt, Good: "#1A7F37", Bad: "#CF222E", Wait: "#9A6700",
	}
}

// Dark is the theme for GitHub's dark background.
func Dark() Theme {
	return Theme{
		Name: "dark", Page: "#0D1117", Card: "#151B23", Line: "#3D444D", Ink: "#F0F6FC", Muted: "#9198A1",
		Brand: "#6E9BFF", Good: "#3FB950", Bad: "#F85149", Wait: "#D29922",
	}
}

// Image is one generated file.
type Image struct {
	File  string // its name under .github/IMAGES
	SVG   string
	Theme *Theme // the theme it is drawn for, nil when it suits both
	PNG   int    // when positive, also written as a PNG this many pixels wide
}

// Images draws every image, in the order they are written.
func Images() []Image {
	images := []Image{
		{File: "mark.svg", SVG: mark(), PNG: 512},
	}
	for _, t := range []Theme{Light(), Dark()} {
		images = append(images,
			Image{File: "logo-" + t.Name + ".svg", SVG: logo(t), Theme: &t},
			Image{File: "how-it-works-" + t.Name + ".svg", SVG: howItWorks(t), Theme: &t},
			Image{File: "crash-recovery-" + t.Name + ".svg", SVG: crashRecovery(t), Theme: &t},
			Image{File: "cli-" + t.Name + ".svg", SVG: cliSession(t), Theme: &t},
		)
	}
	for _, i := range icons() {
		images = append(images, Image{File: "icon-" + i.name + ".svg", SVG: i.svg()})
	}
	return images
}

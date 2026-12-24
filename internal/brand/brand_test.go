package brand

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/xml"
	"errors"
	"fmt"
	"hash/crc32"
	"image/png"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// imagesDir holds the committed images.
const imagesDir = "../../.github/IMAGES"

// regenerate rewrites every image, and needs rsvg-convert (librsvg) for the PNGs.
const regenerate = "FLYWHEEL_UPDATE_GOLDEN=1 go test ./internal/brand/"

// updating reports whether the tests write the images instead of checking them.
func updating() bool { return os.Getenv("FLYWHEEL_UPDATE_GOLDEN") != "" }

// TestImagesAreCurrent holds every committed SVG to what the code draws.
func TestImagesAreCurrent(t *testing.T) {
	want := map[string]bool{shareImage: true}
	for _, img := range Images() {
		path := filepath.Join(imagesDir, img.File)
		want[img.File] = true
		if img.PNG > 0 {
			want[pngName(img.File)] = true
		}
		if updating() {
			require.NoError(t, os.WriteFile(path, []byte(img.SVG), 0o600))
			continue
		}
		got, err := os.ReadFile(path) //nolint:gosec // a fixed directory
		require.NoError(t, err, "run: %s", regenerate)
		assert.Equal(t, img.SVG, string(got), "%s is out of date; run: %s", img.File, regenerate)
	}

	entries, err := os.ReadDir(imagesDir)
	require.NoError(t, err)
	for _, e := range entries {
		assert.True(t, want[e.Name()], "%s is not drawn by this package", e.Name())
	}
}

// TestPNGsAreCurrent holds each PNG to the SVG it was made from. Renderers
// differ by a pixel, so the PNG carries its source's hash instead of being
// drawn again here.
func TestPNGsAreCurrent(t *testing.T) {
	for _, img := range Images() {
		if img.PNG == 0 {
			continue
		}
		path := filepath.Join(imagesDir, pngName(img.File))
		sum := fmt.Sprintf("%x", sha256.Sum256([]byte(img.SVG)))
		if updating() {
			cmd := exec.CommandContext(t.Context(), "rsvg-convert", "-w", strconv.Itoa(img.PNG)) //nolint:gosec // fixed arguments
			cmd.Stdin = strings.NewReader(img.SVG)
			out, err := cmd.Output()
			require.NoError(t, err, "rsvg-convert, from librsvg, draws the PNGs")
			require.NoError(t, os.WriteFile(path, stampPNG(out, sum), 0o600))
		}
		data, err := os.ReadFile(path) //nolint:gosec // a fixed directory
		require.NoError(t, err, "run: %s", regenerate)
		assert.Contains(t, string(data), stampKey+"\x00"+sum, "%s is out of date; run: %s", path, regenerate)

		cfg, err := png.DecodeConfig(bytes.NewReader(data))
		require.NoError(t, err)
		assert.Equal(t, img.PNG, cfg.Width)
	}
}

// shareImage is the repository's social preview, uploaded in its settings.
const shareImage = "share-image.png"

// TestShareImageFitsGitHub checks the size GitHub asks of a social preview.
func TestShareImageFitsGitHub(t *testing.T) {
	data, err := os.ReadFile(filepath.Join(imagesDir, shareImage))
	require.NoError(t, err)
	assert.Less(t, len(data), 1_000_000, "GitHub refuses 1 MB or more")
	cfg, err := png.DecodeConfig(bytes.NewReader(data))
	require.NoError(t, err)
	assert.Equal(t, []int{1280, 640}, []int{cfg.Width, cfg.Height})
}

// stampKey names the PNG text chunk that holds the source's hash.
const stampKey = "Source-SHA256"

// stampPNG adds a text chunk holding sum after the header chunk.
func stampPNG(data []byte, sum string) []byte {
	const header = 8 + 4 + 4 + 13 + 4 // the signature, then the IHDR chunk
	body := []byte("tEXt" + stampKey + "\x00" + sum)
	chunk := binary.BigEndian.AppendUint32(nil, uint32(len(body)-4)) //nolint:gosec // under 100 bytes
	chunk = append(chunk, body...)
	chunk = binary.BigEndian.AppendUint32(chunk, crc32.ChecksumIEEE(body))
	return bytes.Join([][]byte{data[:header], chunk, data[header:]}, nil)
}

func pngName(svg string) string { return strings.TrimSuffix(svg, ".svg") + ".png" }

// TestImagesStandAlone checks what a README needs of an SVG: it parses, loads
// nothing, runs nothing, says what it shows, and moves only for readers who
// have not asked for less motion.
func TestImagesStandAlone(t *testing.T) {
	for _, img := range Images() {
		t.Run(img.File, func(t *testing.T) {
			text := map[string]string{}
			open := ""
			d := xml.NewDecoder(strings.NewReader(img.SVG))
			for {
				tok, err := d.Token()
				if errors.Is(err, io.EOF) {
					break
				}
				require.NoError(t, err)
				switch tok := tok.(type) {
				case xml.StartElement:
					open = tok.Name.Local
					assert.NotContains(t, []string{"script", "image", "foreignObject", "text"}, open)
					for _, a := range tok.Attr {
						if a.Name.Local == "href" {
							assert.Truef(t, strings.HasPrefix(a.Value, "#"), "loads %s", a.Value)
						}
						assert.False(t, strings.HasPrefix(a.Name.Local, "on"), "event handler %s", a.Name.Local)
					}
				case xml.CharData:
					text[open] += strings.TrimSpace(string(tok))
				case xml.EndElement:
					open = ""
				}
			}
			assert.NotEmpty(t, text["title"])
			assert.NotEmpty(t, text["desc"])
			assert.NotRegexp(t, `@import|url\([^#]`, img.SVG)

			before, _, _ := strings.Cut(img.SVG, "@media (prefers-reduced-motion: no-preference)")
			_, after, _ := strings.Cut(img.SVG, "</style>")
			assert.NotRegexp(t, `animation|@keyframes|<animate`, before+after, "motion outside the reduced-motion query")
		})
	}
}

// colorPattern matches a color in an attribute.
var colorPattern = regexp.MustCompile(`(?:fill|stroke)="(#[0-9A-Fa-f]{6})"`)

// TestImagesUseTheirPalette keeps every color to one the contrast test covers.
func TestImagesUseTheirPalette(t *testing.T) {
	for _, img := range Images() {
		allowed := []string{Cobalt, White, "#000000"} // black is the wheel's mask
		if th := img.Theme; th != nil {
			allowed = append(allowed, th.Page, th.Card, th.Line, th.Ink, th.Muted, th.Brand, th.Good, th.Bad, th.Wait)
		}
		for _, m := range colorPattern.FindAllStringSubmatch(img.SVG, -1) {
			assert.Contains(t, allowed, m[1], img.File)
		}
	}
}

// TestContrast holds the palette to WCAG 2.2 AA: 4.5:1 for text, and 3:1 for
// shapes. Line is exempt: it only decorates.
func TestContrast(t *testing.T) {
	assert.GreaterOrEqual(t, contrast(White, Cobalt), 4.5, "the wheel on its tile")
	for _, th := range []Theme{Light(), Dark()} {
		assert.GreaterOrEqual(t, contrast(Cobalt, th.Page), 3.0, "%s: cobalt on the page", th.Name)
		for _, behind := range []string{th.Page, th.Card} {
			for _, c := range []string{th.Ink, th.Muted, th.Brand, th.Good, th.Bad, th.Wait} {
				assert.GreaterOrEqual(t, contrast(c, behind), 4.5, "%s: %s on %s", th.Name, c, behind)
			}
		}
	}
}

// contrast is the WCAG contrast ratio of two colors.
func contrast(a, b string) float64 {
	la, lb := luminance(a), luminance(b)
	return (max(la, lb) + 0.05) / (min(la, lb) + 0.05)
}

func luminance(hex string) float64 {
	v, err := strconv.ParseUint(strings.TrimPrefix(hex, "#"), 16, 32)
	if err != nil {
		panic(err)
	}
	channel := func(shift uint) float64 {
		c := float64(v>>shift&0xff) / 255
		if c <= 0.04045 {
			return c / 12.92
		}
		return math.Pow((c+0.055)/1.055, 2.4)
	}
	return 0.2126*channel(16) + 0.7152*channel(8) + 0.0722*channel(0)
}

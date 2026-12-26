// Command montage writes side-by-side montages (main | PR | Loki) and the pixel-diff score main vs PR.
//
//	go run ./visual/montage OUT        (from the bench module)
//
// It reads OUT/shots/<page>/<range>/{main,pr,loki}.png and writes OUT/montage/<page>-<range>.png (downscaled palette
// PNG, at most 300 KB) and OUT/pixeldiff.json: the fraction of pixels whose colour differs between main and PR by more
// than a small threshold (0.0 = identical). The scores and the file are the ones the earlier Python tool wrote, byte for
// byte; the montage images keep its layout, size and cap and are held to it by a measured pixel error
// (montage_test.go), not by their bytes (another PNG encoder, another quantizer and font).
package main

import (
	"fmt"
	"image"
	"image/color"
	"image/draw"
	"image/png"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"golang.org/x/image/font"
	"golang.org/x/image/font/basicfont"
	"golang.org/x/image/math/fixed"
)

const (
	panelWidth = 640     // width of each panel in the montage
	maxBytes   = 300_000 // a montage hosted on the pr-visuals branch stays at or below this
	barHeight  = 22
	threshold  = 24 // a per-pixel difference (grey level) above this counts
)

var panels = [...]struct{ name, title string }{{"main", "main (before)"}, {"pr", "PR (after)"}, {"loki", "Loki (reference)"}}

// loadImage reads a PNG as opaque 8-bit RGB (alpha dropped, not composited).
func loadImage(path string) (*image.RGBA, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	src, err := png.Decode(f)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	b := src.Bounds()
	out := image.NewRGBA(image.Rect(0, 0, b.Dx(), b.Dy()))
	switch s := src.(type) {
	case *image.RGBA: // the opaque 8-bit PNGs the browser writes
		for y := 0; y < b.Dy(); y++ {
			copy(out.Pix[y*out.Stride:y*out.Stride+4*b.Dx()], s.Pix[y*s.Stride:])
		}
		return out, nil
	case *image.NRGBA: // alpha is dropped, not composited
		for y := 0; y < b.Dy(); y++ {
			copy(out.Pix[y*out.Stride:y*out.Stride+4*b.Dx()], s.Pix[y*s.Stride:])
			for x := 3; x < 4*b.Dx(); x += 4 {
				out.Pix[y*out.Stride+x] = 255
			}
		}
		return out, nil
	}
	for y := 0; y < b.Dy(); y++ {
		for x := 0; x < b.Dx(); x++ {
			c := color.NRGBAModel.Convert(src.At(b.Min.X+x, b.Min.Y+y)).(color.NRGBA)
			o := out.PixOffset(x, y)
			out.Pix[o], out.Pix[o+1], out.Pix[o+2], out.Pix[o+3] = c.R, c.G, c.B, 255
		}
	}
	return out, nil
}

func newFilled(w, h int, c color.RGBA) *image.RGBA {
	im := image.NewRGBA(image.Rect(0, 0, w, h))
	draw.Draw(im, im.Bounds(), image.NewUniform(c), image.Point{}, draw.Src)
	return im
}

// drawText writes text with its top-left corner at (x, y).
func drawText(im *image.RGBA, x, y int, text string, c color.RGBA) {
	d := font.Drawer{Dst: im, Src: image.NewUniform(c), Face: basicfont.Face7x13,
		Dot: fixed.P(x, y+basicfont.Face7x13.Ascent)}
	d.DrawString(text)
}

// label puts a dark title bar above the image.
func label(img *image.RGBA, text string) *image.RGBA {
	w, h := img.Bounds().Dx(), img.Bounds().Dy()
	out := image.NewRGBA(image.Rect(0, 0, w, h+barHeight))
	draw.Draw(out, image.Rect(0, 0, w, barHeight), image.NewUniform(color.RGBA{30, 30, 30, 255}), image.Point{}, draw.Src)
	drawText(out, 6, 5, text, color.RGBA{255, 255, 255, 255})
	draw.Draw(out, image.Rect(0, barHeight, w, h+barHeight), img, image.Point{}, draw.Src)
	return out
}

// score is the fraction of pixels whose grey-level difference exceeds the threshold; 1.0 for two sizes.
func score(a, b *image.RGBA) float64 {
	if a.Bounds() != b.Bounds() {
		return 1.0
	}
	w, h := a.Bounds().Dx(), a.Bounds().Dy()
	n := 0
	for i := 0; i+3 < len(a.Pix) && i+3 < len(b.Pix); i += 4 {
		dr, dg, db := absDiff(a.Pix[i], b.Pix[i]), absDiff(a.Pix[i+1], b.Pix[i+1]), absDiff(a.Pix[i+2], b.Pix[i+2])
		if (dr*19595+dg*38470+db*7471+0x8000)>>16 > threshold {
			n++
		}
	}
	return round5(float64(n) / float64(w*h))
}

func absDiff(a, b uint8) uint32 {
	if a > b {
		return uint32(a - b)
	}
	return uint32(b - a)
}

// round5 rounds to five decimals as Python's round(x, 5) does (correct rounding of the binary value).
func round5(v float64) float64 {
	r, _ := strconv.ParseFloat(strconv.FormatFloat(v, 'f', 5, 64), 64)
	return r
}

// pyFloat formats a float as Python's repr does.
func pyFloat(v float64) string {
	e := strconv.FormatFloat(v, 'e', -1, 64)
	i := strings.IndexByte(e, 'e')
	exp, _ := strconv.Atoi(e[i+1:])
	if v == 0 || (exp >= -4 && exp < 16) {
		s := strconv.FormatFloat(v, 'f', -1, 64)
		if !strings.ContainsAny(s, ".") {
			s += ".0"
		}
		return s
	}
	sign := "+"
	if exp < 0 {
		sign, exp = "-", -exp
	}
	return fmt.Sprintf("%se%s%02d", e[:i], sign, exp)
}

// scoresJSON is json.dump(scores, indent=1) of Python: keys in the order given, no trailing newline.
func scoresJSON(keys []string, scores map[string]float64) string {
	if len(keys) == 0 {
		return "{}"
	}
	var sb strings.Builder
	sb.WriteString("{\n")
	for i, k := range keys {
		kb, _ := jsonString(k)
		fmt.Fprintf(&sb, " %s: %s", kb, pyFloat(scores[k]))
		if i < len(keys)-1 {
			sb.WriteString(",")
		}
		sb.WriteString("\n")
	}
	sb.WriteString("}")
	return sb.String()
}

// jsonString quotes as Python's json does with ensure_ascii.
func jsonString(s string) (string, error) {
	var sb strings.Builder
	sb.WriteByte('"')
	for _, r := range s {
		switch {
		case r == '"':
			sb.WriteString(`\"`)
		case r == '\\':
			sb.WriteString(`\\`)
		case r == '\n':
			sb.WriteString(`\n`)
		case r == '\r':
			sb.WriteString(`\r`)
		case r == '\t':
			sb.WriteString(`\t`)
		case r == '\b':
			sb.WriteString(`\b`)
		case r == '\f':
			sb.WriteString(`\f`)
		case r < 0x20 || (r >= 0x7f && r < 0x10000):
			if r == 0x7f {
				sb.WriteRune(r)
			} else {
				fmt.Fprintf(&sb, `\u%04x`, r)
			}
		case r >= 0x10000:
			r -= 0x10000
			fmt.Fprintf(&sb, `\u%04x\u%04x`, 0xd800+(r>>10), 0xdc00+(r&0x3ff))
		default:
			sb.WriteRune(r)
		}
	}
	sb.WriteByte('"')
	return sb.String(), nil
}

// savePNG writes a palette PNG of the image with at most `colors` colours.
func savePNG(q *palettes, img *image.RGBA, path string, colors int) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	enc := png.Encoder{CompressionLevel: png.BestCompression}
	err = enc.Encode(f, q.image(img, colors))
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}

// saveSmall writes a palette PNG: fewer colours, then a smaller image, until the file fits limit.
func saveSmall(img *image.RGBA, path string, limit int64) error {
	for _, scale := range []float64{1.0, 0.85, 0.7, 0.55} {
		im := img
		if scale != 1.0 {
			var err error
			if im, err = resizeLanczos(img, int(float64(img.Bounds().Dx())*scale), int(float64(img.Bounds().Dy())*scale)); err != nil {
				return err
			}
		}
		q := newPalettes(im)
		for _, colors := range []int{128, 64, 32} {
			if err := savePNG(q, im, path, colors); err != nil {
				return err
			}
			if st, err := os.Stat(path); err == nil && st.Size() <= limit {
				return nil
			}
		}
	}
	return nil
}

// run builds every montage under out and returns the score lines it printed.
func run(out string) ([]string, error) {
	if err := os.MkdirAll(filepath.Join(out, "montage"), 0o755); err != nil {
		return nil, err
	}
	dirs, _ := filepath.Glob(filepath.Join(out, "shots", "*", "*"))
	sort.Strings(dirs)
	scores := map[string]float64{}
	var keys []string
	for _, d := range dirs {
		parts := strings.Split(d, string(os.PathSeparator))
		page, rng := parts[len(parts)-2], parts[len(parts)-1]
		imgs := map[string]*image.RGBA{}
		for _, p := range panels {
			path := filepath.Join(d, p.name+".png")
			if _, err := os.Stat(path); err != nil {
				continue
			}
			im, err := loadImage(path)
			if err != nil {
				return nil, err
			}
			imgs[p.name] = im
		}
		if imgs["main"] == nil || imgs["pr"] == nil {
			continue
		}
		if imgs["loki"] == nil { // not captured for this range (more history than Loki holds)
			b := imgs["main"].Bounds()
			imgs["loki"] = newFilled(b.Dx(), b.Dy(), color.RGBA{245, 245, 245, 255})
			drawText(imgs["loki"], 20, 20, "Loki: not captured for this range (it holds 1.5h of data)", color.RGBA{60, 60, 60, 255})
		}
		key := page + "-" + rng
		if _, seen := scores[key]; !seen {
			keys = append(keys, key)
		}
		scores[key] = score(imgs["main"], imgs["pr"])
		mb := imgs["main"].Bounds()
		h := int(float64(mb.Dy()*panelWidth) / float64(mb.Dx()))
		var tiles [3]*image.RGBA
		for i, p := range panels {
			r, err := resizeLanczos(imgs[p.name], panelWidth, h)
			if err != nil {
				return nil, err
			}
			tiles[i] = label(r, p.title)
		}
		m := newFilled(panelWidth*3+8, tiles[0].Bounds().Dy(), color.RGBA{255, 255, 255, 255})
		for i, t := range tiles {
			draw.Draw(m, image.Rect(i*(panelWidth+4), 0, i*(panelWidth+4)+panelWidth, t.Bounds().Dy()), t, image.Point{}, draw.Src)
		}
		if err := saveSmall(m, filepath.Join(out, "montage", key+".png"), maxBytes); err != nil {
			return nil, err
		}
	}
	if err := os.WriteFile(filepath.Join(out, "pixeldiff.json"), []byte(scoresJSON(keys, scores)), 0o644); err != nil {
		return nil, err
	}
	lines := make([]string, len(keys))
	for i, k := range keys {
		lines[i] = fmt.Sprintf("%s: %s", k, pyFloat(scores[k]))
	}
	return lines, nil
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: montage OUT")
		os.Exit(2)
	}
	lines, err := run(os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, "montage:", err)
		os.Exit(1)
	}
	for _, l := range lines {
		fmt.Println(l)
	}
}

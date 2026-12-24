package main

import (
	"image"
	"image/color"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"image/png"
)

// The inputs in testdata/in are real Grafana screenshots (cropped) and hostile cases; testdata/expected holds what the
// earlier Python tool (Pillow) wrote for them: pixeldiff.json, its output lines and its montage images. testdata/resize
// holds Pillow's LANCZOS resampling of testdata/resize/src.png.

func copyTree(t *testing.T, from, to string) {
	t.Helper()
	err := filepath.Walk(from, func(p string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(from, p)
		if info.IsDir() {
			return os.MkdirAll(filepath.Join(to, rel), 0o755)
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(to, rel), b, 0o644)
	})
	if err != nil {
		t.Fatal(err)
	}
}

var (
	casesOnce  sync.Once
	casesOut   string
	casesLines []string
)

// runCases runs the tool once over testdata/in; the tests only read its output.
func runCases(t *testing.T) (string, []string) {
	t.Helper()
	casesOnce.Do(func() {
		casesOut, _ = os.MkdirTemp("", "montage-cases")
		copyTree(t, "testdata/in", casesOut)
		var err error
		if casesLines, err = run(casesOut); err != nil {
			t.Fatal(err)
		}
	})
	if casesOut == "" || casesLines == nil {
		t.Fatal("the shared run failed")
	}
	return casesOut, casesLines
}

func TestMain(m *testing.M) {
	code := m.Run()
	if casesOut != "" {
		os.RemoveAll(casesOut)
	}
	os.Exit(code)
}

func TestResizeMatchesPillowByte(t *testing.T) {
	src, err := loadImage("testdata/resize/src.png")
	if err != nil {
		t.Fatal(err)
	}
	for name, wh := range map[string][2]int{"up": {640, 480}, "down": {200, 150}, "narrow": {123, 457}, "wide": {900, 31},
		"same": {400, 300}, "h-only": {400, 77}, "w-only": {97, 300}} {
		want, err := loadImage("testdata/resize/" + name + ".png")
		if err != nil {
			t.Fatal(err)
		}
		got, err := resizeLanczos(src, wh[0], wh[1])
		if err != nil {
			t.Fatal(err)
		}
		if got.Bounds() != want.Bounds() || string(got.Pix) != string(want.Pix) {
			t.Errorf("%s: resampling differs from Pillow's", name)
		}
	}
	if _, err := resizeLanczos(src, 0, 5); err == nil {
		t.Error("a zero width must fail, as Pillow does")
	}
}

func TestPixelDiffFileAndOutputMatchPythonByteForByte(t *testing.T) {
	out, lines := runCases(t)
	want, _ := os.ReadFile("testdata/expected/pixeldiff.json")
	got, _ := os.ReadFile(filepath.Join(out, "pixeldiff.json"))
	if string(got) != string(want) {
		t.Fatalf("pixeldiff.json differs\n got: %s\nwant: %s", got, want)
	}
	wantOut, _ := os.ReadFile("testdata/expected/stdout.txt")
	if strings.Join(lines, "\n")+"\n" != string(wantOut) {
		t.Fatalf("output lines differ\n got: %q\nwant: %q", lines, wantOut)
	}
}

// The montage PNGs are not Pillow's bytes (another encoder, quantizer and font). Their layout is: same names, sizes,
// three panels, the 300 KB cap; the colour error against Pillow's image is bounded (measured: mean 0.1-0.9 of 255).
func TestMontageImagesStayWithinMeasuredErrorOfPillow(t *testing.T) {
	out, _ := runCases(t)
	names, _ := filepath.Glob("testdata/expected/montage/*.png")
	got, _ := filepath.Glob(filepath.Join(out, "montage", "*.png"))
	if len(names) == 0 || len(names) != len(got) {
		t.Fatalf("montages: want %d files, got %d", len(names), len(got))
	}
	for _, ref := range names {
		a, err := loadImage(ref)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(out, "montage", filepath.Base(ref))
		b, err := loadImage(path)
		if err != nil {
			t.Fatalf("%s: %v", filepath.Base(ref), err)
		}
		if a.Bounds() != b.Bounds() {
			t.Errorf("%s: size %v, Pillow's %v", filepath.Base(ref), b.Bounds(), a.Bounds())
			continue
		}
		if st, _ := os.Stat(path); st.Size() > maxBytes {
			t.Errorf("%s: %d bytes, over the %d cap", filepath.Base(ref), st.Size(), maxBytes)
		}
		sum, n := 0, 0
		for i := 0; i < len(a.Pix); i += 4 {
			for c := 0; c < 3; c++ {
				sum += int(absDiff(a.Pix[i+c], b.Pix[i+c]))
				n++
			}
		}
		if mean := float64(sum) / float64(n); mean > 2.0 {
			t.Errorf("%s: mean colour error %.3f of 255 against Pillow's image", filepath.Base(ref), mean)
		}
		f, _ := os.Open(path)
		cfg, err := png.DecodeConfig(f)
		f.Close()
		if err != nil || cfg.ColorModel == nil {
			t.Errorf("%s: not a PNG (%v)", filepath.Base(ref), err)
		} else if _, ok := cfg.ColorModel.(color.Palette); !ok {
			t.Errorf("%s: not a palette PNG", filepath.Base(ref))
		}
	}
}

func TestSizeCapLoopEndsOnTheLastStepOfAnImageThatNeverFits(t *testing.T) {
	img := image.NewRGBA(image.Rect(0, 0, 300, 200))
	for i := range img.Pix {
		img.Pix[i] = uint8(i*7919>>3) | 1
	}
	path := filepath.Join(t.TempDir(), "x.png")
	if err := saveSmall(img, path, 10); err != nil {
		t.Fatal(err)
	}
	f, _ := os.Open(path)
	defer f.Close()
	cfg, err := png.DecodeConfig(f)
	w, h, scale := 300.0, 200.0, 0.55
	if err != nil || cfg.Width != int(w*scale) || cfg.Height != int(h*scale) {
		t.Fatalf("the last attempt is the smallest scale: %v %+v", err, cfg)
	}
}

func TestACorruptCaptureFails(t *testing.T) {
	out := t.TempDir()
	d := filepath.Join(out, "shots", "p", "1h")
	_ = os.MkdirAll(d, 0o755)
	for _, n := range []string{"main.png", "pr.png"} {
		_ = os.WriteFile(filepath.Join(d, n), []byte("not a png"), 0o644)
	}
	if _, err := run(out); err == nil {
		t.Fatal("an unreadable capture must fail the step, as the Python tool did")
	}
}

func TestEmptyRunWritesAnEmptyObject(t *testing.T) {
	out := t.TempDir()
	if _, err := run(out); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(filepath.Join(out, "pixeldiff.json"))
	if string(b) != "{}" {
		t.Fatalf("got %q", b)
	}
}

func TestPythonNumberAndStringSpelling(t *testing.T) {
	for v, want := range map[float64]string{0: "0.0", 1: "1.0", 0.00107: "0.00107", 1e-05: "1e-05", 1.5e-05: "1.5e-05",
		0.99997: "0.99997", 0.0001: "0.0001", 123456789012345678: "1.2345678901234568e+17"} {
		if got := pyFloat(v); got != want {
			t.Errorf("pyFloat(%v) = %q, want %q", v, got, want)
		}
	}
	for in, want := range map[string]string{"a-b_1.2": `"a-b_1.2"`, "é": `"\u00e9"`, "q\"\\": `"q\"\\"`, "😀": `"\ud83d\ude00"`, "\x01": `"\u0001"`} {
		if got, _ := jsonString(in); got != want {
			t.Errorf("jsonString(%q) = %s, want %s", in, got, want)
		}
	}
	// Python: round(0.000005, 5) == 1e-05, round(0.000015, 5) == 2e-05
	if round5(0.000005) != 1e-05 || round5(0.000015) != 2e-05 {
		t.Error("round5 differs from Python's round")
	}
}

func TestPaletteSizesFollowTheRequestInAnyOrder(t *testing.T) {
	img := image.NewRGBA(image.Rect(0, 0, 200, 100))
	for i := 0; i < len(img.Pix); i += 4 {
		v := i / 4
		img.Pix[i], img.Pix[i+1], img.Pix[i+2], img.Pix[i+3] = uint8(v*7), uint8(v*13>>2), uint8(v*31>>3), 255
	}
	q := newPalettes(img)
	for _, n := range []int{128, 64, 32, 64, 128} {
		if got := len(q.image(img, n).Palette); got != n {
			t.Errorf("palette of %d colours: got %d", n, got)
		}
	}
	flat := image.NewRGBA(image.Rect(0, 0, 4, 4))
	for i := range flat.Pix {
		flat.Pix[i] = 255
	}
	if got := len(newPalettes(flat).image(flat, 128).Palette); got != 1 {
		t.Errorf("one colour: palette of %d", got)
	}
}

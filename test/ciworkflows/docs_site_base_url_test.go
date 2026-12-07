package main

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

// GitHub Pages serves the documentation site of a project at the lowercased repository name, so the Docusaurus
// baseUrl must be exactly that path: with the repository's own capitals the site does not load and every link of
// the published documentation is broken (issue #353).
//
// conformance: quality/docs-site-base-url, docs-site-published-path
func TestDocsSiteBaseURLIsThePagesPath(t *testing.T) {
	mod, err := os.ReadFile("../../go.mod")
	if err != nil {
		t.Fatal(err)
	}
	module := regexp.MustCompile(`(?m)^module github\.com/[^/]+/(\S+)$`).FindSubmatch(mod)
	if module == nil {
		t.Fatal("go.mod names no github.com module")
	}
	config, err := os.ReadFile("../../website/docusaurus.config.ts")
	if err != nil {
		t.Fatal(err)
	}
	base := regexp.MustCompile(`(?m)^\s*baseUrl:\s*'([^']*)'`).FindSubmatch(config)
	if base == nil {
		t.Fatal("website/docusaurus.config.ts sets no baseUrl")
	}
	if want := "/" + strings.ToLower(string(module[1])) + "/"; string(base[1]) != want {
		t.Fatalf("docusaurus baseUrl is %q, GitHub Pages serves the site at %q", base[1], want)
	}
}

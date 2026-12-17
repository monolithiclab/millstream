package main

import (
	"bytes"
	"errors"
	"io"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// docsOf returns a docs tree with every listed page, each with a title, text replacing some.
func docsOf(text map[string]string) map[string][]byte {
	docs := map[string][]byte{"docs/guides/zebra.md": []byte("# Zebra\n"), "docs/plans/p.md": []byte("# Plan\n"),
		"docs/development/d.md": []byte("# Dev\n")}
	for _, p := range slices.Concat(published, checked) {
		if strings.HasSuffix(p, ".md") {
			docs[p] = []byte("# " + p + "\n")
		}
	}
	for p, s := range text {
		docs[p] = []byte(s)
	}
	return docs
}

// TestStage: the published pages only, in the order of the list once sorted by name, a directory's unlisted pages after
// its listed ones; their links to each other follow the staging, the others go to GitHub, and code is left alone.
func TestStage(t *testing.T) {
	t.Parallel()
	staged, err := stage(docsOf(map[string]string{
		"docs/guides/quickstart.md": "# Quick\n[a](deployment.md#tls) [b](../README.md) [c](#here). [d](https://x.example/a.md)\n" +
			"[`e`](../reference/cli.md) [f](../../ROADMAP.md) [g](../plans/) `[h](cli.md)` [i](../specs/20261014.platform-design.md#4-x)\n" +
			"```\n[j](cli.md)\n```\n[k](../plans/p.md#l)\n",
	}), slices.Concat(published, checked), "v1.0.0")
	if err != nil {
		t.Fatal(err)
	}
	var order []string
	for _, p := range slices.Sorted(maps.Keys(staged)) {
		order = append(order, numbers.ReplaceAllString(p, ""))
	}
	want := []string{".gomddoc/config.yml", "README.md", "guides/README.md", "guides/quickstart.md",
		"guides/getting-started.md", "guides/examples.md", "guides/agents.md", "guides/review.md", "guides/observability.md",
		"guides/self-improvement.md", "guides/stock-actions.md", "guides/deployment.md", "guides/security.md",
		"guides/when-not-to-use.md", "guides/zebra.md", "reference/README.md", "reference/pipeline-file.md",
		"reference/environment-file.md", "reference/action-protocol.md", "reference/cli.md", "development/README.md",
		"development/d.md", "decisions.md", "platform-design.md"}
	if !slices.Equal(order, want) {
		t.Errorf("staged in the order\n%v, want\n%v", order, want)
	}
	site := unordered(staged)
	const gh = "https://github.com/monolithiclab/millstream/"
	if got, want := string(site["guides/quickstart.md"]), "---\ntitle: \"Quick\"\n"+
		"description: \"a b c.\"\nredirect_from: [\"/docs/getting-started\",\"/docs/getting-started/\",\"/docs/getting-started.md\"]\n---\n\n"+
		"# Quick\n[a](deployment.md#tls) [b](../README.md) [c](#here). "+
		"[d](https://x.example/a.md)\n[`e`](../reference/cli.md) [f]("+gh+"blob/v1.0.0/ROADMAP.md) "+
		"[g]("+gh+"tree/v1.0.0/docs/plans) `[h](cli.md)` [i](../platform-design.md#4-x)\n"+
		"```\n[j](cli.md)\n```\n[k]("+gh+"blob/v1.0.0/docs/plans/p.md#l)\n"; got != want {
		t.Errorf("quickstart staged as\n%s\nwant\n%s", got, want)
	}
	if got := string(site["guides/README.md"]); !strings.HasPrefix(got, "# Guides\n\n- [Quick](quickstart.md)\n- [") {
		t.Errorf("index of guides:\n%s", got)
	}

	for page := range moved {
		if !slices.Contains(published, page) {
			t.Errorf("addresses moved to %s, which is not published", page)
		}
	}

	docs := docsOf(nil)
	delete(docs, "docs/decisions.md")
	if _, err := stage(docs, checked, "main"); err == nil || !strings.Contains(err.Error(), "docs/decisions.md is listed") {
		t.Errorf("a listed page that does not exist: %v", err)
	}
}

func TestCheck(t *testing.T) {
	t.Parallel()
	site := map[string][]byte{
		"index.html": []byte(`<style>/* <a href="#css"> */</style><h1 id="top"><a href="#top"></a><a href="/a/#x"></a>` +
			`<a href="a/"></a><a href="https://millstream.dev/404"></a><img src="/i.png"><a href="https://x.example/no"></a>` +
			`<a href="#no"></a><a href="/a/#no"></a><a href="/b/"></a><img src="no.png">`),
		"a/index.html": []byte(`<h2 id="x"><a href="../#top"></a><a href="../index.html"></a><a href="x"></a>`),
		"404.html":     nil, "i.png": nil,
	}
	want := []string{"a/index.html: x", "index.html: #no", "index.html: /a/#no", "index.html: /b/", "index.html: no.png"}
	if got := check(site); !slices.Equal(got, want) {
		t.Errorf("broken links %q, want %q", got, want)
	}
}

// TestRunRefuses: without a gomddoc command, or over an existing directory, run builds nothing.
func TestRunRefuses(t *testing.T) {
	t.Parallel()
	if err := run("main", "x", false, nil, io.Discard, io.Discard); err == nil || !strings.Contains(err.Error(), "usage") {
		t.Errorf("without a command: %v", err)
	}
	if err := run("main", ".", true, nil, io.Discard, io.Discard); err == nil ||
		!strings.Contains(err.Error(), "exists") {
		t.Errorf("over a directory: %v", err)
	}
}

// TestMarkdown: -markdown writes the published pages only, the others linked on GitHub, without gomddoc's configuration or the numbers of the order.
func TestMarkdown(t *testing.T) {
	t.Chdir(t.TempDir())
	docs := docsOf(map[string]string{"docs/README.md": "# D\n\nDate: 2026.\n\nSee [a `b`](decisions.md#d1). More.\n"})
	if err := errors.Join(write(".", docs), run("v1.0.0", "out", true, nil, io.Discard, io.Discard)); err != nil {
		t.Fatal(err)
	}
	got, err := read("out", "")
	if err != nil {
		t.Fatal(err)
	}
	if page := string(got["README.md"]); !strings.HasPrefix(page, "---\ntitle: \"D\"\ndescription: \"See a b.\"\n---\n\n# D\n") ||
		!strings.Contains(page, "]("+github+"/blob/v1.0.0/docs/decisions.md#d1)") {
		t.Errorf("index written as\n%s", page)
	}
	for p, data := range got {
		if path.Ext(p) != ".md" || p != "README.md" && path.Dir(p) != "guides" && path.Dir(p) != "reference" ||
			numbers.MatchString(p) || numbers.Match(data) {
			t.Errorf("%s is not a page ready to publish", p)
		}
	}
}

func TestReadWrite(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "site")
	if err := write(dir, map[string][]byte{"a/b.md": []byte("b"), "c": []byte("c")}); err != nil {
		t.Fatal(err)
	}
	got, err := read(dir, "docs")
	if err != nil || len(got) != 2 || !bytes.Equal(got["docs/a/b.md"], []byte("b")) {
		t.Errorf("read back %v, %v", got, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "c")); err != nil {
		t.Error(err)
	}
}

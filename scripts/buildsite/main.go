// Command buildsite prepares docs/ for millstream.dev, whose own build publishes it: it takes the published pages, gives
// each a front matter, and points their links to the rest of the repository at GitHub.
//
// With -markdown it writes those pages, which the website holds a copy of under its docs/. Otherwise it builds them, and
// the pages read on GitHub only, with gomddoc, run as the command it is given, and fails on any link or anchor of the
// output that does not resolve.
//
//	go run ./scripts/buildsite -ref v0.2.0 -out ../site/docs -markdown
//	go run ./scripts/buildsite -ref v0.2.0 -out build/site -- go tool -modfile=tools/site/go.mod gomddoc
package main

import (
	"cmp"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

const (
	domain = "millstream.dev"
	github = "https://github.com/monolithiclab/millstream"
)

// published are the pages of the site, in the order of its navigation: files, and directories whose other pages follow
// in alphabetical order. The others are read on GitHub.
var published = []string{
	"docs/README.md",
	"docs/guides/quickstart.md",
	"docs/guides/getting-started.md",
	"docs/guides/examples.md",
	"docs/guides/agents.md",
	"docs/guides/review.md",
	"docs/guides/observability.md",
	"docs/guides/self-improvement.md",
	"docs/guides/stock-actions.md",
	"docs/guides/deployment.md",
	"docs/guides/security.md",
	"docs/guides/when-not-to-use.md",
	"docs/guides",
	"docs/reference/pipeline-file.md",
	"docs/reference/environment-file.md",
	"docs/reference/action-protocol.md",
	"docs/reference/cli.md",
	"docs/reference",
}

// checked are pages the site leaves to GitHub, built with the published ones to check their links and the anchors that
// the published ones link to.
var checked = []string{"docs/development", "docs/decisions.md", designPage}

// designPage is the platform design, built at the root of the site without its date.
const designPage = "docs/specs/20261014.platform-design.md"

// moved are the former addresses of pages under millstream.dev/docs/: each redirects to the page that took it over. A
// page that leaves its address is added here.
var moved = map[string][]string{
	"docs/guides/quickstart.md":         {"getting-started"},
	"docs/guides/examples.md":           {"examples"},
	"docs/guides/agents.md":             {"agents", "production-checklist"},
	"docs/guides/review.md":             {"review"},
	"docs/guides/observability.md":      {"observability"},
	"docs/guides/self-improvement.md":   {"self-improvement"},
	"docs/guides/deployment.md":         {"deployment"},
	"docs/guides/security.md":           {"security"},
	"docs/reference/pipeline-file.md":   {"pipelines"},
	"docs/reference/action-protocol.md": {"action-protocol"},
}

const configFile = ".gomddoc/config.yml"

// config is gomddoc's configuration. Its search needs a server, which a static site does not have.
const config = `default_index: README.md
meta:
  title: Millstream
  description: Pipelines of code, AI agents and human reviews over persisted streams of items.
  domain: ` + domain + `
theme:
  features:
    search: false
`

func main() {
	ref := flag.String("ref", "main", "branch or tag the links to GitHub name")
	out := flag.String("out", "build/site", "directory to create the site in")
	markdown := flag.Bool("markdown", false, "write the prepared Markdown instead of building the site")
	flag.Parse()
	if err := run(*ref, *out, *markdown, flag.Args(), os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "buildsite:", err)
		os.Exit(1)
	}
}

// run writes the site of the repository in the current directory into out, which must not exist: its prepared Markdown,
// or what the gomddoc command builds of it.
func run(ref, out string, markdown bool, gomddoc []string, stdout, stderr io.Writer) error {
	if markdown != (len(gomddoc) == 0) {
		return errors.New("usage: buildsite [-ref ref] [-out dir] (-markdown | -- <gomddoc command>)")
	}
	if _, err := os.Stat(out); err == nil {
		return fmt.Errorf("%s exists: remove it first", out)
	}
	docs, err := read("docs", "docs")
	if err != nil {
		return err
	}
	pages := published
	if !markdown {
		pages = slices.Concat(published, checked)
	}
	staged, err := stage(docs, pages, ref)
	if err != nil {
		return err
	}
	if markdown {
		delete(staged, configFile)
		_, err = fmt.Fprintf(stdout, "%s: %d pages of %s\n", out, len(staged), ref)
		return errors.Join(write(out, unordered(staged)), err)
	}
	tmp, err := os.MkdirTemp("", "millstream-site-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(tmp) }()
	src, built := filepath.Join(tmp, "docs"), filepath.Join(tmp, "site")
	if err := write(src, staged); err != nil {
		return err
	}
	args := append(slices.Clone(gomddoc[1:]), "build", src, "-o", built, "-d", domain)
	cmd := exec.Command(gomddoc[0], args...) // #nosec G204 -- running the given command is the point
	cmd.Stdout, cmd.Stderr = stderr, stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("gomddoc: %w", err)
	}
	site, err := read(built, "")
	if err != nil {
		return err
	}
	site = unordered(site)
	if broken := check(site); len(broken) > 0 {
		return fmt.Errorf("%d broken links:\n%s", len(broken), strings.Join(broken, "\n"))
	}
	if err := write(out, site); err != nil {
		return err
	}
	_, err = fmt.Fprintf(stdout, "%s: %d files, links checked\n", out, len(site))
	return err
}

// stage returns the source of a site of the listed pages from the files of docs/, by their paths in the repository.
func stage(docs map[string][]byte, listed []string, ref string) (map[string][]byte, error) {
	places := map[string]string{} // page of the site, by its path in the repository, to its staged path
	first := map[string]int{}     // the number of a directory's first page
	for _, p := range listed {
		pages := []string{p}
		if !strings.HasSuffix(p, ".md") {
			pages = pages[:0]
			for _, f := range slices.Sorted(maps.Keys(docs)) {
				if path.Dir(f) == p && strings.HasSuffix(f, ".md") {
					pages = append(pages, f)
				}
			}
		}
		for _, page := range pages {
			if _, ok := docs[page]; !ok {
				return nil, fmt.Errorf("%s is listed and does not exist", page)
			}
			if _, done := places[page]; !done {
				n := len(places)
				if _, ok := first[path.Dir(page)]; !ok {
					first[path.Dir(page)] = n
				}
				places[page] = place(page, n, first[path.Dir(page)])
			}
		}
	}
	out := map[string][]byte{configFile: []byte(config)}
	for _, page := range slices.SortedFunc(maps.Keys(places), func(a, b string) int {
		return cmp.Compare(places[a], places[b])
	}) {
		at, text := places[page], string(docs[page])
		title, body, _ := strings.Cut(strings.TrimPrefix(text, "# "), "\n")
		out[at] = []byte(frontMatter(title, body, moved[page]) + relink(text, page, places, ref))
		if dir := path.Dir(at); dir != "." { // a page listing the directory's, which the breadcrumbs link to
			index := dir + "/README.md"
			if out[index] == nil {
				name := path.Base(path.Dir(page))
				out[index] = []byte("# " + strings.ToUpper(name[:1]) + name[1:] + "\n\n")
			}
			out[index] = append(out[index], "- ["+title+"]("+path.Base(at)+")\n"...)
		}
	}
	return out, nil
}

// frontMatter is a page's title, its description (its first sentence, a spec's date aside), and its former addresses, each
// also with a final slash and with the .md under which gomddoc serves a page's source.
func frontMatter(title, body string, moved []string) string {
	first, rest, _ := strings.Cut(strings.TrimSpace(comment.ReplaceAllString(body, "")), "\n\n")
	if strings.HasPrefix(first, "Date:") {
		first, _, _ = strings.Cut(rest, "\n\n")
	}
	if strings.HasPrefix(first, "#") {
		first = ""
	}
	first = strings.ReplaceAll(linkText.ReplaceAllString(strings.Join(strings.Fields(first), " "), "$1"), "`", "")
	if sentence, _, more := strings.Cut(first, ". "); more {
		first = sentence + "."
	}
	fields := [][2]any{{"title", strings.ReplaceAll(title, "`", "")}, {"description", first}}
	if len(moved) > 0 {
		var from []string
		for _, name := range moved {
			from = append(from, "/docs/"+name, "/docs/"+name+"/", "/docs/"+name+".md")
		}
		fields = append(fields, [2]any{"redirect_from", from})
	}
	var b strings.Builder
	b.WriteString("---\n")
	for _, f := range fields {
		if f[1] == "" {
			continue
		}
		value, err := json.Marshal(f[1]) // JSON is YAML
		if err != nil {
			panic(err) // strings: cannot happen
		}
		fmt.Fprintf(&b, "%s: %s\n", f[0], value)
	}
	b.WriteString("---\n\n")
	return b.String()
}

// place is where the nth page is staged, in a directory whose first page is the given one. gomddoc
// sorts its navigation by file name, so each name starts with a number, which unordered takes out again.
func place(page string, n, first int) string {
	dir, name := path.Split(strings.TrimPrefix(page, "docs/"))
	switch page {
	case "docs/README.md":
		return name // gomddoc's index
	case designPage:
		dir, name = "", "platform-design.md"
	}
	if dir != "" {
		dir = number(first) + dir
	}
	return dir + number(n) + name
}

func number(n int) string { return fmt.Sprintf("zz%02d-", n) }

var (
	// numbers matches what number writes, in a file name or in the label gomddoc makes of one.
	numbers = regexp.MustCompile(`[Zz]z\d\d[- ]`)
	// code matches what holds no link: fenced blocks, then code spans.
	code     = regexp.MustCompile("(?ms)^[ \t]*```.*?^[ \t]*```[ \t]*$|`[^`\n]+`")
	comment  = regexp.MustCompile(`(?s)<!--.*?-->`)
	linkText = regexp.MustCompile(`\[([^\]]+)\]\([^)]+\)`)
	mdLink   = regexp.MustCompile(`\]\(([^)\s]+)\)`)
	external = regexp.MustCompile(`^([a-z][a-z0-9+.-]*:|//)`)
)

// relink rewrites the relative links of a page: to the staged path of a page of the site, else to the file on GitHub.
func relink(text, page string, places map[string]string, ref string) string {
	relinked := func(s string) string {
		return mdLink.ReplaceAllStringFunc(s, func(m string) string {
			link := m[2 : len(m)-1]
			if external.MatchString(link) || strings.HasPrefix(link, "#") {
				return m
			}
			file, anchor, _ := strings.Cut(link, "#")
			target := path.Join(path.Dir(page), file)
			if at, ok := places[target]; ok {
				rel, err := filepath.Rel(path.Dir(places[page]), at)
				if err != nil {
					return m // both are relative: cannot happen
				}
				link = filepath.ToSlash(rel)
			} else {
				kind := "blob"
				if strings.HasSuffix(file, "/") {
					kind = "tree"
				}
				link = github + "/" + kind + "/" + ref + "/" + target
			}
			if anchor != "" {
				link += "#" + anchor
			}
			return "](" + link + ")"
		})
	}
	var b strings.Builder
	last := 0
	for _, span := range code.FindAllStringIndex(text, -1) {
		// A link whose text holds code is cut by the span, and still found: its target follows the text.
		b.WriteString(relinked(text[last:span[0]]) + text[span[0]:span[1]])
		last = span[1]
	}
	return b.String() + relinked(text[last:])
}

// unordered takes the numbers place gave out of the paths and the text files of the built site.
func unordered(site map[string][]byte) map[string][]byte {
	out := make(map[string][]byte, len(site))
	for p, data := range site {
		switch path.Ext(p) {
		case ".html", ".md", ".txt", ".xml", ".json":
			data = numbers.ReplaceAll(data, nil)
		}
		out[numbers.ReplaceAllString(p, "")] = data
	}
	return out
}

// read returns the files under dir, keyed by their slash-separated paths under prefix.
func read(dir, prefix string) (map[string][]byte, error) {
	out := map[string][]byte{}
	root := os.DirFS(dir)
	err := fs.WalkDir(root, ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		out[path.Join(prefix, p)], err = fs.ReadFile(root, p)
		return err
	})
	return out, err
}

func write(dir string, files map[string][]byte) error {
	for p, data := range files {
		at := filepath.Join(dir, filepath.FromSlash(p))
		if err := os.MkdirAll(filepath.Dir(at), 0o755); err != nil { // #nosec G301 -- a public site
			return err
		}
		if err := os.WriteFile(at, data, 0o644); err != nil { // #nosec G306 -- a public site
			return err
		}
	}
	return nil
}

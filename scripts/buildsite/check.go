package main

import (
	"html"
	"maps"
	"net/url"
	"path"
	"regexp"
	"slices"
	"strings"
)

// Attributes of the built pages. Code samples hold none, since gomddoc escapes their quotes; its style sheets and
// scripts do, in comments and templates.
var (
	inline  = regexp.MustCompile(`(?s)<(style|script)[ >].*?</(style|script)>`)
	refAttr = regexp.MustCompile(`\s(?:href|src)="([^"]*)"`)
	idAttr  = regexp.MustCompile(`\sid="([^"]*)"`)
)

// check returns the links of the site's pages to its own pages, files and anchors that do not resolve, as a static
// host resolves them: a directory is its index.html, and a page may leave out .html.
func check(site map[string][]byte) []string {
	ids := map[string]map[string]bool{}
	pages := map[string][]byte{}
	for p, data := range site {
		if path.Ext(p) != ".html" {
			continue
		}
		pages[p], ids[p] = inline.ReplaceAll(data, nil), map[string]bool{}
		for _, m := range idAttr.FindAllSubmatch(pages[p], -1) {
			ids[p][html.UnescapeString(string(m[1]))] = true
		}
	}
	var broken []string
	for _, page := range slices.Sorted(maps.Keys(pages)) {
		base := &url.URL{Scheme: "https", Host: domain, Path: "/" + strings.TrimSuffix(page, "index.html")}
		for _, m := range refAttr.FindAllSubmatch(pages[page], -1) {
			link := html.UnescapeString(string(m[1]))
			u, err := base.Parse(link)
			if err != nil || u.Host == domain && !resolves(site, ids, u) {
				broken = append(broken, page+": "+link)
			}
		}
	}
	return slices.Compact(broken)
}

// resolves reports whether u, on the site, names a file it holds, and an anchor of that page.
func resolves(site map[string][]byte, ids map[string]map[string]bool, u *url.URL) bool {
	p := strings.TrimPrefix(u.Path, "/")
	for _, at := range []string{p, p + ".html", path.Join(p, "index.html")} {
		if _, ok := site[at]; ok {
			return u.Fragment == "" || ids[at] == nil || ids[at][u.Fragment]
		}
	}
	return false
}

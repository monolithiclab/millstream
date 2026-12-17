package pipeline

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

var (
	allowCall = regexp.MustCompile(`(?s)(?:\.allow\(|stepKeys = \[\]string\{|Builtin\w+: +\{)([^)}]*)`)
	quoted    = regexp.MustCompile(`"(\w+)"`)
	yamlBlock = regexp.MustCompile("(?s)```yaml\n(pipeline: .*?)```")
)

// TestReferencePage: docs/reference/pipeline-file.md has a table row, or a row of its section's, for every key the
// parser and the builtins accept, and its example parses, as those of docs/guides/examples.md do.
func TestReferencePage(t *testing.T) {
	t.Parallel()
	read := func(path string) string {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
	page := read("../../docs/reference/pipeline-file.md")
	keys := map[string]bool{}
	for _, call := range allowCall.FindAllStringSubmatch(read("parse.go")+read("step.go")+read("check.go"), -1) {
		for _, k := range quoted.FindAllStringSubmatch(call[1], -1) {
			keys[k[1]] = true
		}
	}
	if len(keys) < 50 {
		t.Fatalf("%d keys found in the parser's source: the pattern no longer reads it", len(keys))
	}
	for k := range keys {
		if !regexp.MustCompile("(?m)^\\| `(\\w+\\.)?"+k+"` \\|").MatchString(page) && !strings.Contains(page, "`"+k+"`: ") {
			t.Errorf("the page has no row for the key %s", k)
		}
	}
	for _, path := range []string{"../../docs/reference/pipeline-file.md", "../../docs/guides/examples.md"} {
		examples := yamlBlock.FindAllStringSubmatch(read(path), -1)
		if len(examples) == 0 {
			t.Errorf("%s has no example", path)
		}
		for _, e := range examples {
			if _, err := Parse([]byte(e[1])); err != nil {
				t.Errorf("%s: %v", path, err)
			}
		}
	}
}

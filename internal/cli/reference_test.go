package cli

import (
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/alecthomas/kong"

	"github.com/monolithiclab/millstream/internal/pipeline"
)

// referencePath is the committed CLI reference, generated from the command model.
const referencePath = "../../docs/reference/cli.md"

// Test_cliReference renders the CLI reference from the Kong model, with the walkers of the help, and compares it with
// docs/reference/cli.md; -update rewrites the file.
func Test_cliReference(t *testing.T) {
	p, err := takeParser(&Runtime{})
	if err != nil {
		t.Fatal(err)
	}
	got := renderReference(p.k.Model)
	p.release()
	golden(t, referencePath, got)
}

// environmentPath is the committed environment file reference, generated from the settings.
const environmentPath = "../../docs/reference/environment-file.md"

// Test_environmentReference renders the reference of the environment file from pipeline.Settings and compares it with
// docs/reference/environment-file.md; -update rewrites the file.
func Test_environmentReference(t *testing.T) {
	golden(t, environmentPath, renderEnvironment(pipeline.Settings(pipeline.Defaults())))
}

// golden compares got with the committed page at path, which -update rewrites.
func golden(t *testing.T, path, got string) {
	t.Helper()
	if *update {
		if err := os.WriteFile(path, []byte(got), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v (rerun with -update)", err)
	}
	if got != string(want) {
		t.Errorf("%s is not what the code gives (rerun go test ./internal/cli -run %s -update)", path, t.Name())
	}
}

// environmentIntro is the prose of the environment file's reference, which no setting holds.
const environmentIntro = `# Environment file reference

<!-- Generated from the settings by ` + "`go test ./internal/cli -run Test_environmentReference -update`" + `. -->

The environment file, ` + "`millstream.yaml`" + ` by default, says where pipelines run: the store, the artifacts, the
addresses, the tokens. A package holds none of it, so the same package runs on a laptop and on a server. The
[deployment guide](../guides/deployment.md) shows the settings of each setup, and ` + "`millstream init environment`" + `
writes a file with the keys commented out at their defaults. A "spec section" below is a section of the
[platform design](../specs/20261014.platform-design.md).

## How a key gets its value

The file is ` + "`--env-file`, else `MILLSTREAM_ENV_FILE`, else `./millstream.yaml`" + ` when it exists. It is optional, and
read strictly: an unknown or duplicate key is an error. Over the defaults, the last of these that sets a key wins:

1. the environment file;
2. the key's variable, when it is set and not empty;
3. the key's flag, when it has one (` + "`--db` for `store.dsn`" + `).

A path in the file is relative to the file; one in a variable or a flag, to the working directory.

| Type | In the file | In a variable |
| --- | --- | --- |
| string, boolean, integer, number | The value | The same |
| duration | ` + "`30s`, `1h30m`, or whole days, `90d`" + ` | The same |
| secret source | ` + "`{ env: NAME }` or `{ file: path }`" + `, never the secret | The secret itself |
| mapping | A mapping | The whole mapping in YAML flow syntax, replacing the file's: ` + "`{ lab: ghcr.io/x }`" + ` |

Other variables are not keys of the file: the [CLI reference](cli.md) names those the commands read, and the
[pipeline file reference](pipeline-file.md) those that set a pipeline's variables and secrets.
`

// settingType names the type of a setting, as the page's table of types does.
func settingType(s pipeline.Setting) string {
	switch {
	case s.Value.Type() == reflect.TypeFor[pipeline.Duration]():
		return "duration"
	case s.Value.Kind() == reflect.Pointer:
		return "secret source"
	case s.Value.Kind() == reflect.Map:
		return "mapping"
	}
	return map[reflect.Kind]string{reflect.String: "string", reflect.Bool: "boolean", reflect.Int: "integer",
		reflect.Float64: "number"}[s.Value.Kind()]
}

// renderEnvironment is the Markdown reference of the settings: a table of the keys at the top of the file that hold a
// value, then one per section.
func renderEnvironment(settings []pipeline.Setting) string {
	var titles []string
	rows := map[string]string{}
	for _, s := range settings {
		title, _, nested := strings.Cut(s.Key, ".")
		if title = "`" + title + "`"; !nested {
			title = "Single keys"
		}
		if rows[title] == "" {
			titles = append(titles, title)
		}
		value := "none"
		if s.Default != "" {
			value = "`" + cell(s.Default) + "`"
		} else if s.Example != "" {
			value += "; example `" + cell(s.Example) + "`"
		}
		rows[title] += "| `" + s.Key + "` | " + settingType(s) + " | " + value + " | `" + s.Var + "` | " + prose(s.Doc) + " |\n"
	}
	var b strings.Builder
	b.WriteString(environmentIntro)
	for _, t := range titles {
		b.WriteString("\n## " + t + "\n\n| Key | Type | Default | Variable | Meaning |\n| --- | --- | --- | --- | --- |\n")
		b.WriteString(rows[t])
	}
	return b.String()
}

// renderReference is the Markdown reference of every visible command, grouped as the top-level help groups them.
func renderReference(app *kong.Application) string {
	implicit := unnameImplicit(app.Node)
	defer implicit.restore()
	h := &helpWriter{implicit: implicit}
	var b strings.Builder
	b.WriteString("# CLI reference\n\n")
	b.WriteString("<!-- Generated from the commands by `go test ./internal/cli -run Test_cliReference -update`. -->\n\n")
	b.WriteString(wrapped(app.Help+" The same text is printed by `millstream <command> --help`, and "+
		"`millstream help` prints the guide.") + "\n")

	b.WriteString("\n## Global flags\n\nEvery command takes these.\n\n")
	b.WriteString(flagTable(app.Flags))

	var titles []string
	groups := map[string][]*kong.Node{}
	for _, c := range visible(app.Children) {
		title := "Commands"
		if c.Group != nil {
			title = c.Group.Title
		}
		if _, ok := groups[title]; !ok {
			titles = append(titles, title)
		}
		groups[title] = append(groups[title], c)
	}
	for _, t := range titles {
		b.WriteString("\n## " + t + "\n")
		for _, c := range groups[t] {
			h.command(&b, c, 3)
		}
	}
	return b.String()
}

// command writes a command and, under it, its commands.
func (h *helpWriter) command(b *strings.Builder, n *kong.Node, level int) {
	b.WriteString("\n" + strings.Repeat("#", level) + " `" + h.realPath(n) + "`\n\n")
	b.WriteString(wrapped(n.Help) + "\n\n")
	forms := []string{"millstream " + summary(n)}
	if def := n.DefaultCmd; def != nil && h.implicit.name(def) != "" {
		forms = append([]string{"millstream " + summary(def)}, forms...)
	}
	b.WriteString("```\n" + strings.Join(forms, "\n") + "\n```\n")
	if n.Detail != "" {
		b.WriteString("\n" + detailMarkdown(n.Detail))
	}
	if len(n.Positional) > 0 {
		b.WriteString("\n| Argument | Help |\n| --- | --- |\n")
		for _, a := range n.Positional {
			b.WriteString("| `" + a.Summary() + "` | " + prose(a.Help) + " |\n")
		}
	}
	if own := n.Flags; len(own) > 0 && flagTable(own) != "" {
		b.WriteString("\n" + flagTable(own))
	}
	for _, c := range visible(n.Children) {
		h.command(b, c, level+1)
	}
}

// flagTable is a table of the flags help lists, or "" when there are none.
func flagTable(flags []*kong.Flag) string {
	var b strings.Builder
	for _, f := range flags {
		if !shown(f) {
			continue
		}
		b.WriteString("| `" + cell(flagLabel(f)) + "` | " + prose(flagHelp(f)) + " |\n")
	}
	if b.Len() == 0 {
		return ""
	}
	return "| Flag | Help |\n| --- | --- |\n" + b.String()
}

// cell escapes the pipes of a table cell.
func cell(s string) string { return strings.ReplaceAll(s, "|", `\|`) }

// prose escapes text for a table cell outside a code span, where a placeholder such as <path> would be read as an HTML
// tag and vanish from the page.
func prose(s string) string { return strings.ReplaceAll(cell(s), "<", `\<`) }

// wrapped is text wrapped at 120 columns.
func wrapped(text string) string { return strings.Join(wrap(text, 120), "\n") }

// detailMarkdown renders a command's detail: unindented lines ending in a colon are bold headings, other unindented
// lines prose, and runs of indented lines code blocks.
func detailMarkdown(text string) string {
	var b strings.Builder
	inCode := false
	closeCode := func() {
		if inCode {
			b.WriteString("```\n")
			inCode = false
		}
	}
	for l := range strings.SplitSeq(strings.TrimSpace(text), "\n") {
		switch {
		case strings.HasPrefix(l, " "):
			if !inCode {
				b.WriteString("```\n")
				inCode = true
			}
			b.WriteString(strings.TrimPrefix(l, "  ") + "\n")
		case l == "":
			closeCode()
			if !strings.HasSuffix(b.String(), "\n\n") {
				b.WriteString("\n")
			}
		case strings.HasSuffix(l, ":"):
			closeCode()
			b.WriteString("**" + l + "**\n\n")
		default:
			closeCode()
			b.WriteString(wrapped(l) + "\n")
		}
	}
	closeCode()
	return b.String()
}

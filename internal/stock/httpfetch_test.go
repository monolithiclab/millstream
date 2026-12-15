package stock

import (
	"encoding/json"
	"flag"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"

	millstream "github.com/monolithiclab/millstream/sdk/go"
)

var update = flag.Bool("update", false, "rewrite the golden files")

// fetchServer serves h without a Date header, so outputs are stable, and counts its requests.
func fetchServer(t *testing.T, h http.HandlerFunc) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header()["Date"] = nil
		h(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv, &hits
}

// reply answers with status, contentType and body.
func reply(status int, contentType, body string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", contentType)
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}
}

// serverHost matches an httptest server's host and port.
var serverHost = regexp.MustCompile(`127\.0\.0\.1:[0-9]+`)

// tempPath matches the file http-fetch writes a body artifact to, and tempName its random name in an error.
var (
	tempPath = regexp.MustCompile(`"path":"http-fetch-[0-9]+"`)
	tempName = regexp.MustCompile(`http-fetch-[0-9]+`)
)

// runFetch drives http-fetch through runGolden.
func runFetch(t *testing.T, base, config string, payloads ...string) {
	t.Helper()
	_ = runGolden(t, "http-fetch", "Test_httpFetch", newHTTPFetch(), base, config, payloads...)
}

// runGolden drives the stock action name's handler h through the SDK's protocol loop with config (JSON, %s replaced
// by base) and one item per payload (transcript), and checks the transcript, base
// replaced by SERVER (any other server's host:port by HOST), against testdata/<name>/<test>.golden, where <test> is
// the test's name after prefix. It returns the transcript.
func runGolden(t *testing.T, name, prefix string, h millstream.Handler, base, config string, payloads ...string) string {
	t.Helper()
	in := transcript(name, strings.ReplaceAll(config, "%s", base), payloads...)
	var out strings.Builder
	if err := millstream.RunWithIO(strings.NewReader(in), &out, h); err != nil {
		t.Fatal(err)
	}
	got := tempPath.ReplaceAllString(out.String(), `"path":"BODY"`)
	got = tempName.ReplaceAllString(got, "http-fetch-N")
	if base != "" {
		got = strings.ReplaceAll(got, base, "SERVER")
	}
	got = serverHost.ReplaceAllString(got, "HOST")
	golden := filepath.Join("testdata", name, strings.ReplaceAll(strings.TrimPrefix(t.Name(), prefix), "/", "-")+".golden")
	if *update {
		if err := os.WriteFile(golden, []byte(got), 0o600); err != nil {
			t.Fatal(err)
		}
		return got
	}
	want, err := os.ReadFile(golden) // #nosec G304 -- test fixture
	if err != nil {
		t.Fatal(err)
	}
	if got != string(want) {
		t.Errorf("transcript differs from %s; run go test -update to accept\ngot:\n%s", golden, got)
	}
	return got
}

// Test_httpFetchText: a text/html response is an output whose body is the text; the request carries the
// User-Agent and the configured headers.
func Test_httpFetchText(t *testing.T) {
	t.Parallel()
	srv, _ := fetchServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.UserAgent() != "millstream/1.2.3" || r.Header.Get("Accept-Language") != "fr" {
			http.Error(w, r.Method+" "+r.UserAgent(), http.StatusBadRequest)
			return
		}
		reply(http.StatusOK, "text/html; charset=utf-8", "<h1>Listing</h1>")(w, r)
	})
	runFetch(t, srv.URL, `{"url":"%s/page","headers":{"Accept-Language":"fr"}}`, `{}`)
}

// Test_httpFetchJSON: a JSON response's body is its text, not parsed.
func Test_httpFetchJSON(t *testing.T) {
	t.Parallel()
	srv, _ := fetchServer(t, reply(http.StatusOK, "application/json", `{"id":"L1","price":250000}`))
	runFetch(t, srv.URL, `{"url":"%s/listings/L1.json"}`, `{}`)
}

// Test_httpFetchBinary: an image has no body; its bytes are an artifact body.png. HEAD fetches no body at all.
func Test_httpFetchBinary(t *testing.T) {
	workdir := t.TempDir()
	t.Setenv("MILLSTREAM_WORKDIR", workdir)
	srv, _ := fetchServer(t, reply(http.StatusOK, "image/png", "\x89PNG"))
	runFetch(t, srv.URL, `{"url":"%s/photo"}`, `{}`)
	files, err := filepath.Glob(filepath.Join(workdir, "http-fetch-*"))
	if err != nil || len(files) != 1 {
		t.Fatalf("files %v, %v", files, err)
	}
	if b, err := os.ReadFile(files[0]); err != nil || string(b) != "\x89PNG" { // #nosec G304 -- test file
		t.Errorf("artifact %q, %v", b, err)
	}
}

// Test_httpFetchArtifactRetryable: a body artifact that cannot be written, here for a missing working directory, is
// a retryable error, as a full disk would be.
func Test_httpFetchArtifactRetryable(t *testing.T) {
	t.Setenv("MILLSTREAM_WORKDIR", filepath.Join("testdata", "missing"))
	srv, _ := fetchServer(t, reply(http.StatusOK, "image/png", "\x89PNG"))
	runFetch(t, srv.URL, `{"url":"%s/photo"}`, `{}`)
}

// Test_httpFetchHead: HEAD outputs the status and headers, with no body and no artifact.
func Test_httpFetchHead(t *testing.T) {
	t.Parallel()
	srv, _ := fetchServer(t, reply(http.StatusOK, "image/png", "\x89PNG"))
	runFetch(t, srv.URL, `{"url":"%s/photo","method":"HEAD"}`, `{}`)
}

// Test_httpFetchUrlExpr: urlExpr computes each item's URL from the item and the run's vars.
func Test_httpFetchUrlExpr(t *testing.T) {
	t.Parallel()
	srv, _ := fetchServer(t, func(w http.ResponseWriter, r *http.Request) {
		reply(http.StatusOK, "text/plain", r.URL.Path+"?"+r.URL.RawQuery)(w, r)
	})
	runFetch(t, srv.URL, `{"urlExpr":"'%s/listings/' + item.id + '?site=' + vars.site"}`, `{"id":"L1"}`, `{"id":"L2"}`)
}

// Test_httpFetchNumbers: an integral number in the item or the vars is an int, as in the engine's expressions, so
// string(item.id) is all its digits and vars.page + 1 adds ints.
func Test_httpFetchNumbers(t *testing.T) {
	t.Parallel()
	srv, _ := fetchServer(t, func(w http.ResponseWriter, r *http.Request) {
		reply(http.StatusOK, "text/plain", r.URL.Path+"?"+r.URL.RawQuery)(w, r)
	})
	runFetch(t, srv.URL, `{"urlExpr":"'%s/listings/' + string(item.id) + '?page=' + string(vars.page + 1)"}`,
		`{"id":1234567}`)
}

// Test_httpFetch4xx: a 404 is an output, for routing to decide.
func Test_httpFetch4xx(t *testing.T) {
	t.Parallel()
	srv, _ := fetchServer(t, reply(http.StatusNotFound, "text/plain", "no such listing"))
	runFetch(t, srv.URL, `{"url":"%s/listings/L9"}`, `{}`)
}

// Test_httpFetch5xxRetryable: a 503 is a retryable error.
func Test_httpFetch5xxRetryable(t *testing.T) {
	t.Parallel()
	srv, _ := fetchServer(t, reply(http.StatusServiceUnavailable, "text/plain", "busy"))
	runFetch(t, srv.URL, `{"url":"%s/listings/L1"}`, `{}`)
}

// Test_httpFetchNetworkRetryable: a server that is gone is a retryable error.
func Test_httpFetchNetworkRetryable(t *testing.T) {
	t.Parallel()
	srv, _ := fetchServer(t, reply(http.StatusOK, "text/plain", ""))
	srv.Close()
	runFetch(t, srv.URL, `{"url":"%s/listings/L1"}`, `{}`)
}

// Test_httpFetchTooBig: a body over maxBytes is a non-retryable error naming the limit.
func Test_httpFetchTooBig(t *testing.T) {
	t.Parallel()
	srv, _ := fetchServer(t, reply(http.StatusOK, "text/plain", "0123456789A"))
	runFetch(t, srv.URL, `{"url":"%s/big","maxBytes":10}`, `{}`)
}

// Test_httpFetchBadUrlExpr: a urlExpr giving an int, the server's own URL as ftp://, or a relative URL is a
// non-retryable error, and no request reaches the server.
func Test_httpFetchBadUrlExpr(t *testing.T) {
	t.Parallel()
	srv, hits := fetchServer(t, reply(http.StatusOK, "text/plain", ""))
	ftp := "ftp" + strings.TrimPrefix(srv.URL, "http")
	runFetch(t, srv.URL, `{"urlExpr":"item.url"}`, `{"url":7}`, `{"url":"`+ftp+`/L1"}`, `{"url":"/listings"}`)
	if n := hits.Load(); n != 0 {
		t.Errorf("%s got %d requests", srv.URL, n)
	}
}

// Test_httpFetchRedirect: a redirect within the origin is followed, and the output names the final URL; one to
// another origin is not: its 302 is the output, and the other server sees no request (nor the headers).
func Test_httpFetchRedirect(t *testing.T) {
	t.Parallel()
	other, otherHits := fetchServer(t, reply(http.StatusOK, "text/plain", "elsewhere"))
	srv, _ := fetchServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/same":
			http.Redirect(w, r, "/page", http.StatusFound)
		case "/away":
			w.Header().Set("Location", other.URL+"/page")
			w.WriteHeader(http.StatusFound)
		default:
			reply(http.StatusOK, "text/plain", r.Header.Get("X-Api-Key"))(w, r)
		}
	})
	runFetch(t, srv.URL, `{"urlExpr":"'%s' + item.path","headers":{"X-Api-Key":"k"}}`, `{"path":"/same"}`,
		`{"path":"/away"}`)
	if n := otherHits.Load(); n != 0 {
		t.Errorf("the other origin got %d requests", n)
	}
}

// Test_httpFetchLoop: a redirect loop stops after 10 redirects, not retryably.
func Test_httpFetchLoop(t *testing.T) {
	t.Parallel()
	srv, _ := fetchServer(t, func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/loop", http.StatusFound)
	})
	runFetch(t, srv.URL, `{"url":"%s/loop"}`, `{}`)
}

// Test_httpFetchArtifactText: a text body that is not UTF-8 is the artifact body, as a binary body is. Test_inline
// covers a body whose output would not fit a protocol line.
func Test_httpFetchArtifactText(t *testing.T) {
	workdir := t.TempDir()
	t.Setenv("MILLSTREAM_WORKDIR", workdir)
	srv, _ := fetchServer(t, reply(http.StatusOK, "text/html; charset=iso-8859-1", "Ch\xe2teau"))
	runFetch(t, srv.URL, `{"url":"%s/latin1"}`, `{}`)
	files, err := filepath.Glob(filepath.Join(workdir, "http-fetch-*"))
	if err != nil || len(files) != 1 {
		t.Fatalf("files %v, %v", files, err)
	}
}

// Test_inline: a text body is inline while its output fits the limit, a protocol line in production, escapes
// counted; one byte over and it is not.
func Test_inline(t *testing.T) {
	t.Parallel()
	head, err := json.Marshal(&fetchOutput{URL: "https://example.com/", Status: 200})
	if err != nil {
		t.Fatal(err)
	}
	body := []byte(strings.Repeat("<", 10)) // each < is escaped as \u003c, 6 bytes
	fits := len(head) + len(`,"body":`) + 2 + 60
	for _, tt := range []struct {
		limit int
		want  bool
	}{{fits, true}, {fits - 1, false}} {
		out := fetchOutput{URL: "https://example.com/", Status: 200}
		if got := inline(&out, body, tt.limit); got != tt.want || (out.Body != nil) != tt.want {
			t.Errorf("limit %d: inline %v, body set %v; want %v", tt.limit, got, out.Body != nil, tt.want)
		}
	}
}

// Test_httpFetchConfig: a config error fails every delivery, not retryably, from the first one on.
func Test_httpFetchConfig(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct{ name, config string }{
		{"Both", `{"url":"https://example.com","urlExpr":"'https://example.com'"}`},
		{"Neither", `{}`},
		{"Post", `{"url":"https://example.com","method":"POST"}`},
		{"Timeout", `{"url":"https://example.com","timeoutSec":301}`},
		{"Scheme", `{"url":"file:///etc/passwd"}`},
		{"Expr", `{"urlExpr":"item.("}`},
		{"Type", `{"url":7}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			runFetch(t, "", tt.config, `{}`, `{}`)
		})
	}
}

// Test_quotedLenBound: the bound is never below what encoding/json writes, and exact where every byte escapes the
// same way.
func Test_quotedLenBound(t *testing.T) {
	t.Parallel()
	for _, s := range []string{"", "plain", "<a href=\"x\">&amp;</a>", "line\n\ttab\x01", "back\\slash",
		"Château    € \U0001F3E0", "<<<<"} {
		b, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		got := quotedLenBound([]byte(s))
		if exact := s == "plain" || s == "<<<<"; got < len(b) || exact && got != len(b) {
			t.Errorf("quotedLenBound(%q) = %d, encoded %d", s, got, len(b))
		}
	}
}

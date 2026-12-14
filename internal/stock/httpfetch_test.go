package stock

import (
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

// tempPath matches the file http-fetch writes a body artifact to.
var tempPath = regexp.MustCompile(`"path":"http-fetch-[0-9]+"`)

// runFetch drives http-fetch through the SDK's protocol loop with config (JSON, %s replaced by base) and one item
// per payload, and checks the transcript, base replaced by SERVER (its host:port by HOST), against testdata/http-fetch/<test>.golden.
func runFetch(t *testing.T, base, config string, payloads ...string) {
	t.Helper()
	config = strings.ReplaceAll(config, "%s", base)
	lines := []string{`{"type":"hello","protocol":1,"action":"millstream/http-fetch","config":` + config +
		`,"vars":{"site":"example.com"}}`}
	for i, p := range payloads {
		lines = append(lines, `{"type":"item","delivery":"dl_`+string(rune('1'+i))+`","id":"it_1","key":"k",`+
			`"payload":`+p+`,"attempt":1}`)
	}
	var out strings.Builder
	if err := millstream.RunWithIO(strings.NewReader(strings.Join(lines, "\n")+"\n"), &out,
		newHTTPFetch("1.2.3")); err != nil {
		t.Fatal(err)
	}
	got := tempPath.ReplaceAllString(out.String(), `"path":"BODY"`)
	if base != "" {
		got = strings.ReplaceAll(got, base, "SERVER")
		got = strings.ReplaceAll(got, strings.TrimPrefix(base, "http://"), "HOST")
	}
	golden := filepath.Join("testdata", "http-fetch", strings.ReplaceAll(strings.TrimPrefix(t.Name(), "Test_httpFetch"), "/", "-")+".golden")
	if *update {
		if err := os.WriteFile(golden, []byte(got), 0o600); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(golden) // #nosec G304 -- test fixture
	if err != nil {
		t.Fatal(err)
	}
	if got != string(want) {
		t.Errorf("transcript differs from %s; run go test -update to accept\ngot:\n%s", golden, got)
	}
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

// Test_httpFetchBadUrlExpr: a urlExpr giving an int, or an ftp:// URL, is a non-retryable error and no request.
func Test_httpFetchBadUrlExpr(t *testing.T) {
	t.Parallel()
	srv, hits := fetchServer(t, reply(http.StatusOK, "text/plain", ""))
	runFetch(t, "", `{"urlExpr":"item.url"}`, `{"url":7}`, `{"url":"ftp://example.com/L1"}`, `{"url":"/listings"}`)
	if n := hits.Load(); n != 0 {
		t.Errorf("%s got %d requests", srv.URL, n)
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

package stock

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	millstream "github.com/monolithiclab/millstream/sdk/go"
)

// hook is a request a webhook server received.
type hook struct {
	method string
	header http.Header
	body   string
}

// hookServer answers every request with status and body, and records the requests.
type hookServer struct {
	*httptest.Server
	mu    sync.Mutex
	hooks []hook
}

func newHookServer(t *testing.T, h http.HandlerFunc) *hookServer {
	t.Helper()
	s := &hookServer{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		s.hooks = append(s.hooks, hook{method: r.Method, header: r.Header, body: string(body)})
		s.mu.Unlock()
		w.Header()["Date"] = nil
		h(w, r)
	}))
	t.Cleanup(s.Close)
	return s
}

// received returns the requests received so far.
func (s *hookServer) received() []hook {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]hook(nil), s.hooks...)
}

// runWebhook drives sink-webhook through runGolden and returns the transcript.
func runWebhook(t *testing.T, base, config string, payloads ...string) string {
	t.Helper()
	return runGolden(t, "sink-webhook", "Test_sinkWebhook", newSinkWebhook("1.2.3"), base, config, payloads...)
}

// wantHook checks a received request's content type and body.
func wantHook(t *testing.T, h hook, contentType, body string) {
	t.Helper()
	if h.method != http.MethodPost || h.header.Get("Content-Type") != contentType || h.body != body {
		t.Errorf("got %s %q %q, want POST %q %q", h.method, h.header.Get("Content-Type"), h.body, contentType, body)
	}
}

// Test_sinkWebhookPayload: each item's payload is POSTed as JSON, as it came, with the delivery's idempotency key,
// the User-Agent and the configured headers; a 2xx is done, with no outputs.
func Test_sinkWebhookPayload(t *testing.T) {
	t.Parallel()
	srv := newHookServer(t, reply(http.StatusNoContent, "", ""))
	runWebhook(t, srv.URL, `{"url":"%s/hook","headers":{"X-Source":"listings"}}`, `{"id":"L1","price":250000}`,
		`{"id":"L2"}`)
	got := srv.received()
	if len(got) != 2 {
		t.Fatalf("%d requests, want 2", len(got))
	}
	wantHook(t, got[0], "application/json", `{"id":"L1","price":250000}`)
	wantHook(t, got[1], "application/json", `{"id":"L2"}`)
	h := got[0].header
	if h.Get("Idempotency-Key") != "ik_1" || got[1].header.Get("Idempotency-Key") != "ik_2" ||
		h.Get("User-Agent") != "millstream/1.2.3" || h.Get("X-Source") != "listings" {
		t.Errorf("headers %v", h)
	}
}

// Test_sinkWebhookBodyExpr: bodyExpr shapes the body, here as a Slack incoming webhook's message.
func Test_sinkWebhookBodyExpr(t *testing.T) {
	t.Parallel()
	srv := newHookServer(t, reply(http.StatusOK, "text/plain", "ok"))
	runWebhook(t, srv.URL, `{"url":"%s/hook","bodyExpr":"{\"text\": \"Listing \" + item.id + \" on \" + vars.site}"}`,
		`{"id":"L1"}`)
	got := srv.received()
	if len(got) != 1 {
		t.Fatalf("%d requests, want 1", len(got))
	}
	wantHook(t, got[0], "application/json", `{"text":"Listing L1 on example.com"}`)
}

// Test_sinkWebhookNumbers: an integral number in the item is an int, as in the engine's expressions, so item.page + 1
// adds ints, and an int past 2^53 reaches the body exactly.
func Test_sinkWebhookNumbers(t *testing.T) {
	t.Parallel()
	srv := newHookServer(t, reply(http.StatusOK, "", ""))
	runWebhook(t, srv.URL, `{"url":"%s/hook","bodyExpr":"{\"id\": item.id, \"next\": item.page + 1, \"big\": item.big}"}`,
		`{"id":1234567,"page":1,"big":9007199254740993}`)
	got := srv.received()
	if len(got) != 1 {
		t.Fatalf("%d requests, want 1", len(got))
	}
	wantHook(t, got[0], "application/json", `{"big":9007199254740993,"id":1234567,"next":2}`)
}

// Test_sinkWebhookBodyText: a string bodyExpr result is sent as it is, as text; any other result fails, not
// retryably, and sends nothing.
func Test_sinkWebhookBodyText(t *testing.T) {
	t.Parallel()
	srv := newHookServer(t, reply(http.StatusOK, "", ""))
	runWebhook(t, srv.URL, `{"url":"%s/hook","bodyExpr":"item.body"}`, `{"body":"Listing L1"}`, `{"body":7}`,
		`{"body":["L1"]}`)
	got := srv.received()
	if len(got) != 1 {
		t.Fatalf("%d requests, want 1", len(got))
	}
	wantHook(t, got[0], "text/plain; charset=utf-8", "Listing L1")
}

// Test_sinkWebhookRetryable: a 429 and a 5xx are retryable, their message naming the status only; so is a server
// that is gone.
func Test_sinkWebhookRetryable(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	statuses := []int{http.StatusTooManyRequests, http.StatusServiceUnavailable}
	srv := newHookServer(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		status := statuses[0]
		statuses = statuses[1:]
		mu.Unlock()
		reply(status, "text/plain", "slow down")(w, r)
	})
	runWebhook(t, srv.URL, `{"url":"%s/hook"}`, `{"id":"L1"}`, `{"id":"L1"}`)
	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close()
	t.Run("Gone", func(t *testing.T) {
		runWebhook(t, gone.URL, `{"url":"%s/hook"}`, `{"id":"L1"}`)
	})
}

// Test_sinkWebhookNoRedirect: a redirect is never followed, so the headers never reach another server: a 302 is a
// non-retryable failure.
func Test_sinkWebhookNoRedirect(t *testing.T) {
	t.Parallel()
	other := newHookServer(t, reply(http.StatusOK, "", ""))
	srv := newHookServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", other.URL+"/hook")
		w.WriteHeader(http.StatusFound)
	})
	runWebhook(t, srv.URL, `{"url":"%s/hook","headers":{"Authorization":"Bearer s3cret-value"}}`, `{"id":"L1"}`)
	if n := len(other.received()); n != 0 {
		t.Errorf("the other server got %d requests", n)
	}
}

// Test_sinkWebhookSecretNotInError: a 4xx is a non-retryable failure whose message names the method, URL and
// status only: a receiver echoing the request's headers in its body leaks no part of a secret into it.
func Test_sinkWebhookSecretNotInError(t *testing.T) {
	t.Parallel()
	const token = "s3cret-value-0123456789abcdef"
	srv := newHookServer(t, func(w http.ResponseWriter, r *http.Request) {
		reply(http.StatusBadRequest, "application/json",
			`{"padding":"`+strings.Repeat("x", 240)+`","headers":{"Authorization":"`+r.Header.Get("Authorization")+`"}}`)(w, r)
	})
	out := runWebhook(t, srv.URL, `{"url":"%s/hook","headers":{"Authorization":"Bearer `+token+`"}}`, `{"id":"L1"}`)
	if got := srv.received(); len(got) != 1 || got[0].header.Get("Authorization") != "Bearer "+token {
		t.Errorf("requests %v", got)
	}
	for i := 0; i+8 <= len(token); i++ {
		if strings.Contains(out, token[i:i+8]) {
			t.Errorf("the transcript holds %q of the secret:\n%s", token[i:i+8], out)
		}
	}
}

// Test_sinkWebhookNoKey: a delivery without an idempotency key sends no Idempotency-Key header.
func Test_sinkWebhookNoKey(t *testing.T) {
	t.Parallel()
	srv := newHookServer(t, reply(http.StatusOK, "", ""))
	lines := `{"type":"hello","protocol":1,"action":"millstream/sink-webhook","config":{"url":"` + srv.URL + `"}}` + "\n" +
		`{"type":"item","delivery":"dl_1","id":"it_1","key":"k","payload":{},"attempt":1}` + "\n"
	var out strings.Builder
	if err := millstream.RunWithIO(strings.NewReader(lines), &out, newSinkWebhook("1.2.3")); err != nil {
		t.Fatal(err)
	}
	got := srv.received()
	if len(got) != 1 || !strings.Contains(out.String(), `"type":"done"`) {
		t.Fatalf("requests %v, transcript %s", got, out.String())
	}
	if _, ok := got[0].header["Idempotency-Key"]; ok {
		t.Errorf("Idempotency-Key %q sent", got[0].header.Get("Idempotency-Key"))
	}
}

// Test_sinkWebhookConfig: a config error fails every delivery, not retryably, from the first one on.
func Test_sinkWebhookConfig(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct{ name, config string }{
		{"NoURL", `{}`},
		{"Scheme", `{"url":"ftp://example.com/hook"}`},
		{"Timeout", `{"url":"https://example.com/hook","timeoutSec":301}`},
		{"Expr", `{"url":"https://example.com/hook","bodyExpr":"item.("}`},
		{"Secret", `{"url":"https://example.com/hook","bodyExpr":"secrets.hookToken"}`},
		{"Type", `{"url":"https://example.com/hook","headers":{"X-N":7}}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			runWebhook(t, "", tt.config, `{}`, `{}`)
		})
	}
}

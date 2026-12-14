package stock

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/monolithiclab/millstream/internal/expr"
	millstream "github.com/monolithiclab/millstream/sdk/go"
)

// webhookConfig is sink-webhook's config (M6 spec section 2); the manifest's schema holds the same rules.
type webhookConfig struct {
	URL        string            `json:"url"`
	Headers    map[string]string `json:"headers"`
	BodyExpr   string            `json:"bodyExpr"`
	TimeoutSec int               `json:"timeoutSec"`
}

const (
	// drainBytes is the most of a response body read so the connection can be reused; a longer one closes it.
	drainBytes = 64 << 10
	// snippetBytes is the most of a failed response's body its error message quotes.
	snippetBytes = 256
)

// webhook is sink-webhook set up from its config, once per process.
type webhook struct {
	cfg       webhookConfig
	bodyExpr  *expr.ValueExpr // nil without bodyExpr: the payload is the body
	client    *http.Client
	userAgent string
}

// newSinkWebhook is sink-webhook's handler. The config comes with the first delivery, so the webhook is set up then;
// a config error fails every delivery, not retryably. It emits no outputs.
func newSinkWebhook(version string) millstream.Handler {
	var (
		w      *webhook
		cfgErr error
	)
	return millstream.MapHandler(func(c millstream.Context, payload json.RawMessage) ([]struct{}, error) {
		if w == nil && cfgErr == nil {
			w, cfgErr = newWebhook(c, version)
		}
		if cfgErr != nil {
			return nil, cfgErr
		}
		return nil, w.post(c, payload)
	})
}

func newWebhook(c millstream.Context, version string) (*webhook, error) {
	var cfg webhookConfig
	if err := c.ConfigInto(&cfg); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	if cfg.URL == "" {
		return nil, errors.New("config: url is required")
	}
	if err := checkURL(cfg.URL); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	if cfg.TimeoutSec == 0 {
		cfg.TimeoutSec = 30
	}
	if cfg.TimeoutSec < 1 || cfg.TimeoutSec > 300 {
		return nil, fmt.Errorf("config: timeoutSec %d: want 1 to 300", cfg.TimeoutSec)
	}
	client := newHTTPClient(time.Duration(cfg.TimeoutSec) * time.Second)
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	w := &webhook{cfg: cfg, client: client, userAgent: "millstream/" + version}
	if cfg.BodyExpr != "" {
		var err error
		if w.bodyExpr, err = expr.CompileValue(cfg.BodyExpr); err != nil {
			return nil, fmt.Errorf("config: bodyExpr: %w", err)
		}
	}
	return w, nil
}

// post POSTs one item. A network error, a 429 or a 5xx is retryable; a 2xx is done; any other status, a redirect
// included, is not retryable. Messages name the method, URL and status, never a header value.
func (w *webhook) post(c millstream.Context, payload json.RawMessage) error {
	body, contentType, err := w.body(c, payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequest(http.MethodPost, w.cfg.URL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("POST %s: %w", w.cfg.URL, err)
	}
	req.Header.Set("User-Agent", w.userAgent)
	req.Header.Set("Content-Type", contentType)
	for k, v := range w.cfg.Headers {
		req.Header.Set(k, v) // over the defaults: a receiver may want its own content type
	}
	req.Header.Set("Idempotency-Key", c.Item().IdempotencyKey)
	resp, err := w.client.Do(req)
	if urlErr := (*url.Error)(nil); errors.As(err, &urlErr) {
		err = urlErr.Err // without its own copy of the method and URL
	}
	if err != nil {
		return millstream.Retryable(fmt.Errorf("POST %s: %w", w.cfg.URL, err))
	}
	defer func() {
		_, _ = io.CopyN(io.Discard, resp.Body, drainBytes)
		_ = resp.Body.Close()
	}()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	err = fmt.Errorf("POST %s: %s%s", w.cfg.URL, resp.Status, snippet(resp.Body))
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
		return millstream.Retryable(err)
	}
	return err
}

// body is the request body of one item and its content type: the payload as it came, or bodyExpr's result, a map as
// JSON or a string as text.
func (w *webhook) body(c millstream.Context, payload json.RawMessage) ([]byte, string, error) {
	if w.bodyExpr == nil {
		return payload, "application/json", nil
	}
	var item any
	if err := json.Unmarshal(payload, &item); err != nil {
		return nil, "", fmt.Errorf("decode input: %w", err)
	}
	info := c.Item()
	v, err := w.bodyExpr.Eval(item, expr.Envelope{ID: info.ID, Key: info.Key, Attempt: info.Attempt}, c.Vars(),
		expr.Run{})
	if err != nil {
		return nil, "", fmt.Errorf("bodyExpr: %w", err)
	}
	switch v := v.(type) {
	case string:
		return []byte(v), "text/plain; charset=utf-8", nil
	case map[string]any:
		b, err := json.Marshal(v)
		if err != nil {
			return nil, "", fmt.Errorf("bodyExpr: %w", err)
		}
		return b, "application/json", nil
	default:
		return nil, "", fmt.Errorf("bodyExpr: want a map or a string, got %s", kind(v))
	}
}

// snippet is ": " and the start of a failed response's body, at most snippetBytes of it cut to whole UTF-8
// characters and trimmed of space, or "" when there is none or it is not text.
func snippet(body io.Reader) string {
	b, _ := io.ReadAll(io.LimitReader(body, snippetBytes))
	for i := 0; i < utf8.UTFMax-1 && len(b) > 0 && !utf8.Valid(b); i++ {
		b = b[:len(b)-1] // a character cut at the limit
	}
	s := strings.TrimSpace(string(b))
	if s == "" || !utf8.ValidString(s) {
		return ""
	}
	return ": " + s
}

// kind names the type of a bodyExpr result that is neither a map nor a string.
func kind(v any) string {
	switch v.(type) {
	case nil:
		return "null"
	case bool:
		return "a bool"
	case int64, uint64, float64:
		return "a number"
	case []any:
		return "a list"
	default:
		return fmt.Sprintf("a %T", v)
	}
}

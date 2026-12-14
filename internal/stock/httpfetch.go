package stock

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/monolithiclab/millstream/internal/expr"
	millstream "github.com/monolithiclab/millstream/sdk/go"
)

// fetchConfig is http-fetch's config (M6 spec section 2); the manifest's schema holds the same rules.
type fetchConfig struct {
	URL        string            `json:"url"`
	URLExpr    string            `json:"urlExpr"`
	Method     string            `json:"method"`
	Headers    map[string]string `json:"headers"`
	TimeoutSec int               `json:"timeoutSec"`
	MaxBytes   int64             `json:"maxBytes"`
}

// maxBytesLimit is the largest maxBytes: a body is held in memory whole.
const maxBytesLimit = 256 << 20

// maxOutput is the largest output http-fetch emits with its body inline: the SDK's protocol line limit (maxLine, 8
// MiB, in sdk/go/millstream.go) less its emit overhead (emitOverhead, 256 bytes). A larger body goes to the artifact.
const maxOutput = 8<<20 - 256

// errTooManyRedirects stops a redirect chain; it cannot change on retry.
var errTooManyRedirects = errors.New("stopped after 10 redirects")

// fetchOutput is http-fetch's output for one item: URL is the URL fetched, after same-origin redirects. Body is
// absent when the bytes went to the body artifact, and on HEAD.
type fetchOutput struct {
	URL     string            `json:"url"`
	Status  int               `json:"status"`
	Headers map[string]string `json:"headers"`
	Body    *string           `json:"body,omitempty"`
}

// fetcher is http-fetch set up from its config, once per process.
type fetcher struct {
	cfg       fetchConfig
	urlExpr   *expr.StringExpr // nil with a literal url
	vars      map[string]any   // the run's vars as urlExpr sees them
	client    *http.Client
	userAgent string
}

// newHTTPFetch is http-fetch's handler. The config comes with the first delivery, so the fetcher is set up then; a
// config error fails every delivery, not retryably.
func newHTTPFetch(version string) millstream.Handler {
	var (
		f      *fetcher
		cfgErr error
	)
	return millstream.MapHandler(func(c millstream.Context, item json.RawMessage) ([]fetchOutput, error) {
		if f == nil && cfgErr == nil {
			f, cfgErr = newFetcher(c, version)
		}
		if cfgErr != nil {
			return nil, cfgErr
		}
		out, err := f.fetch(c, item)
		if err != nil {
			return nil, err
		}
		return []fetchOutput{out}, nil
	})
}

func newFetcher(c millstream.Context, version string) (*fetcher, error) {
	var cfg fetchConfig
	if err := c.ConfigInto(&cfg); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	if (cfg.URL == "") == (cfg.URLExpr == "") {
		return nil, errors.New("config: set exactly one of url and urlExpr")
	}
	if cfg.Method == "" {
		cfg.Method = http.MethodGet
	}
	if cfg.Method != http.MethodGet && cfg.Method != http.MethodHead {
		return nil, fmt.Errorf("config: method %q: want GET or HEAD", cfg.Method)
	}
	if cfg.TimeoutSec == 0 {
		cfg.TimeoutSec = 30
	}
	if cfg.TimeoutSec < 1 || cfg.TimeoutSec > 300 {
		return nil, fmt.Errorf("config: timeoutSec %d: want 1 to 300", cfg.TimeoutSec)
	}
	if cfg.MaxBytes == 0 {
		cfg.MaxBytes = 8 << 20
	}
	if cfg.MaxBytes < 1 || cfg.MaxBytes > maxBytesLimit {
		return nil, fmt.Errorf("config: maxBytes %d: want 1 to %d", cfg.MaxBytes, maxBytesLimit)
	}
	client := newHTTPClient(time.Duration(cfg.TimeoutSec) * time.Second)
	client.CheckRedirect = sameOrigin
	f := &fetcher{cfg: cfg, client: client, userAgent: "millstream/" + version}
	if cfg.URL != "" {
		if err := checkURL(cfg.URL); err != nil {
			return nil, fmt.Errorf("config: %w", err)
		}
		return f, nil
	}
	var err error
	if f.urlExpr, err = expr.CompileString(cfg.URLExpr); err != nil {
		return nil, fmt.Errorf("config: urlExpr: %w", err)
	}
	if f.vars, err = exprVars(c); err != nil {
		return nil, err
	}
	return f, nil
}

// newHTTPClient is the client a stock action makes once per process: every request, body included, within
// timeout. Each caller sets its own redirect policy.
func newHTTPClient(timeout time.Duration) *http.Client {
	return &http.Client{Timeout: timeout}
}

// sameOrigin is http-fetch's redirect policy: it follows a redirect to the first request's scheme, host and port
// only, so the configured headers, which may hold secrets, never reach another origin. A redirect elsewhere is not
// followed: its response is the output.
func sameOrigin(req *http.Request, via []*http.Request) error {
	if len(via) >= 10 {
		return errTooManyRedirects
	}
	if req.URL.Scheme != via[0].URL.Scheme || req.URL.Host != via[0].URL.Host {
		return http.ErrUseLastResponse
	}
	return nil
}

// checkURL accepts an absolute http or https URL.
func checkURL(s string) error {
	u, err := url.Parse(s)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("url %q: want an absolute http or https URL", s)
	}
	return nil
}

// exprItem is the item and its envelope as an item expression sees them in the engine: integral numbers are int64.
func exprItem(c millstream.Context, item json.RawMessage) (any, expr.Envelope, error) {
	v, err := expr.DecodeValue(string(item))
	if err != nil {
		return nil, expr.Envelope{}, fmt.Errorf("decode input: %w", err)
	}
	info := c.Item()
	return v, expr.Envelope{ID: info.ID, Key: info.Key, Attempt: info.Attempt}, nil
}

// exprVars is the run's vars as an expression sees them in the engine: the SDK decodes every number as a float64, so
// they are decoded again with integral numbers as int64.
func exprVars(c millstream.Context) (map[string]any, error) {
	b, err := json.Marshal(c.Vars())
	if err != nil {
		return nil, fmt.Errorf("vars: %w", err)
	}
	v, err := expr.DecodeValue(string(b))
	if err != nil {
		return nil, fmt.Errorf("vars: %w", err)
	}
	return v.(map[string]any), nil
}

// fetch fetches item's URL. A network error or a 5xx is retryable; any other status is an output.
func (f *fetcher) fetch(c millstream.Context, item json.RawMessage) (fetchOutput, error) {
	target, err := f.url(c, item)
	if err != nil {
		return fetchOutput{}, err
	}
	req, err := http.NewRequest(f.cfg.Method, target, http.NoBody)
	if err != nil {
		return fetchOutput{}, fmt.Errorf("%s %s: %w", f.cfg.Method, target, err)
	}
	req.Header.Set("User-Agent", f.userAgent)
	for k, v := range f.cfg.Headers {
		req.Header.Set(k, v)
	}
	resp, err := f.client.Do(req)
	if urlErr := (*url.Error)(nil); errors.As(err, &urlErr) {
		err = urlErr.Err // without its own copy of the method and URL
	}
	if err != nil {
		err = fmt.Errorf("%s %s: %w", f.cfg.Method, target, err)
		if errors.Is(err, errTooManyRedirects) {
			return fetchOutput{}, err
		}
		return fetchOutput{}, millstream.Retryable(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 500 {
		return fetchOutput{}, millstream.Retryable(fmt.Errorf("%s %s: %s", f.cfg.Method, target, resp.Status))
	}
	out := fetchOutput{URL: resp.Request.URL.String(), Status: resp.StatusCode, Headers: make(map[string]string, len(resp.Header))}
	for k, v := range resp.Header {
		out.Headers[k] = v[0]
	}
	if f.cfg.Method == http.MethodHead {
		return out, nil
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, f.cfg.MaxBytes+1))
	if err != nil {
		return fetchOutput{}, millstream.Retryable(fmt.Errorf("%s %s: read body: %w", f.cfg.Method, target, err))
	}
	if int64(len(body)) > f.cfg.MaxBytes {
		return fetchOutput{}, fmt.Errorf("%s %s: the body is over maxBytes %d", f.cfg.Method, target, f.cfg.MaxBytes)
	}
	mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if isText(mediaType) && inline(&out, body) || len(body) == 0 {
		return out, nil
	}
	return out, attachBody(c, mediaType, body)
}

// inline puts body in out when it is valid UTF-8 and out still fits a protocol line, and reports whether it did.
// The body's encoded size is bounded rather than measured: marshalling a large body only to measure it costs as
// much as emitting it.
func inline(out *fetchOutput, body []byte) bool {
	if !utf8.Valid(body) {
		return false
	}
	head, err := json.Marshal(out)
	if err != nil || len(head)+len(`,"body":`)+quotedLenBound(body) > maxOutput {
		return false
	}
	s := string(body)
	out.Body = &s
	return true
}

// quotedLenBound bounds the length of the JSON string encoding/json writes for the UTF-8 text b: quotes, and an
// escape of up to 6 bytes for each control character, <, >, &, U+2028 and U+2029, 2 for " and \.
func quotedLenBound(b []byte) int {
	n := 2
	for i := 0; i < len(b); i++ {
		switch c := b[i]; {
		case c < 0x20 || c == '<' || c == '>' || c == '&':
			n += 6
		case c == '"' || c == '\\':
			n += 2
		case c == 0xe2 && i+2 < len(b) && b[i+1] == 0x80 && b[i+2]&^1 == 0xa8: // U+2028, U+2029
			n += 6
			i += 2
		default:
			n++
		}
	}
	return n
}

// url is the literal url, or urlExpr evaluated for item.
func (f *fetcher) url(c millstream.Context, item json.RawMessage) (string, error) {
	if f.urlExpr == nil {
		return f.cfg.URL, nil
	}
	v, env, err := exprItem(c, item)
	if err != nil {
		return "", err
	}
	s, err := f.urlExpr.Eval(v, env, f.vars, expr.Run{})
	if err != nil {
		return "", fmt.Errorf("urlExpr: %w", err)
	}
	if err := checkURL(s); err != nil {
		return "", fmt.Errorf("urlExpr: %w", err)
	}
	return s, nil
}

// isText reports whether a body of mediaType is output as text: text/*, application/json or application/*+json.
func isText(mediaType string) bool {
	return strings.HasPrefix(mediaType, "text/") || mediaType == "application/json" ||
		(strings.HasPrefix(mediaType, "application/") && strings.HasSuffix(mediaType, "+json"))
}

// attachBody writes body to MILLSTREAM_WORKDIR and attaches it as the artifact body, with the extension of
// mediaType (none when unknown). A failed write, such as a full disk, is retryable, as sink-file's are.
func attachBody(c millstream.Context, mediaType string, body []byte) error {
	name := "body" + extension(mediaType)
	workdir := os.Getenv("MILLSTREAM_WORKDIR")
	if workdir == "" {
		return fmt.Errorf("artifact %s: MILLSTREAM_WORKDIR is not set", name)
	}
	file, err := os.CreateTemp(workdir, "http-fetch-")
	if err != nil {
		return millstream.Retryable(fmt.Errorf("artifact %s: %w", name, err))
	}
	_, err = file.Write(body)
	if cerr := file.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return millstream.Retryable(fmt.Errorf("artifact %s: %w", name, err))
	}
	return c.Artifact(name, file.Name())
}

// extension is mediaType's file extension, "" when unknown. mime.ExtensionsByType lists them sorted, the host's
// mime.types included (text/html gives .ehtml first on macOS), so the subtype's own extension wins when listed.
func extension(mediaType string) string {
	exts, _ := mime.ExtensionsByType(mediaType)
	if len(exts) == 0 {
		return ""
	}
	if _, sub, ok := strings.Cut(mediaType, "/"); ok && slices.Contains(exts, "."+sub) {
		return "." + sub
	}
	return exts[0]
}

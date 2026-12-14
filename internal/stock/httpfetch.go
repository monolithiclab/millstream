package stock

import (
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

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

// fetchOutput is http-fetch's output for one item. Body is absent when the bytes went to the body artifact, and
// on HEAD.
type fetchOutput struct {
	URL     string            `json:"url"`
	Status  int               `json:"status"`
	Headers map[string]string `json:"headers"`
	Body    *string           `json:"body,omitempty"`
}

// fetcher is http-fetch set up from its config, once per process.
type fetcher struct {
	cfg       fetchConfig
	urlExpr   *expr.KeyExpr // nil with a literal url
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
	return millstream.MapHandler(func(c millstream.Context, item any) ([]fetchOutput, error) {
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
	if cfg.MaxBytes < 1 {
		return nil, fmt.Errorf("config: maxBytes %d: want at least 1", cfg.MaxBytes)
	}
	f := &fetcher{cfg: cfg, client: newHTTPClient(time.Duration(cfg.TimeoutSec) * time.Second),
		userAgent: "millstream/" + version}
	if cfg.URL != "" {
		if err := checkURL(cfg.URL); err != nil {
			return nil, fmt.Errorf("config: %w", err)
		}
		return f, nil
	}
	var err error
	if f.urlExpr, err = expr.CompileKey(cfg.URLExpr); err != nil {
		return nil, fmt.Errorf("config: urlExpr: %w", err)
	}
	return f, nil
}

// newHTTPClient is the client a stock action makes once per process: every request, body included, within
// timeout. It follows up to 10 redirects, as net/http does.
func newHTTPClient(timeout time.Duration) *http.Client {
	return &http.Client{Timeout: timeout}
}

// checkURL accepts an absolute http or https URL.
func checkURL(s string) error {
	u, err := url.Parse(s)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("url %q: want an absolute http or https URL", s)
	}
	return nil
}

// fetch fetches item's URL. A network error or a 5xx is retryable; any other status is an output.
func (f *fetcher) fetch(c millstream.Context, item any) (fetchOutput, error) {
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
		return fetchOutput{}, millstream.Retryable(fmt.Errorf("%s %s: %w", f.cfg.Method, target, err))
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 500 {
		return fetchOutput{}, millstream.Retryable(fmt.Errorf("%s %s: %s", f.cfg.Method, target, resp.Status))
	}
	out := fetchOutput{URL: target, Status: resp.StatusCode, Headers: make(map[string]string, len(resp.Header))}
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
	switch {
	case isText(mediaType):
		s := string(body)
		out.Body = &s
	case len(body) > 0:
		if err := attachBody(c, mediaType, body); err != nil {
			return fetchOutput{}, err
		}
	}
	return out, nil
}

// url is the literal url, or urlExpr evaluated for item.
func (f *fetcher) url(c millstream.Context, item any) (string, error) {
	if f.urlExpr == nil {
		return f.cfg.URL, nil
	}
	info := c.Item()
	s, err := f.urlExpr.Eval(item, expr.Envelope{ID: info.ID, Key: info.Key, Attempt: info.Attempt}, c.Vars(),
		expr.Run{})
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
// mediaType (none when unknown).
func attachBody(c millstream.Context, mediaType string, body []byte) error {
	name := "body"
	if exts, _ := mime.ExtensionsByType(mediaType); len(exts) > 0 {
		name += exts[0]
	}
	workdir := os.Getenv("MILLSTREAM_WORKDIR")
	if workdir == "" {
		return fmt.Errorf("artifact %s: MILLSTREAM_WORKDIR is not set", name)
	}
	file, err := os.CreateTemp(workdir, "http-fetch-")
	if err != nil {
		return fmt.Errorf("artifact %s: %w", name, err)
	}
	_, err = file.Write(body)
	if cerr := file.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return fmt.Errorf("artifact %s: %w", name, err)
	}
	return c.Artifact(name, file.Name())
}

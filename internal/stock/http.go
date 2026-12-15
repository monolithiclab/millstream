package stock

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/monolithiclab/millstream/internal/expr"
	millstream "github.com/monolithiclab/millstream/sdk/go"
)

// The steps http-fetch and sink-webhook share.

// drainBytes is the most of a response body read so the connection can be reused; a longer one closes it.
const drainBytes = 64 << 10

// httpTimeout is a timeoutSec config value as a duration: 0 means the default of 30 seconds, and 1 to 300 are
// accepted.
func httpTimeout(sec int) (time.Duration, error) {
	if sec == 0 {
		sec = 30
	}
	if sec < 1 || sec > 300 {
		return 0, fmt.Errorf("config: timeoutSec %d: want 1 to 300", sec)
	}
	return time.Duration(sec) * time.Second, nil
}

// newHTTPClient is the client a stock action makes once per process: every request, body included, within
// timeout, and redirects decided by checkRedirect.
func newHTTPClient(timeout time.Duration, checkRedirect func(*http.Request, []*http.Request) error) *http.Client {
	return &http.Client{Timeout: timeout, CheckRedirect: checkRedirect}
}

// send does req with client. A transport error comes back without *url.Error's own copy of the method and URL,
// which the caller's message names already.
func send(client *http.Client, req *http.Request) (*http.Response, error) {
	resp, err := client.Do(req)
	if urlErr := (*url.Error)(nil); errors.As(err, &urlErr) {
		err = urlErr.Err
	}
	return resp, err
}

// closeBody reads up to drainBytes of what is left of resp's body, so the connection can be reused, and closes it.
func closeBody(resp *http.Response) {
	_, _ = io.CopyN(io.Discard, resp.Body, drainBytes)
	_ = resp.Body.Close()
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

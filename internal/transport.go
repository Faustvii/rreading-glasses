package internal

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// throttledTransport rate limits requests.
type throttledTransport struct {
	http.RoundTripper
	ticker *time.Ticker
}

func (t throttledTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	select {
	case <-t.ticker.C:
		// allowed
	case <-r.Context().Done():
		return nil, r.Context().Err()
	}

	return t.RoundTripper.RoundTrip(r)
}

// ScopedTransport restricts requests to a particular host.
type ScopedTransport struct {
	Host string
	http.RoundTripper
}

// RoundTrip forces the request to stick to the given host, so redirects can't
// send us elsewhere. Helpful to ensuring credentials don't leak to other
// domains.
func (t ScopedTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r.URL.Scheme = "https"
	r.URL.Host = t.Host
	return t.RoundTripper.RoundTrip(r)
}

// HeaderTransport adds a header to all requests. Best used with a
// scopedTransport.
type HeaderTransport struct {
	Key   string
	Value string
	http.RoundTripper
}

// RoundTrip always sets the header on the request.
func (t *HeaderTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r.Header.Add(t.Key, t.Value)
	return t.RoundTripper.RoundTrip(r)
}

// errorProxyTransport returns a non-nil statusErr for all response codes 400
// and above so we can return a response with the same code.
type errorProxyTransport struct {
	http.RoundTripper
}

// RoundTrip wraps upstream 4XX and 5XX errors such that they are returned
// directly to the client.
func (t errorProxyTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := t.RoundTripper.RoundTrip(r)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 400 {
		_ = resp.Body.Close()
		return nil, statusErr(resp.StatusCode)
	}
	return resp, nil
}

// challengeRetryTransport retries GraphQL POSTs that the upstream WAF
// challenges. The challenge rules inspect the request body, so the same query
// sent as a GET, with the query in the URL, slips through. The retry is
// attempted once; if it fails too, the original response is returned.
type challengeRetryTransport struct {
	http.RoundTripper
}

// RoundTrip retries challenged POSTs as GETs.
func (t challengeRetryTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Method != http.MethodPost {
		return t.RoundTripper.RoundTrip(r)
	}

	// Buffer the body: the first attempt needs it again, and the GET rebuild
	// reads it afterwards.
	body, err := io.ReadAll(r.Body)
	r.Body.Close()
	if err != nil {
		return nil, err
	}
	r.Body = io.NopCloser(bytes.NewReader(body))

	resp, err := t.RoundTripper.RoundTrip(r)
	if err != nil {
		return nil, err
	}
	challenged, err := wafChallenged(resp)
	if err != nil || !challenged {
		return resp, err
	}

	get, err := getFromPost(r, body)
	if err != nil {
		return challengeResponse(r), nil
	}
	getResp, err := t.RoundTripper.RoundTrip(get)
	if err != nil {
		return challengeResponse(r), nil
	}
	if challenged, err := wafChallenged(getResp); err != nil || challenged || getResp.StatusCode >= 400 {
		// The GET didn't help either. Report every challenge shape as a 403
		// so callers see one signal.
		if err == nil && !challenged {
			_ = getResp.Body.Close()
		}
		return challengeResponse(r), nil
	}
	return getResp, nil
}

// wafChallenged reports whether resp is a WAF challenge: a 403, or a 202
// whose body is the WAF's error JSON (a 202 is otherwise a valid success
// status). A challenged response's body is closed; any other response is
// returned readable.
func wafChallenged(resp *http.Response) (bool, error) {
	switch resp.StatusCode {
	case http.StatusForbidden:
		_ = resp.Body.Close()
		return true, nil
	case http.StatusAccepted:
		b, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			return false, err
		}
		if bytes.Contains(b, []byte("WAFForbidden")) {
			return true, nil
		}
		resp.Body = io.NopCloser(bytes.NewReader(b))
		return false, nil
	default:
		return false, nil
	}
}

// challengeResponse is the synthetic 403 returned when a challenge could not
// be solved.
func challengeResponse(r *http.Request) *http.Response {
	return &http.Response{
		Status:     "403 Forbidden",
		StatusCode: http.StatusForbidden,
		Proto:      "HTTP/1.1",
		ProtoMajor: 1,
		ProtoMinor: 1,
		Header:     http.Header{},
		Body:       http.NoBody,
		Request:    r,
	}
}

// getFromPost rebuilds a GraphQL POST as an equivalent GET, moving the query
// into the URL.
func getFromPost(r *http.Request, body []byte) (*http.Request, error) {
	var payload struct {
		Query         string         `json:"query"`
		Variables     map[string]any `json:"variables"`
		OperationName string         `json:"operationName"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, err
	}

	q := url.Values{}
	q.Set("query", compactQuery(payload.Query))
	if payload.OperationName != "" {
		q.Set("operationName", payload.OperationName)
	}
	if len(payload.Variables) > 0 {
		v, err := json.Marshal(payload.Variables)
		if err != nil {
			return nil, err
		}
		q.Set("variables", string(v))
	}

	getURL := *r.URL
	getURL.RawQuery = q.Encode()

	get := r.Clone(r.Context())
	get.Method = http.MethodGet
	get.URL = &getURL
	get.Body = nil
	get.ContentLength = 0
	get.Header.Del("Content-Type")
	return get, nil
}

// compactQuery collapses runs of whitespace outside string literals to a
// single space and drops comments, so the query fits in a GET URL: the WAF
// enforces a length limit on the URL, and GraphQL ignores whitespace and
// comments outside literals.
func compactQuery(q string) string {
	var b strings.Builder
	b.Grow(len(q))
	inQuote, escaped, comment, space := false, false, false, false
	for i := range len(q) {
		c := q[i]
		switch {
		case comment:
			// A comment runs to the end of the line and acts as whitespace.
			if c == '\n' || c == '\r' {
				comment = false
				space = true
			}
		case inQuote:
			b.WriteByte(c)
			switch {
			case escaped:
				escaped = false
			case c == '\\':
				escaped = true
			case c == '"':
				inQuote = false
			}
		case c == '"':
			inQuote = true
			space = false
			b.WriteByte(c)
		case c == '#':
			comment = true
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			space = true
		default:
			if space && b.Len() > 0 {
				b.WriteByte(' ')
			}
			space = false
			b.WriteByte(c)
		}
	}
	return b.String()
}

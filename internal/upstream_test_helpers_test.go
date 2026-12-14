package internal

import (
	"io"
	"net/http"
	"strings"
)

// _testUpstreamHost stands in for the configured upstream host. Unit tests
// never reach it: ScopedTransport only rewrites request URLs to it.
const _testUpstreamHost = "upstream.test"

// newTestUpstream returns an upstream client wired like NewUpstream's host
// scoping, with rt answering every request.
func newTestUpstream(rt http.RoundTripper) *http.Client {
	return &http.Client{Transport: ScopedTransport{Host: _testUpstreamHost, RoundTripper: rt}}
}

// stubResponse answers r with the given status and body.
func stubResponse(r *http.Request, status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Status:     http.StatusText(status),
		Header:     http.Header{},
		Body:       io.NopCloser(strings.NewReader(body)),
		Request:    r,
	}
}

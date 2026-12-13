package internal

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Khan/genqlient/graphql"
	"github.com/blampe/rreading-glasses/gr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestChallengeRetryTransport(t *testing.T) {
	const payload = `{"query":"query Q($id: Int!) { getBookByLegacyId(legacyId: $id) { id } }","variables":{"id":1},"operationName":"Q"}`

	// newClient wires the transports the same way NewGRGQL does and returns a
	// client plus the test server's URL.
	newClient := func(t *testing.T, handler http.HandlerFunc) (*http.Client, string) {
		t.Helper()
		srv := httptest.NewServer(handler)
		t.Cleanup(srv.Close)
		client := &http.Client{Transport: &HeaderTransport{
			Key:   "X-Api-Key",
			Value: "test-key",
			RoundTripper: errorProxyTransport{
				RoundTripper: challengeRetryTransport{
					RoundTripper: http.DefaultTransport,
				},
			},
		}}
		return client, srv.URL
	}

	post := func(t *testing.T, client *http.Client, url string) (*http.Response, error) {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(payload))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		return client.Do(req)
	}

	t.Run("403 retries as GET", func(t *testing.T) {
		var methods []string
		var gotQuery, gotVariables, gotOperation, gotKey string
		client, url := newClient(t, func(w http.ResponseWriter, r *http.Request) {
			methods = append(methods, r.Method)
			if r.Method == http.MethodGet {
				q := r.URL.Query()
				gotQuery = q.Get("query")
				gotVariables = q.Get("variables")
				gotOperation = q.Get("operationName")
				gotKey = r.Header.Get("X-Api-Key")
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"data":{"ok":true}}`)
				return
			}
			w.WriteHeader(http.StatusForbidden)
		})

		resp, err := post(t, client, url)
		require.NoError(t, err)
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)

		assert.Equal(t, http.StatusOK, resp.StatusCode)
		assert.JSONEq(t, `{"data":{"ok":true}}`, string(body))
		assert.Equal(t, []string{http.MethodPost, http.MethodGet}, methods)
		assert.Equal(t, "query Q($id: Int!) { getBookByLegacyId(legacyId: $id) { id } }", gotQuery)
		assert.JSONEq(t, `{"id":1}`, gotVariables)
		assert.Equal(t, "Q", gotOperation)
		assert.Equal(t, "test-key", gotKey)
	})

	t.Run("202 WAF challenge retries as GET", func(t *testing.T) {
		var methods []string
		client, url := newClient(t, func(w http.ResponseWriter, r *http.Request) {
			methods = append(methods, r.Method)
			if r.Method == http.MethodGet {
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"data":{"ok":true}}`)
				return
			}
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, `{"errors":[{"errorType":"WAFForbiddenException","message":"403 Forbidden"}]}`)
		})

		resp, err := post(t, client, url)
		require.NoError(t, err)
		defer resp.Body.Close()

		assert.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Equal(t, []string{http.MethodPost, http.MethodGet}, methods)
	})

	t.Run("202 without a WAF body passes through", func(t *testing.T) {
		var methods []string
		client, url := newClient(t, func(w http.ResponseWriter, r *http.Request) {
			methods = append(methods, r.Method)
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, `{"data":null}`)
		})

		resp, err := post(t, client, url)
		require.NoError(t, err)
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)

		assert.Equal(t, http.StatusAccepted, resp.StatusCode)
		assert.JSONEq(t, `{"data":null}`, string(body))
		assert.Equal(t, []string{http.MethodPost}, methods)
	})

	t.Run("failed retry returns the original response", func(t *testing.T) {
		var methods []string
		client, url := newClient(t, func(w http.ResponseWriter, r *http.Request) {
			methods = append(methods, r.Method)
			if r.Method == http.MethodGet {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusForbidden)
		})

		_, err := post(t, client, url)
		var s statusErr
		require.ErrorAs(t, err, &s)
		assert.Equal(t, http.StatusForbidden, s.Status())
		assert.Equal(t, []string{http.MethodPost, http.MethodGet}, methods)
	})

	t.Run("202 challenge with a failed GET reports a 403", func(t *testing.T) {
		var methods []string
		client, url := newClient(t, func(w http.ResponseWriter, r *http.Request) {
			methods = append(methods, r.Method)
			if r.Method == http.MethodGet {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, `{"errors":[{"errorType":"WAFForbiddenException","message":"403 Forbidden"}]}`)
		})

		_, err := post(t, client, url)
		var s statusErr
		require.ErrorAs(t, err, &s)
		assert.Equal(t, http.StatusForbidden, s.Status())
		assert.Equal(t, []string{http.MethodPost, http.MethodGet}, methods)
	})

	t.Run("non-POST passes through", func(t *testing.T) {
		var methods []string
		client, url := newClient(t, func(w http.ResponseWriter, r *http.Request) {
			methods = append(methods, r.Method)
			w.WriteHeader(http.StatusForbidden)
		})

		req, err := http.NewRequest(http.MethodGet, url, nil)
		require.NoError(t, err)
		_, err = client.Do(req)
		var s statusErr
		require.ErrorAs(t, err, &s)
		assert.Equal(t, http.StatusForbidden, s.Status())
		assert.Equal(t, []string{http.MethodGet}, methods)
	})
}

// closeCounter records whether a response body was closed.
type closeCounter struct {
	io.Reader
	closed *atomic.Int32
}

func (c closeCounter) Close() error {
	c.closed.Add(1)
	return nil
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestChallengeRetryTransportClosesBodies(t *testing.T) {
	t.Parallel()

	for _, postStatus := range []int{http.StatusForbidden, http.StatusAccepted} {
		t.Run(fmt.Sprint(postStatus), func(t *testing.T) {
			t.Parallel()
			var opened, closed atomic.Int32
			body := func(s string) io.ReadCloser {
				opened.Add(1)
				return closeCounter{Reader: strings.NewReader(s), closed: &closed}
			}
			rt := challengeRetryTransport{RoundTripper: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.Method == http.MethodGet {
					return &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{}, Body: body(""), Request: r}, nil
				}
				return &http.Response{StatusCode: postStatus, Header: http.Header{}, Body: body(`{"errors":[{"errorType":"WAFForbiddenException"}]}`), Request: r}, nil
			})}

			req, err := http.NewRequest(http.MethodPost, "https://example.com/graphql", strings.NewReader(`{"query":"query { f }"}`))
			require.NoError(t, err)
			resp, err := rt.RoundTrip(req)
			require.NoError(t, err)
			assert.Equal(t, http.StatusForbidden, resp.StatusCode)
			assert.Equal(t, int32(2), opened.Load())
			assert.Equal(t, opened.Load(), closed.Load(), "every upstream body is closed")
		})
	}
}

// TestBatchSplitOnChallenge drives the real genqlient client through the
// Goodreads transports. The merged POST is challenged and the merged GET is
// too long, so the batch must split into one GET per subscriber.
func TestBatchSplitOnChallenge(t *testing.T) {
	t.Parallel()

	const query = `query Q($id: Int!) { getBookByLegacyId(legacyId: $id) { id } }`

	for _, postStatus := range []int{http.StatusAccepted, http.StatusForbidden} {
		t.Run(fmt.Sprint(postStatus), func(t *testing.T) {
			t.Parallel()

			var mu sync.Mutex
			maxMerged := 0
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					b, _ := io.ReadAll(r.Body)
					mu.Lock()
					maxMerged = max(maxMerged, strings.Count(string(b), "getBookByLegacyId("))
					mu.Unlock()
					w.WriteHeader(postStatus)
					if postStatus == http.StatusAccepted {
						_, _ = io.WriteString(w, `{"errors":[{"errorType":"WAFForbiddenException","message":"403 Forbidden"}]}`)
					}
					return
				}
				q := r.URL.Query()
				// Stand-in for the WAF's URL length rule: merged GETs fail.
				if strings.Count(q.Get("query"), "getBookByLegacyId(") > 1 {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				var vars map[string]int
				_ = json.Unmarshal([]byte(q.Get("variables")), &vars)
				id := 0
				for _, v := range vars {
					id = v
				}
				w.Header().Set("Content-Type", "application/json")
				if id == 404 {
					_, _ = io.WriteString(w, `{"data":{"getBookByLegacyId":null},"errors":[{"message":"Request failed with status code 404","path":["getBookByLegacyId"]}]}`)
					return
				}
				_, _ = fmt.Fprintf(w, `{"data":{"getBookByLegacyId":{"id":"%d"}}}`, id)
			}))
			t.Cleanup(srv.Close)

			wrapped := graphql.NewClient(srv.URL, &http.Client{Transport: errorProxyTransport{
				RoundTripper: challengeRetryTransport{RoundTripper: http.DefaultTransport},
			}})
			c, err := newBatchedGraphQLClient(wrapped, 200*time.Millisecond, 6, nil)
			require.NoError(t, err)

			ids := []int{1, 2, 404}
			got := make([]string, len(ids))
			errs := make([]error, len(ids))
			var wg sync.WaitGroup
			for i, id := range ids {
				wg.Go(func() {
					var out struct {
						Book *struct {
							ID string `json:"id"`
						} `json:"getBookByLegacyId"`
					}
					errs[i] = c.MakeRequest(t.Context(), &graphql.Request{
						Query:     query,
						Variables: map[string]any{"id": id},
						OpName:    "Q",
					}, &graphql.Response{Data: &out})
					if out.Book != nil {
						got[i] = out.Book.ID
					}
				})
			}
			wg.Wait()

			assert.Equal(t, len(ids), maxMerged, "all queries were merged into one batch")
			require.NoError(t, errs[0])
			require.NoError(t, errs[1])
			assert.Equal(t, []string{"1", "2", ""}, got)
			var s statusErr
			require.ErrorAs(t, errs[2], &s)
			assert.Equal(t, http.StatusNotFound, s.Status())
		})
	}
}

func TestIsWAFChallenge(t *testing.T) {
	t.Parallel()

	assert.True(t, isWAFChallenge(fmt.Errorf("wrapped: %w", statusErr(http.StatusForbidden))))
	assert.False(t, isWAFChallenge(statusErr(http.StatusNotFound)))
	assert.False(t, isWAFChallenge(&graphql.HTTPError{StatusCode: http.StatusAccepted}))
	assert.False(t, isWAFChallenge(nil))
}

func TestCompactQuery(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "query { f }", compactQuery("query  {\n\tf  }"))
	assert.Equal(t, `query {f(a:"x  y")}`, compactQuery(`query {f(a:"x  y")}`))
	assert.Equal(t, "a b c", compactQuery("a\tb\nc"))
	// An escaped quote does not end the string.
	assert.Equal(t, `{f(a:"x \"  y") g}`, compactQuery("{f(a:\"x \\\"  y\")  g}"))
	// Comments are dropped, and do not swallow the rest of the query.
	assert.Equal(t, "query { a b }", compactQuery("query { a # \"note\"\n  b }"))
	// A # inside a string is not a comment.
	assert.Equal(t, `{f(a:"#x") g}`, compactQuery("{f(a:\"#x\")\n g}"))
}

// TestGetURLsFitWAFLimit guards the split fallback: each generated operation,
// sent alone as a compacted GET, must stay under the WAF's ~1024-character
// URL limit.
func TestGetURLsFitWAFLimit(t *testing.T) {
	t.Parallel()

	const host = "https://kxbwmqov6jgg3daaamb744ycu4.appsync-api.us-east-1.amazonaws.com/graphql"
	for name, op := range map[string]string{
		"GetAuthorWorks": gr.GetAuthorWorks_Operation,
		"GetBook":        gr.GetBook_Operation,
		"GetEditions":    gr.GetEditions_Operation,
		"GetRecommended": gr.GetRecommended_Operation,
		"Search":         gr.Search_Operation,
	} {
		body, err := json.Marshal(map[string]any{
			"query":         op,
			"operationName": name,
			"variables":     map[string]any{"legacyId": 394535},
		})
		require.NoError(t, err)
		req, err := http.NewRequest(http.MethodPost, host, strings.NewReader(string(body)))
		require.NoError(t, err)
		get, err := getFromPost(req, body)
		require.NoError(t, err)
		assert.Less(t, len(get.URL.String()), 1024, name)
	}
}

// TestGRClientRouting checks that the legacy book lookup skips the batch and
// goes out as one compacted GET, while other queries batch as POSTs.
func TestGRClientRouting(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	var seen []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Method == http.MethodGet {
			q := r.URL.Query().Get("query")
			seen = append(seen, "GET "+r.URL.Query().Get("operationName"))
			assert.NotContains(t, q, "\n", "the GET query is compacted")
			assert.Less(t, len(r.URL.RequestURI()), 1024)
		} else {
			b, _ := io.ReadAll(r.Body)
			seen = append(seen, "POST")
			assert.NotContains(t, string(b), "getBookByLegacyId")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"data":{}}`)
	}))
	t.Cleanup(srv.Close)

	c, err := NewGRGQL(t.Context(), "key", srv.URL, 10*time.Millisecond, 6, nil)
	require.NoError(t, err)

	_, err = gr.GetBook(t.Context(), c, 394535)
	require.NoError(t, err)
	// The fake server doesn't answer the batch's alias, so only the routing
	// matters here.
	_, _ = gr.GetBookByKCA(t.Context(), c, "kca://book/amzn1.gr.book.v1.x")

	assert.Equal(t, []string{"GET GetBook", "POST"}, seen)
}

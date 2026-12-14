package internal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/Khan/genqlient/graphql"
	"github.com/blampe/rreading-glasses/gr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vektah/gqlparser/v2/gqlerror"
)

// bookInvalidErr is what the batching client returns for a book GR no longer
// serves: the GraphQL error joined with a synthetic 502.
var bookInvalidErr = errors.Join(&gqlerror.Error{Message: "getBookByLegacyId " + _grBookInvalid}, statusErr(502))

func TestGRGetBookInvalidIsNotFound(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name     string
		err      error
		notFound bool
	}{
		{name: "book is invalid", err: bookInvalidErr, notFound: true},
		{name: "other GraphQL error", err: errors.Join(&gqlerror.Error{Message: "Internal Server Error"}, statusErr(502))},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			gql := gqlFunc(func(context.Context, *graphql.Request, *graphql.Response) error { return tt.err })
			g, err := NewGRGetter(newMemoryCache(), gql, nil, "")
			require.NoError(t, err)

			_, _, _, err = g.GetBook(t.Context(), 100, nil)

			require.Error(t, err)
			assert.Equal(t, tt.notFound, errors.Is(err, errNotFound))
		})
	}
}

// staleWorkGetter caches an expired work 7 whose best book is 100. GR says
// book 100 is invalid and serves book 200. The work's best_book endpoint
// answers bestBook.
func staleWorkGetter(t *testing.T, bestBook int64) (*GRGetter, *[]int64, *int) {
	t.Helper()
	var asked []int64
	gql := gqlFunc(func(_ context.Context, req *graphql.Request, resp *graphql.Response) error {
		id := req.Variables.(interface{ GetLegacyId() int64 }).GetLegacyId()
		asked = append(asked, id)
		if id != 200 {
			return bookInvalidErr
		}
		resp.Data.(*gr.GetBookResponse).GetBookByLegacyId = gr.GetBookGetBookByLegacyIdBook{BookWithWork: gr.BookWithWork{
			BookInfo: gr.BookInfo{LegacyId: 200, Title: "New best"},
			Work:     gr.BookWithWorkWork{LegacyId: 7, BestBook: gr.BookWithWorkWorkBestBook{LegacyId: 200}},
		}}
		return nil
	})
	bestBookCalls := 0
	upstream := newTestUpstream(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		bestBookCalls++
		assert.Equal(t, "/work/best_book/7", r.URL.Path)
		body := fmt.Sprintf(`<GoodreadsResponse><best_book><id>%d</id></best_book></GoodreadsResponse>`, bestBook)
		return stubResponse(r, http.StatusOK, body), nil
	}))

	stale, err := json.Marshal(workResource{ForeignID: 7, BestBookID: 100})
	require.NoError(t, err)
	store := expiredEntryCache{cache: newMemoryCache(), key: WorkKey(7), value: stale}

	g, err := NewGRGetter(store, gql, upstream, "")
	require.NoError(t, err)
	return g, &asked, &bestBookCalls
}

// expiredEntryCache serves one key as present but expired. The memory cache
// deletes expired entries, so it cannot hold one by itself.
type expiredEntryCache struct {
	cache[[]byte]
	key   string
	value []byte
}

func (c expiredEntryCache) GetWithTTL(ctx context.Context, key string) ([]byte, time.Duration, bool) {
	if key == c.key {
		return c.value, 0, true
	}
	return c.cache.GetWithTTL(ctx, key)
}

func TestGRGetWorkReplacesGoneBestBook(t *testing.T) {
	t.Parallel()
	g, asked, bestBookCalls := staleWorkGetter(t, 200)

	out, _, err := g.GetWork(t.Context(), 7, nil)

	require.NoError(t, err)
	var w workResource
	require.NoError(t, json.Unmarshal(out, &w))
	assert.Equal(t, int64(200), w.BestBookID)
	assert.Equal(t, []int64{100, 200}, *asked)
	assert.Equal(t, 1, *bestBookCalls)
}

func TestGRGetWorkGoneWhenBestBookUnchanged(t *testing.T) {
	t.Parallel()
	g, asked, bestBookCalls := staleWorkGetter(t, 100)

	_, _, err := g.GetWork(t.Context(), 7, nil)

	require.ErrorIs(t, err, errNotFound)
	assert.Equal(t, []int64{100}, *asked, "the gone book is not fetched twice")
	assert.Equal(t, 1, *bestBookCalls)
}

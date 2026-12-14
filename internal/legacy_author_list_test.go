package internal

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Khan/genqlient/graphql"
	"github.com/blampe/rreading-glasses/gr"
	"github.com/blampe/rreading-glasses/hardcover"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vektah/gqlparser/v2/gqlerror"
	"go.uber.org/mock/gomock"
)

// listRow is one <book> of a legacy author list fixture.
type listRow struct {
	bookID, ratings, authorID int64
	role, workURI             string
}

// legacyListXML renders an author list page in the deprecated API's shape.
func legacyListXML(start, total int, rows ...listRow) string {
	var b strings.Builder
	fmt.Fprintf(&b, `<?xml version="1.0" encoding="UTF-8"?><GoodreadsResponse><Request><method>author_list</method></Request><author><id>42</id><name>A</name><link><![CDATA[https://example.com/a]]></link>`)
	fmt.Fprintf(&b, `<books start="%d" end="%d" total="%d">`, start, start+len(rows)-1, total)
	for _, r := range rows {
		fmt.Fprintf(&b, `<book><id type="integer">%d</id><title>T &amp; U</title><ratings_count type="integer">%d</ratings_count>`, r.bookID, r.ratings)
		fmt.Fprintf(&b, `<authors><author><id>%d</id><name>X</name><role>%s</role><uri>kca://author/x</uri></author><author><id>7</id><role>Translator</role></author></authors>`, r.authorID, r.role)
		fmt.Fprintf(&b, `<work><id>%d</id><uri>%s</uri></work></book>`, r.bookID*10, r.workURI)
	}
	b.WriteString(`</books></author></GoodreadsResponse>`)
	return b.String()
}

func TestParseLegacyAuthorList(t *testing.T) {
	t.Parallel()

	page := legacyListXML(501, 900, listRow{bookID: 9, ratings: 120, authorID: 42, workURI: "kca://work/9"})
	for name, body := range map[string]string{
		"rooted": page,
		// A Byparr replay has no root and trailing content.
		"byparr replay": strings.TrimPrefix(strings.TrimSuffix(page, `</GoodreadsResponse>`), `<?xml version="1.0" encoding="UTF-8"?><GoodreadsResponse>`) + "\n<div>unclosed",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			l, found, err := parseLegacyAuthorList([]byte(body))
			require.NoError(t, err)
			require.True(t, found)
			assert.Equal(t, 501, l.Books.Start)
			assert.Equal(t, 501, l.Books.End)
			assert.Equal(t, 900, l.Books.Total)
			require.Len(t, l.Books.Book, 1)
			row := l.Books.Book[0]
			assert.Equal(t, int64(9), row.ID)
			require.NotNil(t, row.RatingsCount)
			assert.Equal(t, int64(120), *row.RatingsCount)
			assert.Equal(t, "kca://work/9", row.Work.URI)
			require.Len(t, row.Authors, 2)
			assert.Equal(t, int64(42), row.Authors[0].ID)
			assert.Empty(t, row.Authors[0].Role)
			assert.Equal(t, "Translator", row.Authors[1].Role)
		})
	}
}

// tailGetter returns a getter whose GraphQL serves one entry (book 8, work
// kca://work/8) and then the cursor limit, and whose legacy author list
// serves pages from the map. Missing pages answer HTTP 500.
func tailGetter(t *testing.T, pages map[string]string) (*GRGetter, *[]string) {
	t.Helper()
	pause := _legacyListPause
	_legacyListPause = 0
	t.Cleanup(func() { _legacyListPause = pause })

	gql := hardcover.NewMockgql(gomock.NewController(t))
	gql.EXPECT().MakeRequest(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *graphql.Request, res *graphql.Response) error {
			vars := req.Variables.(interface{ GetPagination() gr.PaginationInput })
			if vars.GetPagination().After == "" {
				p := grWorksPage(8, "eyJuZXh0X3BhZ2UiOjI2fQ")
				p.Edges[0].Node.Id = "kca://work/8"
				res.Data.(*gr.GetAuthorWorksResponse).GetWorksByContributor = p
				return nil
			}
			return errors.Join(&gqlerror.Error{Message: _grCursorLimit}, statusErr(502))
		}).Times(2)

	var requested []string
	upstream := newTestUpstream(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		page := r.URL.Query().Get("page")
		requested = append(requested, page)
		assert.Equal(t, "/author/list/42", r.URL.Path)
		assert.Equal(t, "xml", r.URL.Query().Get("format"))
		if body, ok := pages[page]; ok {
			return stubResponse(r, http.StatusOK, body), nil
		}
		return stubResponse(r, http.StatusInternalServerError, ""), nil
	}))
	g, err := NewGRGetter(newMemoryCache(), gql, upstream, "")
	require.NoError(t, err)
	return g, &requested
}

func collectAuthorBooks(t *testing.T, g *GRGetter) ([]int64, error) {
	t.Helper()
	var ids []int64
	for id, err := range g.authorBookIDs(t.Context(), 42, "kca://author/test") {
		if err != nil {
			return ids, err
		}
		ids = append(ids, id)
	}
	return ids, nil
}

func TestLegacyAuthorTailCompletesCatalogue(t *testing.T) {
	g, requested := tailGetter(t, map[string]string{
		"1": legacyListXML(1, 7,
			listRow{bookID: 8, ratings: 900, authorID: 42, workURI: "kca://work/8"},         // GraphQL already served entry 1.
			listRow{bookID: 9, ratings: 500, authorID: 42, workURI: "kca://work/9"},         // New.
			listRow{bookID: 10, ratings: 400, authorID: 99, workURI: "kca://work/10"},       // Someone else's book.
			listRow{bookID: 11, ratings: 300, authorID: 42, role: "Editor"},                 // Not authored.
			listRow{bookID: 12, ratings: 200, authorID: 42, workURI: "kca://work/8"},        // Same work as GraphQL's.
			listRow{bookID: 9, ratings: 100, authorID: 42, workURI: "kca://work/9"},         // Duplicate row.
			listRow{bookID: 13, ratings: _legacyListRatingFloor, authorID: 42, workURI: ""}, // At the floor, no KCA.
		),
	})

	ids, err := collectAuthorBooks(t, g)

	require.NoError(t, err, "reaching the end of the list is a complete catalogue")
	assert.Equal(t, []int64{8, 9, 13}, ids)
	assert.Equal(t, []string{"1"}, *requested)
}

func TestLegacyAuthorTailStartsAfterGraphQLWindow(t *testing.T) {
	g, requested := tailGetter(t, map[string]string{
		"1": legacyListXML(1, 101, listRow{bookID: 8, ratings: 900, authorID: 42}),
		"2": legacyListXML(101, 101, listRow{bookID: 30, ratings: 50, authorID: 42}),
	})
	// A full GraphQL window of 500 entries continues at entry 501.
	assert.Equal(t, 6, 500/_legacyListPageSize+1)

	ids, err := collectAuthorBooks(t, g)

	require.NoError(t, err)
	assert.Equal(t, []int64{8, 30}, ids)
	assert.Equal(t, []string{"1", "2"}, *requested)
}

func TestLegacyAuthorTailStopsAtRatingFloor(t *testing.T) {
	g, requested := tailGetter(t, map[string]string{
		"1": legacyListXML(1, 300,
			listRow{bookID: 8, ratings: 900, authorID: 42},
			listRow{bookID: 9, ratings: 50, authorID: 42},
			listRow{bookID: 10, ratings: _legacyListRatingFloor - 1, authorID: 42},
			listRow{bookID: 11, ratings: 0, authorID: 42},
		),
	})

	ids, err := collectAuthorBooks(t, g)

	assert.Equal(t, []int64{8, 9}, ids)
	require.ErrorIs(t, err, errCatalogTruncated)
	assert.Equal(t, truncatedRatingFloor, truncationReason(err))
	assert.Equal(t, []string{"1"}, *requested)
}

func TestLegacyAuthorTailStopsAtPageCap(t *testing.T) {
	maxPages := _legacyListMaxPages
	_legacyListMaxPages = 1
	t.Cleanup(func() { _legacyListMaxPages = maxPages })
	g, requested := tailGetter(t, map[string]string{
		"1": legacyListXML(1, 300, listRow{bookID: 8, ratings: 900, authorID: 42}, listRow{bookID: 9, ratings: 50, authorID: 42}),
	})

	ids, err := collectAuthorBooks(t, g)

	assert.Equal(t, []int64{8, 9}, ids)
	require.ErrorIs(t, err, errCatalogTruncated)
	assert.Equal(t, truncatedLegacyPages, truncationReason(err))
	assert.Equal(t, []string{"1"}, *requested)
}

func TestLegacyAuthorTailFailureKeepsPageLimit(t *testing.T) {
	for name, pages := range map[string]map[string]string{
		"upstream error":   {},
		"no author":        {"1": `<GoodreadsResponse><Request/></GoodreadsResponse>`},
		"no total":         {"1": `<GoodreadsResponse><author><books></books></author></GoodreadsResponse>`},
		"challenge page":   {"1": `<html><body>Please verify you are human</body></html>`},
		"later page fails": {"1": legacyListXML(1, 300, listRow{bookID: 8, ratings: 900, authorID: 42}, listRow{bookID: 9, ratings: 50, authorID: 42})},
	} {
		t.Run(name, func(t *testing.T) {
			g, _ := tailGetter(t, pages)

			_, err := collectAuthorBooks(t, g)

			require.ErrorIs(t, err, errCatalogTruncated, "a failed tail never reads as complete")
			assert.Equal(t, truncatedPageLimit, truncationReason(err))
		})
	}
}

func TestLegacyAuthorTailStopsOnCancel(t *testing.T) {
	pause := _legacyListPause
	g, _ := tailGetter(t, map[string]string{
		"1": legacyListXML(1, 300, listRow{bookID: 8, ratings: 900, authorID: 42}),
	})
	_legacyListPause = time.Hour
	t.Cleanup(func() { _legacyListPause = pause })
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var last error
	for _, err := range g.authorBookIDs(ctx, 42, "kca://author/test") {
		if err != nil {
			last = err
			break
		}
		cancel() // Cancel during the pause before page 2.
	}

	require.ErrorIs(t, last, context.Canceled)
	assert.NotErrorIs(t, last, errCatalogTruncated, "a cancelled refresh stays retryable")
}

func TestRefreshRecordsTruncationReason(t *testing.T) {
	c, store, get := newTruncationTestController(t)
	get.EXPECT().GetAuthorBooks(gomock.Any(), int64(42)).Return(func(yield func(int64, error) bool) {
		if yield(8, nil) {
			yield(0, truncationErr{reason: truncatedRatingFloor})
		}
	})

	require.NoError(t, c.refreshAuthor(t.Context(), 42, nil))

	assert.Equal(t, 1, authorWorkCount(t, store, 42))
	assert.Equal(t, catalogTruncated, c.AuthorCatalogStatus(t.Context(), 42))
	b, _ := store.Get(t.Context(), truncatedAuthorKey(42))
	assert.Equal(t, truncatedRatingFloor, string(b))
}

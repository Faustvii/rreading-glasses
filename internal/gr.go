package internal

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"iter"
	"maps"
	"math"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/Khan/genqlient/graphql"
	"github.com/blampe/isbn"
	"github.com/blampe/rreading-glasses/gr"
	"github.com/bytedance/sonic"
	"github.com/microcosm-cc/bluemonday"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/net/html"
)

var _stripTags = bluemonday.StrictPolicy()

// GRGetter fetches information from a GR upstream.
type GRGetter struct {
	cache    cache[[]byte]
	gql      graphql.Client
	upstream *http.Client
	byparr   *byparrClient
}

var _ getter = (*GRGetter)(nil)

// _grkey key has been public for years.
// https://github.com/search?q=whFzJP3Ud0gZsAdyXxSr7T&type=code
var _grkey = "T7rSxXydAsZg0dU3PJzFhw"

// NewGRGetter creates a new Getter backed by G——R——. The byparr URL is
// optional; when set, WAF challenges on the deprecated API are solved with a
// headless browser. Normal operation doesn't need it: most traffic never
// touches the deprecated API at all.
func NewGRGetter(cache cache[[]byte], gql graphql.Client, upstream *http.Client, byparrURL string) (*GRGetter, error) {
	g := &GRGetter{
		cache:    cache,
		gql:      gql,
		upstream: upstream,
	}
	if byparrURL != "" {
		g.byparr = &byparrClient{
			url:    strings.TrimRight(byparrURL, "/"),
			client: &http.Client{Timeout: 45 * time.Second},
			sem:    make(chan struct{}, 2),
		}
	}
	return g, nil
}

// byparrClient solves the upstream's AWS WAF challenge with a headless
// browser. It is optional: without it, challenged requests surface as errors
// instead.
type byparrClient struct {
	url    string
	client *http.Client
	sem    chan struct{} // sem bounds concurrent solves; each one runs a browser.
}

// byparrRequest is the Byparr (FlareSolverr-compatible) request body.
type byparrRequest struct {
	Cmd        string `json:"cmd"`
	URL        string `json:"url"`
	MaxTimeout int    `json:"maxTimeout,omitempty"`
}

// byparrResponse is the Byparr response body.
type byparrResponse struct {
	Status   string `json:"status"`
	Message  string `json:"message,omitempty"`
	Solution struct {
		Status   int    `json:"status"`
		Response string `json:"response"`
	} `json:"solution"`
}

// fetch asks Byparr to load url in a real browser and returns the body.
func (b *byparrClient) fetch(ctx context.Context, url string) ([]byte, error) {
	body, err := json.Marshal(byparrRequest{
		Cmd:        "request.get",
		URL:        url,
		MaxTimeout: 30_000,
	})
	if err != nil {
		return nil, fmt.Errorf("encoding request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.url+"/v1", bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("creating request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	select {
	case b.sem <- struct{}{}:
		defer func() { <-b.sem }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	resp, err := b.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("calling byparr: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("byparr returned %s", resp.Status)
	}

	var out byparrResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("parsing byparr response: %w", err)
	}
	if out.Status != "ok" {
		return nil, fmt.Errorf("byparr: %s", out.Message)
	}
	// The browser can itself be refused, e.g. a 403 for an overlong URL; its
	// error page is not a solution.
	if out.Solution.Status != 0 && out.Solution.Status != http.StatusOK {
		return nil, fmt.Errorf("byparr: upstream returned %d", out.Solution.Status)
	}
	if out.Solution.Response == "" {
		return nil, errors.New("byparr returned an empty solution")
	}

	return []byte(out.Solution.Response), nil
}

// legacyGet does a GET against the deprecated REST API. That API sits behind
// an AWS WAF challenge which intermittently answers with a 202 and an empty
// body, or a 403; when that happens and a Byparr instance is configured, the
// request is replayed through it.
func (g *GRGetter) legacyGet(ctx context.Context, path string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", path, nil)
	if err != nil {
		return nil, fmt.Errorf("creating request: %w", err)
	}

	// The scoped upstream transport rewrites the request's relative path into
	// an absolute URL on the way out, which is what Byparr needs to replay it.
	resp, err := g.upstream.Do(req)
	if err != nil {
		// errorProxyTransport reports the WAF's 403 as an error.
		var s statusErr
		if errors.As(err, &s) && s.Status() == http.StatusForbidden {
			return g.replay(ctx, req.URL.String(), "403 Forbidden")
		}
		return nil, fmt.Errorf("doing upstream: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("reading upstream: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		target := ""
		if resp.Request != nil && resp.Request.URL != nil {
			target = resp.Request.URL.String()
		}
		return g.replay(ctx, target, resp.Status)
	}

	return body, nil
}

// replay fetches a challenged upstream URL through Byparr, if configured.
func (g *GRGetter) replay(ctx context.Context, target, status string) ([]byte, error) {
	if g.byparr == nil {
		return nil, fmt.Errorf("upstream returned %s; configure BYPARR_URL to solve the challenge", status)
	}
	if !strings.HasPrefix(target, "https://") {
		return nil, fmt.Errorf("upstream returned %s with no absolute URL to replay", status)
	}
	Log(ctx).Debug("upstream challenged, replaying via byparr", "status", status)
	return g.byparr.fetch(ctx, target)
}

// NewGRGQL returns a new GraphQL client for use with GR. The provided token
// and host override the obscured defaults when non-empty; these credentials
// occasionally change upstream, so they can be supplied via configuration
// (e.g. GR_TOKEN/GR_HOST) without requiring a new release.
func NewGRGQL(_ context.Context, token, host string, rate time.Duration, batchSize int, reg *prometheus.Registry) (graphql.Client, error) {
	// These credentials are public and easily obtainable. They are obscured here only to hide them from search results.
	if token == "" {
		defaultToken, err := hex.DecodeString("6461322d643266797579627773626633706f797175766270326d62697775")
		if err != nil {
			return nil, err
		}
		token = string(defaultToken)
	}

	if host == "" {
		defaultHost, err := hex.DecodeString("68747470733a2f2f6b7862776d716f76366a676733646161616d62373434796375342e61707073796e632d6170692e75732d656173742d312e616d617a6f6e6177732e636f6d2f6772617068716c")
		if err != nil {
			return nil, err
		}
		host = string(defaultHost)
	}

	auth := &HeaderTransport{
		Key:   "X-Api-Key",
		Value: token,
		RoundTripper: errorProxyTransport{
			RoundTripper: challengeRetryTransport{
				RoundTripper: http.DefaultTransport,
			},
		},
	}
	batched, err := NewBatchedGraphQLClient(host, &http.Client{Transport: auth}, rate, batchSize, reg)
	if err != nil {
		return nil, err
	}

	// Legacy book lookups skip the batch and go out as GETs, at the same pace.
	getAuth := &HeaderTransport{
		Key:   "X-Api-Key",
		Value: token,
		RoundTripper: errorProxyTransport{
			RoundTripper: throttledTransport{
				ticker:       time.NewTicker(rate),
				RoundTripper: http.DefaultTransport,
			},
		},
	}
	return grClient{
		batched: batched,
		get:     graphql.NewClientUsingGet(host, &http.Client{Transport: getAuth}),
	}, nil
}

// grClient sends GetBook, the legacy book lookup, alone as a GET and
// everything else through the batch. The upstream WAF blocks POST bodies that
// contain getBookByLegacyId, and a merged GET of several lookups is over its
// URL length limit, so batching that query only wastes requests.
type grClient struct {
	batched graphql.Client
	get     graphql.Client
}

// MakeRequest implements graphql.Client.
func (c grClient) MakeRequest(ctx context.Context, req *graphql.Request, resp *graphql.Response) error {
	if req.OpName != "GetBook" {
		return c.batched.MakeRequest(ctx, req, resp)
	}
	get := *req
	get.Query = compactQuery(req.Query)
	err := c.get.MakeRequest(ctx, &get, resp)
	if err != nil && ctx.Err() == nil {
		// Map the error to a status like the batch does.
		return errors.Join(gqlStatusErr(err), statusErr(http.StatusBadGateway))
	}
	return err
}

// Search hits the auto_complete API that has been used historically, so it
// returns exactly the same results as legacy.
func (g *GRGetter) Search(ctx context.Context, query string) ([]SearchResource, error) {
	isAsin := _asin.Match([]byte(query))
	isbn, _ := isbn.Parse(query)
	if isAsin || isbn != nil {
		// SearchSuggestions doesn't currently handle ASIN or ISBN. Fall back to an auto_complete query.
		return g.autoComplete(ctx, query)
	}

	resp, err := gr.Search(ctx, g.gql, query)
	if err != nil {
		return nil, fmt.Errorf("searching: %w", err)
	}

	result := []SearchResource{}

	for _, e := range resp.GetSearchSuggestions.Edges {
		edge, ok := e.(*gr.SearchGetSearchSuggestionsSearchResultsConnectionEdgesSearchBookEdge)
		if !ok {
			continue
		}
		result = append(result, SearchResource{
			BookID:  edge.Node.LegacyId,
			BookKCA: edge.Node.Id,
			WorkID:  edge.Node.Work.LegacyId,
			WorkKCA: edge.Node.Work.Id,
			Author: SearchResourceAuthor{
				ID:  edge.Node.Work.BestBook.PrimaryContributorEdge.Node.LegacyId,
				KCA: edge.Node.Work.BestBook.PrimaryContributorEdge.Node.Id,
			},
		})
	}
	return result, nil
}

// autoComplete is the legacy GR search API which handles ASIN and ISBN queries.
func (g *GRGetter) autoComplete(ctx context.Context, query string) ([]SearchResource, error) {
	url := fmt.Sprintf("/book/auto_complete?format=json&q=%s", query)

	body, err := g.legacyGet(ctx, url)
	if err != nil {
		Log(ctx).Warn("problem auto completing", "q", query, "err", err)
		return nil, fmt.Errorf("auto completing %q: %w", query, err)
	}

	var r []struct {
		BookID string `json:"bookId"`
		WorkID string `json:"workId"`
		Author struct {
			ID int64 `json:"id"`
		} `json:"author"`
	}

	err = json.Unmarshal(unwrapBrowserText(body), &r)
	if err != nil {
		return nil, fmt.Errorf("parsing response: %w", err)
	}
	result := []SearchResource{}

	for _, rr := range r {
		bookID, err := pathToID(rr.BookID)
		if err != nil {
			continue
		}
		workID, err := pathToID(rr.WorkID)
		if err != nil {
			continue
		}
		if rr.Author.ID == 0 {
			continue
		}
		result = append(result, SearchResource{
			WorkID: workID,
			BookID: bookID,
			Author: SearchResourceAuthor{
				ID: rr.Author.ID,
			},
		})
	}

	return result, nil
}

// GetWork returns a work with all known editions. Due to the way R—— works, if
// an edition is missing here (like a translated edition) it's not fetchable.
func (g *GRGetter) GetWork(ctx context.Context, workID int64, saveEditions editionsCallback) (_ []byte, authorID int64, _ error) {
	if workID == 146797269 {
		// This work always 500s for some reason. Ignore it.
		return nil, 0, errNotFound
	}
	workBytes, ttl, ok := g.cache.GetWithTTL(ctx, WorkKey(workID))
	if ok && ttl > 0 {
		return workBytes, 0, nil
	}

	Log(ctx).Debug("getting work", "workID", workID)

	var goneBookID int64
	if ok {
		var work workResource
		_ = json.Unmarshal(workBytes, &work)

		bookID := work.BestBookID
		if bookID != 0 {
			Log(ctx).Debug("found cached work", "workID", workID)
			out, _, authorID, err := g.GetBook(ctx, bookID, saveEditions)
			if !errors.Is(err, errNotFound) {
				return out, authorID, err
			}
			// The cached best edition is gone upstream, usually merged or
			// deleted. Ask for the work's current best edition instead.
			Log(ctx).Debug("cached best book is gone, looking up the current one", "workID", workID, "bookID", bookID, "err", err)
			goneBookID = bookID
		}
	}

	url := fmt.Sprintf("/work/best_book/%d?key=%s", workID, _grkey)
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, 0, fmt.Errorf("requesting best book ID: %w", err)
	}
	resp, err := g.upstream.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("problem getting best book ID: %w", err)
	}
	Log(ctx).Debug("GetWork upstream success")
	defer func() { _ = resp.Body.Close() }()

	var r struct {
		BestBook struct {
			ID int64 `xml:"id"`
		} `xml:"best_book"`
	}

	err = xml.NewDecoder(resp.Body).Decode(&r)
	if err != nil {
		return nil, 0, fmt.Errorf("parsing response: %w", err)
	}

	if goneBookID != 0 && r.BestBook.ID == goneBookID {
		return nil, 0, fmt.Errorf("best book %d of work %d is gone: %w", goneBookID, workID, errNotFound)
	}

	out, _, authorID, err := g.GetBook(ctx, r.BestBook.ID, saveEditions)
	return out, authorID, err
}

// GetBook fetches a book (edition) from GR.
func (g *GRGetter) GetBook(ctx context.Context, bookID int64, saveEditions editionsCallback) (_ []byte, workID, authorID int64, _ error) {
	cached, ttl, ok := g.cache.GetWithTTL(ctx, BookKey(bookID))
	if ok && ttl > 0 {
		return cached, 0, 0, nil
	}

	Log(ctx).Debug("getting book", "bookID", bookID)

	b, err := g.fetchBook(ctx, bookID, g.bookKCA(ctx, bookID, cached))
	if err != nil {
		return nil, 0, 0, fmt.Errorf("getting book: %w", err)
	}

	book := b.BookInfo
	work := b.Work

	workRsc := mapToWorkResource(book, work)

	out, err := json.Marshal(workRsc)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("marshaling work: %w", err)
	}

	// If a work isn't already cached with this ID, and this book is the "best"
	// edition, then write a cache entry using our edition as a starting point.
	// The controller will handle denormalizing this to the author.
	if _, ok := g.cache.Get(ctx, WorkKey(workRsc.ForeignID)); !ok && workRsc.BestBookID == bookID {
		g.cache.Set(ctx, WorkKey(workRsc.ForeignID), out, _workTTL)
	}

	// If this is the "best" edition for the work, then also persist the other
	// (de-duped) editions we have for it.
	if saveEditions != nil && workRsc.BestBookID == bookID {
		editions := map[editionDedupe]workResource{}
		for _, e := range work.Editions.Edges {
			key := editionDedupe{
				title:    strings.ToUpper(e.Node.Title),
				language: iso639_3(e.Node.Details.Language.Name),
				audio:    e.Node.Details.Format == "Audible Audio",
			}
			edition := e.Node.BookInfo
			if _, ok := editions[key]; ok {
				continue // Already saw an edition similar to this one.
			}
			editions[key] = mapToWorkResource(edition, work) // Don't add any more editions like this one.
		}
		saveEditions(slices.Collect(maps.Values(editions))...)
	}

	return out, workRsc.ForeignID, workRsc.Authors[0].ForeignID, nil
}

// _bookKCATTL is how long a legacy book ID to KCA ID mapping is kept. KCA IDs
// don't change, so this only bounds the cache's size.
const _bookKCATTL = 30 * 24 * time.Hour

// bookKCAKey returns a cache key mapping a legacy book ID to its KCA ID.
func bookKCAKey(bookID int64) string {
	return fmt.Sprintf("gr-book-kca-%d", bookID)
}

// rememberBookKCA records a book's KCA ID, so a later GetBook can look the
// book up by KCA ID instead of by legacy ID.
func (g *GRGetter) rememberBookKCA(ctx context.Context, bookID int64, kca string) {
	if kca == "" {
		return
	}
	g.cache.Set(ctx, bookKCAKey(bookID), []byte(kca), _bookKCATTL)
}

// bookKCA returns the KCA ID of a legacy book ID if it is already known: from
// an expired cache entry for the book, or from an author's works list.
func (g *GRGetter) bookKCA(ctx context.Context, bookID int64, cached []byte) string {
	if len(cached) > 0 {
		var w workResource
		if sonic.ConfigStd.Unmarshal(cached, &w) == nil {
			for _, b := range w.Books {
				if b.ForeignID == bookID && b.KCA != "" {
					return b.KCA
				}
			}
		}
	}
	if kca, ok := g.cache.Get(ctx, bookKCAKey(bookID)); ok {
		return string(kca)
	}
	return ""
}

// fetchBook loads a book by its KCA ID when that is known, and by its legacy
// ID otherwise. The upstream WAF blocks the legacy lookup in POST bodies, so
// it can't be batched and goes out alone as a GET (see grClient); the KCA
// lookup batches normally.
func (g *GRGetter) fetchBook(ctx context.Context, bookID int64, kca string) (gr.BookWithWork, error) {
	if kca != "" {
		resp, err := gr.GetBookByKCA(ctx, g.gql, kca)
		if err == nil && resp.GetBook.LegacyId == bookID {
			return resp.GetBook.BookWithWork, nil
		}
		if ctx.Err() != nil {
			return gr.BookWithWork{}, ctx.Err()
		}
		// A stale or wrong mapping: fall back to the legacy ID.
		Log(ctx).Debug("book KCA lookup failed, using legacy ID", "bookID", bookID, "kca", kca, "err", err)
	}
	resp, err := gr.GetBook(ctx, g.gql, bookID)
	if err != nil && strings.Contains(err.Error(), _grBookInvalid) {
		// The batching client adds a synthetic 502, but the book is gone.
		return gr.BookWithWork{}, errors.Join(errNotFound, err)
	}
	if err != nil {
		return gr.BookWithWork{}, err
	}
	return resp.GetBookByLegacyId.BookWithWork, nil
}

// _grBookInvalid is the message GR returns for a book ID it no longer serves,
// usually because the edition was merged or deleted. It arrives as a GraphQL
// error on an HTTP 200 response.
const _grBookInvalid = "Book is invalid"

// mapToWorkResource maps a GR book (edition) to the WorkResource model expected by R.
func mapToWorkResource(book gr.BookInfo, work gr.BookWithWorkWork) workResource {
	genres := []string{}
	for _, g := range book.BookGenres {
		genres = append(genres, g.Genre.Name)
	}
	if len(genres) == 0 {
		genres = []string{"none"}
	}

	series := []SeriesResource{}
	for _, s := range book.BookSeries {
		legacyID, _ := pathToID(s.Series.WebUrl)
		position, _ := pathToID(s.SeriesPlacement)
		series = append(series, SeriesResource{
			KCA:         s.Series.Id,
			Title:       s.Series.Title,
			ForeignID:   legacyID,
			Description: "TODO", // Would need to scrape this.

			LinkItems: []seriesWorkLinkResource{{
				PositionInSeries: s.SeriesPlacement,
				SeriesPosition:   int(position), // TODO: What's the difference b/t placement?
				ForeignWorkID:    work.LegacyId,
				Primary:          false, // TODO: How can we get this???
			}},
		})
	}

	bookDescription := strings.TrimSpace(book.Description)
	if bookDescription == "" {
		bookDescription = "N/A" // Must be set?
	}

	bookRsc := bookResource{
		KCA:                book.Id,
		ForeignID:          book.LegacyId,
		Asin:               book.Details.Asin,
		Description:        bookDescription,
		Isbn13:             book.Details.Isbn13,
		Title:              book.TitlePrimary,
		FullTitle:          book.Title,
		ShortTitle:         book.TitlePrimary,
		Language:           iso639_3(book.Details.Language.Name),
		Format:             book.Details.Format,
		EditionInformation: "",                     // TODO: Is this used anywhere?
		Publisher:          book.Details.Publisher, // TODO: Ignore books without publishers?
		ImageURL:           book.ImageUrl,
		IsEbook:            book.Details.Format == "Kindle Edition", // TODO: Flush this out.
		NumPages:           book.Details.NumPages,
		RatingCount:        book.Stats.RatingsCount,
		RatingSum:          int64(math.Round(book.Stats.RatingsSum)),
		AverageRating:      book.Stats.AverageRating,
		URL:                book.WebUrl,
		// TODO: Omitting release date is a way to essentially force R to hide
		// the book from the frontend while allowing the user to still add it
		// via search. Better UX depending on what you're after.
	}

	if book.Details.PublicationTime != 0 {
		bookRsc.ReleaseDate = releaseDate(book.Details.PublicationTime)
		bookRsc.ReleaseDateRaw = time.UnixMilli(int64(book.Details.PublicationTime)).UTC().Format(time.DateOnly)
	}

	author := book.PrimaryContributorEdge.Node
	authorDescription := strings.TrimSpace(author.Description)
	if authorDescription == "" {
		authorDescription = "N/A" // Must be set?
	}

	// Unlike bookDescription we can't request this with (stripped: true)
	authorDescription = html.UnescapeString(_stripTags.Sanitize(authorDescription))

	authorRsc := AuthorResource{
		KCA:         author.Id,
		Name:        author.Name,
		ForeignID:   author.LegacyId,
		URL:         author.WebUrl,
		ImageURL:    author.ProfileImageUrl,
		Description: authorDescription,
		Series:      series,
	}

	workRsc := workResource{
		Title:        work.BestBook.TitlePrimary,
		FullTitle:    work.BestBook.Title,
		ShortTitle:   work.BestBook.TitlePrimary,
		KCA:          work.Id,
		ForeignID:    work.LegacyId,
		URL:          work.Details.WebUrl,
		Series:       series,
		Genres:       genres,
		RelatedWorks: []int{},
		BestBookID:   work.BestBook.LegacyId,
	}

	if work.Details.PublicationTime != 0 {
		workRsc.ReleaseDate = releaseDate(work.Details.PublicationTime)
		workRsc.ReleaseDateRaw = time.UnixMilli(int64(work.Details.PublicationTime)).UTC().Format(time.DateOnly)
	} else if bookRsc.ReleaseDate != "" {
		workRsc.ReleaseDate = bookRsc.ReleaseDate
		workRsc.ReleaseDateRaw = bookRsc.ReleaseDateRaw
	}

	bookRsc.Contributors = []contributorResource{{
		ForeignID: work.BestBook.PrimaryContributorEdge.Node.LegacyId, // This might not match the edition's author, in which case we'll discard the edition.
		Role:      "Author",
	}}
	authorRsc.Works = []workResource{workRsc}
	workRsc.Authors = []AuthorResource{authorRsc}
	workRsc.Books = []bookResource{bookRsc} // TODO: Add best book here as well?

	return workRsc
}

// GetAuthor returns an author with all of their works and respective editions.
// Due to the way R works, if a work isn't returned here it's not fetchable.
//
// On an initial load we return only one work on the author. The controller
// handles asynchronously fetching all additional works.
func (g *GRGetter) GetAuthor(ctx context.Context, authorID int64) ([]byte, error) {
	var authorKCA string

	Log(ctx).Debug("getting author", "authorID", authorID)

	authorBytes, ok := g.cache.Get(ctx, AuthorKey(authorID))

	if ok {
		// Use our cached value to recover the new KCA.
		var author AuthorResource
		_ = json.Unmarshal(authorBytes, &author)
		authorKCA = author.KCA
		if authorKCA != "" {
			Log(ctx).Debug("found cached author", "authorKCA", authorKCA, "authorID", authorID)
		}
	}

	var err error
	if authorKCA == "" {
		Log(ctx).Debug("resolving author KCA", "authorID", authorID)
		authorKCA, err = g.legacyAuthorIDtoKCA(ctx, authorID)
		if err != nil {
			return nil, fmt.Errorf("resolving author: %w", err)
		}
	}

	if authorKCA == "" {
		Log(ctx).Warn("unable to resolve author KCA", "hit", ok)
		return nil, fmt.Errorf("unable to resolve author %d", authorID)
	}

	works, err := gr.GetAuthorWorks(ctx, g.gql, gr.GetWorksByContributorInput{
		Id: authorKCA,
	}, gr.PaginationInput{Limit: 20})
	if err != nil {
		Log(ctx).Warn("problem getting author works", "err", err, "author", authorID, "authorKCA", authorKCA)
		return nil, fmt.Errorf("author works: %w", err)
	}

	if len(works.GetWorksByContributor.Edges) == 0 {
		Log(ctx).Warn("no works found")
		return nil, errNotFound
	}

	// Load books until we find one with our author.
	for _, e := range works.GetWorksByContributor.Edges {
		id := e.Node.BestBook.LegacyId
		g.rememberBookKCA(ctx, id, e.Node.BestBook.Id)
		workBytes, _, _, err := g.GetBook(ctx, id, nil)
		if err != nil {
			Log(ctx).Warn("problem getting initial book for author", "err", err, "bookID", id, "authorID", authorID)
			continue
		}
		var w workResource
		err = json.Unmarshal(workBytes, &w)
		if err != nil {
			Log(ctx).Warn("problem unmarshaling work for author", "err", err, "bookID", id)
			_ = g.cache.Expire(ctx, BookKey(id))
			continue
		}

		for _, a := range w.Authors {
			if a.ForeignID != authorID {
				continue
			}
			a.Works = []workResource{w}
			return json.Marshal(a) // Found it!
		}
	}

	return nil, errNotFound
}

// GetSeries returns works belonging to the given series.
func (g *GRGetter) GetSeries(ctx context.Context, seriesID int64) (*SeriesResource, error) {
	if seriesID == 0 {
		// Not sure why this is happening.
		return nil, errors.Join(errNotFound, errors.New("series ID was 0"))
	}
	seriesRsc := &SeriesResource{
		LinkItems: []seriesWorkLinkResource{},
	}

	for page := 1; page <= 15; page++ {
		url := fmt.Sprintf("/series/show/%d?key=%s&limit=100&page=%d", seriesID, _grkey, page)
		req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
		if err != nil {
			Log(ctx).Debug("problem creating request", "err", err)
			return nil, err
		}

		resp, err := g.upstream.Do(req)
		if err != nil {
			return nil, fmt.Errorf("doing upstream: %w", err)
		}
		defer func() { _ = resp.Body.Close() }()

		if resp.StatusCode != 200 {
			Log(ctx).Warn("problem getting series", "seriesID", seriesID, "err", err)
			return nil, fmt.Errorf("getting series %d: %w", seriesID, err)
		}

		var r struct {
			Series struct {
				Title       string `xml:"title"`
				Description string `xml:"description"`
				ID          int64  `xml:"id"`
				SeriesWorks struct {
					SeriesWork []struct {
						UserPosition string `xml:"user_position"`
						Work         struct {
							ID int64 `xml:"id"`
						} `xml:"work"`
					} `xml:"series_work"`
				} `xml:"series_works"`
			} `xml:"series"`
		}

		err = xml.NewDecoder(resp.Body).Decode(&r)
		if err != nil {
			return nil, fmt.Errorf("parsing response: %w", err)
		}

		if seriesRsc.Title == "" {
			seriesRsc.Title = strings.TrimSpace(r.Series.Title)
			seriesRsc.Description = strings.TrimSpace(r.Series.Description)
			seriesRsc.ForeignID = r.Series.ID
		}

		for idx, sw := range r.Series.SeriesWorks.SeriesWork {
			seriesRsc.LinkItems = append(seriesRsc.LinkItems, seriesWorkLinkResource{
				SeriesPosition:   100*(page-1) + idx + 1, // ??
				PositionInSeries: sw.UserPosition,
				ForeignWorkID:    sw.Work.ID,
				Primary:          false, // What is this?
			})
		}

		// Only keep going if we have a full page.
		if len(r.Series.SeriesWorks.SeriesWork) < 100 {
			break
		}
	}

	return seriesRsc, nil
}

// GetAuthorBooks enumerates all of the "best" editions for an author. This is
// how we load large authors.
func (g *GRGetter) GetAuthorBooks(ctx context.Context, authorID int64) iter.Seq2[int64, error] {
	authorBytes, err := g.GetAuthor(ctx, authorID)
	if err != nil {
		Log(ctx).Warn("problem getting author for full load", "err", err)
		return func(yield func(int64, error) bool) { yield(0, err) }
	}

	var author AuthorResource
	_ = sonic.ConfigStd.Unmarshal(authorBytes, &author)

	return g.authorBookIDs(ctx, authorID, author.KCA)
}

// _grCursorLimit is the message GR returns when a page token points past the
// window it is willing to serve (500 entries in practice). It arrives as a
// GraphQL BAD_REQUEST error on an HTTP 200 response, even though GR advertised
// the page with hasNextPage and nextPageToken.
const _grCursorLimit = "Cursor is too large for the limit"

// authorBookIDs pages through the author's works and yields the best edition
// of each work the author wrote. GraphQL serves only the first 500 entries;
// past that, the rest comes from the legacy XML author list.
func (g *GRGetter) authorBookIDs(ctx context.Context, authorID int64, authorKCA string) iter.Seq2[int64, error] {
	return func(yield func(int64, error) bool) {
		after := ""
		served := 0 // Entries GraphQL returned, before our author checks.
		seenBooks := map[int64]bool{}
		seenWorks := map[string]bool{}
		for {
			works, err := gr.GetAuthorWorks(ctx, g.gql, gr.GetWorksByContributorInput{
				Id: authorKCA,
			}, gr.PaginationInput{Limit: 20, After: after})
			if err != nil && strings.Contains(err.Error(), _grCursorLimit) {
				Log(ctx).Info("upstream page limit reached; continuing with the legacy author list", "author", authorID, "authorKCA", authorKCA, "after", after, "served", served)
				g.legacyAuthorTail(ctx, authorID, served, seenBooks, seenWorks, err, yield)
				return
			}
			if err != nil {
				Log(ctx).Warn("problem getting author works", "err", err, "author", authorID, "authorKCA", authorKCA, "after", after)
				yield(0, err)
				return
			}

			for _, w := range works.GetWorksByContributor.Edges {
				served++
				seenWorks[w.Node.Id] = true
				seenBooks[w.Node.BestBook.LegacyId] = true
				// Make sure it's actually our author and not a translator or something.
				if w.Node.BestBook.PrimaryContributorEdge.Node.LegacyId != authorID {
					continue // Wrong author.
				}
				if w.Node.BestBook.PrimaryContributorEdge.Role != "Author" {
					continue // Skip things they didn't author.
				}
				g.rememberBookKCA(ctx, w.Node.BestBook.LegacyId, w.Node.BestBook.Id)
				if !yield(w.Node.BestBook.LegacyId, nil) {
					return
				}
			}

			if !works.GetWorksByContributor.PageInfo.HasNextPage {
				return
			}
			after = works.GetWorksByContributor.PageInfo.NextPageToken
		}
	}
}

// Bounds for reading an author's catalogue past the GraphQL window. The list
// is sorted by rating count, and its tail is mostly translations, audiobooks
// and unmerged duplicates, so the reader stops at a rating floor and a page
// cap instead of loading thousands of near-empty entries.
var (
	_legacyListPageSize    = 100
	_legacyListMaxPages    = 10
	_legacyListRatingFloor = int64(5)
	_legacyListPause       = time.Second // Between pages, to stay gentle on the deprecated API.
)

// legacyAuthorTail continues an author's catalogue from the legacy XML author
// list, which has the same order as GraphQL but no 500-entry window. It
// starts after the served entries GraphQL already returned, yields the books
// the author is the primary author of, and ends with a truncation error when
// it stops before the end of the list. limitErr is the GraphQL cursor error.
func (g *GRGetter) legacyAuthorTail(
	ctx context.Context,
	authorID int64,
	served int,
	seenBooks map[int64]bool,
	seenWorks map[string]bool,
	limitErr error,
	yield func(int64, error) bool,
) {
	truncate := func(reason string, err error) {
		yield(0, truncationErr{reason: reason, err: err})
	}

	firstPage := served/_legacyListPageSize + 1
	added := 0
	for page := firstPage; page < firstPage+_legacyListMaxPages; page++ {
		if page > firstPage {
			select {
			case <-ctx.Done():
				yield(0, ctx.Err())
				return
			case <-time.After(_legacyListPause):
			}
		}

		path := fmt.Sprintf("/author/list/%d?format=xml&key=%s&page=%d&per_page=%d", authorID, _grkey, page, _legacyListPageSize)
		body, err := g.legacyGet(ctx, path)
		if err != nil {
			if ctx.Err() != nil {
				yield(0, ctx.Err())
				return
			}
			Log(ctx).Warn("problem reading legacy author list; catalogue is truncated", "author", authorID, "page", page, "err", err)
			truncate(truncatedPageLimit, errors.Join(limitErr, err))
			return
		}
		list, found, err := parseLegacyAuthorList(body)
		if err == nil && found && list.Books.Total == 0 {
			err = errors.New("author list has no total")
		}
		if err != nil || !found {
			Log(ctx).Warn("unexpected legacy author list; catalogue is truncated", "author", authorID, "page", page, "err", err)
			truncate(truncatedPageLimit, errors.Join(limitErr, err))
			return
		}

		books := list.Books
		for idx, row := range books.Book {
			if books.Start+idx <= served {
				continue // GraphQL already returned this entry.
			}
			if row.RatingsCount != nil && *row.RatingsCount < _legacyListRatingFloor {
				Log(ctx).Info("legacy author list reached the rating floor; catalogue is truncated",
					"author", authorID, "entry", books.Start+idx, "total", books.Total, "added", added)
				truncate(truncatedRatingFloor, nil)
				return
			}
			if row.ID == 0 || seenBooks[row.ID] || (row.Work.URI != "" && seenWorks[row.Work.URI]) {
				continue
			}
			seenBooks[row.ID] = true
			if row.Work.URI != "" {
				seenWorks[row.Work.URI] = true
			}
			// The primary author comes first and has no role.
			if len(row.Authors) == 0 || row.Authors[0].ID != authorID || row.Authors[0].Role != "" {
				continue
			}
			added++
			if !yield(row.ID, nil) {
				return
			}
		}

		if len(books.Book) == 0 || books.End >= books.Total {
			Log(ctx).Info("legacy author list finished the catalogue", "author", authorID, "total", books.Total, "added", added)
			return
		}
	}

	Log(ctx).Info("legacy author list reached its page cap; catalogue is truncated", "author", authorID, "added", added)
	truncate(truncatedLegacyPages, nil)
}

// Recommendations returns the trending works on the "explore" page.
func (g *GRGetter) Recommendations(ctx context.Context, page int64) (RecommentationsResource, error) {
	if page > 1 || page < 0 {
		// GR is limitted to 50 Recommendations and doens't paginate. In the future this could be
		return RecommentationsResource{WorkIDs: []int64{}}, nil
	}
	recommended, err := gr.GetRecommended(ctx, g.gql)
	if err != nil {
		return RecommentationsResource{}, fmt.Errorf("getting recommendations: %w", err)
	}

	result := RecommentationsResource{WorkIDs: []int64{}}
	for _, e := range recommended.GetHomeWidgets.Edges {
		for _, r := range e.Node.Recommendations {
			if r.GetTypename() != "HomeWidgetWorkEdge" {
				continue
			}
			w, ok := r.GetNode().(*gr.GetRecommendedGetHomeWidgetsHomeWidgetItemsConnectionEdgesHomeWidgetEdgeNodeHomeWidgetRecommendationsEdgeNodeWork)
			if !ok {
				continue
			}
			if w.Details.WebUrl == "" {
				continue
			}
			workID, err := pathToID(w.Details.WebUrl)
			if err != nil {
				continue
			}
			result.WorkIDs = append(result.WorkIDs, workID)
		}
	}
	return result, nil
}

// legacyAuthorIDtoKCA resolves a legacy author ID to the new KCA URI. This is
// the only place where we still use the deprecated API.
func (g *GRGetter) legacyAuthorIDtoKCA(ctx context.Context, authorID int64) (string, error) {
	body, err := g.legacyGet(ctx, fmt.Sprintf("/author/show/%d?key=%s", authorID, _grkey))
	if err != nil {
		return "", fmt.Errorf("legacy author %d: %w", authorID, err)
	}

	// The deprecated API answers unknown authors with plain text instead of
	// XML. Depending on the route, that text is either "author not found" or
	// the site's generic "Page not found".
	trimmed := strings.TrimSpace(string(body))
	if trimmed == "" || trimmed[0] != '<' {
		lower := strings.ToLower(trimmed)
		if strings.Contains(lower, "author not found") || strings.Contains(lower, "page not found") {
			return "", errNotFound
		}
		return "", fmt.Errorf("parsing response: unexpected content %q", trimmed[:min(len(trimmed), 80)])
	}

	author, found, err := parseLegacyAuthor(body)
	if err != nil {
		return "", fmt.Errorf("parsing response: %w", err)
	}
	if !found {
		return "", fmt.Errorf("parsing response: no author element in %q", trimmed[:min(len(trimmed), 80)])
	}
	if author.Name == "" {
		// An author without a name has nothing we can resolve.
		return "", errNotFound
	}

	var kca string

	for _, b := range author.Books {
		for _, a := range b.Book.Authors {
			if a.Author.Name == author.Name {
				kca = strings.TrimSpace(a.Author.URI)
				break
			}
		}
	}

	Log(ctx).Debug(
		"resolved legacy author",
		"name", author.Name,
		"authorID", authorID,
		"authorKCA", kca,
	)

	return kca, nil
}

// releaseDate parses a G— float into a formatted time R— can work with.
//
// TODO: We might be able to omit the month/day and have R use just the year?
func releaseDate(t float64) string {
	ts := time.UnixMilli(int64(t)).UTC()

	if ts.Before(time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC)) {
		return ""
	}

	if ts.After(time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)) {
		return ""
	}

	return ts.Format(time.DateTime)
}

// editionDedupe is how we avoid grabbing unnecessary editions. If we've
// already seen an edition with the same title and language, then we don't need
// any more for the same title and language.
type editionDedupe struct {
	title    string
	language string
	audio    bool
}

// legacyAuthor is the part of the deprecated API's author XML we use.
type legacyAuthor struct {
	Name  string `xml:"name"`
	Books []struct {
		Book struct {
			Authors []struct {
				Author struct {
					URI  string `xml:"uri"`
					Name string `xml:"name"`
				} `xml:"author"`
			} `xml:"authors"`
		} `xml:"book"`
	} `xml:"books"`
}

// legacyAuthorList is the part of the deprecated API's author list XML we
// use. Books are sorted by rating count, most rated first.
type legacyAuthorList struct {
	Books struct {
		Start int `xml:"start,attr"`
		End   int `xml:"end,attr"`
		Total int `xml:"total,attr"`
		Book  []struct {
			ID           int64  `xml:"id"`
			RatingsCount *int64 `xml:"ratings_count"` // Nil when absent.
			Work         struct {
				ID  int64  `xml:"id"`
				URI string `xml:"uri"`
			} `xml:"work"`
			Authors []struct {
				ID   int64  `xml:"id"`
				Role string `xml:"role"`
			} `xml:"authors>author"`
		} `xml:"book"`
	} `xml:"books"`
}

// parseLegacyAuthorList decodes the first <author> element of an author list
// response, with the same leniency as parseLegacyAuthor.
func parseLegacyAuthorList(body []byte) (legacyAuthorList, bool, error) {
	var l legacyAuthorList
	found, err := decodeFirstElement(body, "author", &l)
	for i := range l.Books.Book {
		for j := range l.Books.Book[i].Authors {
			l.Books.Book[i].Authors[j].Role = strings.TrimSpace(l.Books.Book[i].Authors[j].Role)
		}
		l.Books.Book[i].Work.URI = strings.TrimSpace(l.Books.Book[i].Work.URI)
	}
	return l, found, err
}

// parseLegacyAuthor decodes the first <author> element in body, at any depth.
// The API normally nests it under a <GoodreadsResponse> root, but a Byparr
// replay comes back without a root and with trailing content after it, so
// the decoder is lenient and stops right after that element. The first
// <author> in document order is always the top-level one: the nested book
// authors come after it opens.
func parseLegacyAuthor(body []byte) (legacyAuthor, bool, error) {
	var a legacyAuthor
	found, err := decodeFirstElement(body, "author", &a)
	return a, found, err
}

// decodeFirstElement decodes the first element named local in body, at any
// depth, into v. It reports false if there is no such element.
func decodeFirstElement(body []byte, local string, v any) (bool, error) {
	dec := xml.NewDecoder(bytes.NewReader(body))
	// Non-strict mode closes mismatched elements instead of failing. No
	// AutoClose: the API's <link> elements have content.
	dec.Strict = false
	dec.Entity = xml.HTMLEntity

	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		start, ok := tok.(xml.StartElement)
		if !ok || start.Name.Local != local {
			continue
		}
		if err := dec.DecodeElement(v, &start); err != nil {
			return false, err
		}
		return true, nil
	}
}

// unwrapBrowserText returns the text a browser shows for a plain-text or JSON
// document. A Byparr replay serializes the browser's page, which wraps such a
// document in <pre> with HTML escaping. Any other body is returned unchanged.
func unwrapBrowserText(body []byte) []byte {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || trimmed[0] != '<' {
		return body
	}
	start := bytes.Index(trimmed, []byte("<pre"))
	if start < 0 {
		return body
	}
	open := bytes.IndexByte(trimmed[start:], '>')
	end := bytes.LastIndex(trimmed, []byte("</pre>"))
	if open < 0 || end < start+open {
		return body
	}
	return []byte(html.UnescapeString(string(trimmed[start+open+1 : end])))
}

package internal

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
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

func TestGetAuthorIntegrity(t *testing.T) {
	// Try to repro null "books" on author.Works
	// 1. load book first, then author?
	// 2. load author first?
}

// Goodreads sometimes reports a fractional ratingsSum -- 2423581.75 for book
// 238226942, for example. It's an Int in the schema we generate from, so
// decoding used to fail and take the whole book down with it.
func TestGRFractionalRatingsSum(t *testing.T) {
	var book gr.BookInfo

	require.NoError(t, json.Unmarshal([]byte(`{"stats":{"ratingsSum":2423581.75}}`), &book))
	assert.Equal(t, 2423581.75, book.Stats.RatingsSum)
}

func TestGRGetBookDataIntegrity(t *testing.T) {
	// The client is particularly sensitive to null values.
	// For a given work resource, it MUST
	// - have non-null top-level books
	// - non-null ratingcount, averagerating
	// - have a contributor with a foreign id

	t.Parallel()

	ctx := context.Background()
	c := gomock.NewController(t)

	dupeEditionID := int64(123)

	upstream := hardcover.NewMocktransport(c)
	upstream.EXPECT().RoundTrip(gomock.Any()).DoAndReturn(func(r *http.Request) (*http.Response, error) {
		if r.Method != "GET" {
			panic(r)
		}
		if strings.HasPrefix(r.URL.Path, "/author/") {
			resp := &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{},
				Body: io.NopCloser(strings.NewReader(`
					<?xml version="1.0" encoding="UTF-8"?>
					<GoodreadsResponse>
						<author>
							<name>foo</name>
							<books>
								<book>
									<authors>
										<author>
											<name>foo</name>
											<uri>
												kca://author/amzn1.gr.author.v1.tnLKwFVJefdFsJ6d34fT6Q
											</uri>
										</author>
									</authors>
								</book>
							</books>
						</author>
					</GoodreadsResponse>
					`)),
			}
			return resp, nil
		}
		if strings.HasPrefix(r.URL.Path, "/work/best_book/") {
			resp := &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{},
				Body: io.NopCloser(strings.NewReader(`
				<?xml version="1.0" encoding="UTF-8"?>
				<GoodreadsResponse>
				  <Request>
					<authentication>true</authentication>
					  <key><![CDATA[T7rSxXydAsZg0dU3PJzFhw]]></key>
					<method><![CDATA[work_best_book]]></method>
				  </Request>
				  <best_book>
				  <id>6609765</id>
				</best_book>

				</GoodreadsResponse>
					`)),
			}
			return resp, nil
		}
		if strings.HasPrefix(r.URL.Path, "/series/") {
			resp := &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{},
				Body: io.NopCloser(strings.NewReader(`
				<?xml version="1.0" encoding="UTF-8"?>
				<GoodreadsResponse>
				  <Request>
					<authentication>true</authentication>
					  <key><![CDATA[T7rSxXydAsZg0dU3PJzFhw]]></key>
					<method><![CDATA[series_show]]></method>
				  </Request>
				  <series>
				<id>326523</id>
				<title>
				<![CDATA[
					Out of My Mind
				]]>
				</title>
				<description>
				<![CDATA[
				]]>
				</description>
				<note>
				<![CDATA[
				]]>
				</note>
				<series_works_count>3</series_works_count>
				<primary_work_count>3</primary_work_count>
				<numbered>true</numbered>
				<series_works>
				<series_work>
				<id>1855287</id>
				<user_position>1</user_position>
				<work>
				<id>6803732</id>
				<uri>kca://work/amzn1.gr.work.v1.DaUnQI3cWL066Bo8_EL8-A</uri>
				<best_book>
				<id>6609765</id>
				<title>Out of My Mind (Out of My Mind, #1)</title>
				<author>
				<id>51942</id>
				<name>Sharon M. Draper</name>
				</author>
				<image_url><![CDATA[https://i.gr-assets.com/images/S/compressed.photo.goodreads.com/books/1347602096l/6609765._SX98_.jpg]]></image_url>
				</best_book>
				<books_count>2</books_count>
				<original_publication_day>9</original_publication_day>
				<original_publication_month>3</original_publication_month>
				<original_publication_year>2010</original_publication_year>
				<original_title>Out of My Mind</original_title>
				<ratings_count>183834</ratings_count>
				<ratings_sum>798975</ratings_sum>
				<reviews_count>336566</reviews_count>
				<text_reviews_count>18905</text_reviews_count>
				<average_rating></average_rating>
					<policy_tags>
					</policy_tags>
					<feature_flags>
					</feature_flags>

				</work>

				</series_work>
				<series_work>
				<id>1855288</id>
				<user_position>2</user_position>
				<work>
				<id>88798326</id>
				<uri>kca://work/amzn1.gr.work.v3.ka8IcVBLcwSxFuCU</uri>
				<best_book>
				<id>56802072</id>
				<title>Out of My Heart (Out of My Mind #2)</title>
				<author>
				<id>51942</id>
				<name>Sharon M. Draper</name>
				</author>
				<image_url><![CDATA[https://i.gr-assets.com/images/S/compressed.photo.goodreads.com/books/1635692657l/56802072._SX98_.jpg]]></image_url>
				</best_book>
				<books_count>15</books_count>
				<original_publication_day>9</original_publication_day>
				<original_publication_month>11</original_publication_month>
				<original_publication_year>2021</original_publication_year>
				<original_title></original_title>
				<ratings_count>13972</ratings_count>
				<ratings_sum>58957</ratings_sum>
				<reviews_count>34190</reviews_count>
				<text_reviews_count>1460</text_reviews_count>
				<average_rating></average_rating>
					<policy_tags>
					</policy_tags>
					<feature_flags>
					</feature_flags>

				</work>

				</series_work>
				<series_work>
				<id>2279524</id>
				<user_position>3</user_position>
				<work>
				<id>213369360</id>
				<uri>kca://work/amzn1.gr.work.v3.YKf055wok5EahfnT</uri>
				<best_book>
				<id>207299136</id>
				<title>Out of My Dreams (Out of My Mind #3)</title>
				<author>
				<id>51942</id>
				<name>Sharon M. Draper</name>
				</author>
				<image_url><![CDATA[https://i.gr-assets.com/images/S/compressed.photo.goodreads.com/books/1712869756l/207299136._SX98_.jpg]]></image_url>
				</best_book>
				<books_count>10</books_count>
				<original_publication_day>3</original_publication_day>
				<original_publication_month>9</original_publication_month>
				<original_publication_year>2024</original_publication_year>
				<original_title></original_title>
				<ratings_count>3095</ratings_count>
				<ratings_sum>12562</ratings_sum>
				<reviews_count>7909</reviews_count>
				<text_reviews_count>311</text_reviews_count>
				<average_rating></average_rating>
					<policy_tags>
					</policy_tags>
					<feature_flags>
					</feature_flags>

				</work>

				</series_work>

				</series_works>
				</series>


				</GoodreadsResponse>
					`),
				),
			}
			return resp, nil
		}
		panic("unrecognized request " + r.URL.String())
	}).AnyTimes()

	gql := hardcover.NewMockgql(c)
	gql.EXPECT().MakeRequest(gomock.Any(),
		gomock.AssignableToTypeOf(&graphql.Request{}),
		gomock.AssignableToTypeOf(&graphql.Response{})).DoAndReturn(
		func(ctx context.Context, req *graphql.Request, res *graphql.Response) error {
			if req.OpName == "GetBook" {
				// We shouldn't re-query for any other books except the one we
				// originally fetched.
				if id := req.Variables.(interface{ GetLegacyId() int64 }).GetLegacyId(); id != 6609765 {
					panic(id)
				}
				gbr, ok := res.Data.(*gr.GetBookResponse)
				if !ok {
					panic(gbr)
				}
				gbr.GetBookByLegacyId = gr.GetBookGetBookByLegacyIdBook{BookWithWork: gr.BookWithWork{
					BookInfo: gr.BookInfo{
						Id:          "kca://book/amzn1.gr.book.v1.WY3sni8ilbLc2WGHV0N3SQ",
						LegacyId:    6609765,
						Description: "Melody is not like most people. She cannot walk or talk, but she has a photographic memory; she can remember every detail of everything she has ever experienced. She is smarter than most of the adults who try to diagnose her and smarter than her classmates in her integrated classroom - the very same classmates who dismiss her as mentally challenged because she cannot tell them otherwise. But Melody refuses to be defined by cerebral palsy. And she's determined to let everyone know it - somehow.",
						BookGenres: []gr.BookInfoBookGenresBookGenre{
							{Genre: gr.BookInfoBookGenresBookGenreGenre{Name: "Young Adult"}},
						},
						BookSeries: []gr.BookInfoBookSeries{
							{
								SeriesPlacement: "1",
								Series: gr.BookInfoBookSeriesSeries{
									Id:     "kca://series/amzn1.gr.series.v3.owomqLJFO4sueLJt",
									Title:  "Out of My Mind",
									WebUrl: "https://www.gr.com/series/326523-out-of-my-mind",
								},
							},
						},
						Details: gr.BookInfoDetailsBookDetails{
							Asin:     "141697170X",
							Isbn13:   "9781416971702",
							Format:   "Hardcover",
							NumPages: 295,
							Language: gr.BookInfoDetailsBookDetailsLanguage{
								Name: "English",
							},
							OfficialUrl:     "",
							Publisher:       "Atheneum Books for Young Readers",
							PublicationTime: 1268121600000,
						},
						ImageUrl: "https://images-na.ssl-images-amazon.com/images/S/compressed.photo.gr.com/books/1347602096i/6609765.jpg",
						PrimaryContributorEdge: gr.BookInfoPrimaryContributorEdgeBookContributorEdge{
							Node: gr.BookInfoPrimaryContributorEdgeBookContributorEdgeNodeContributor{
								Id:   "kca://author/amzn1.gr.author.v1.tnLKwFVJefdFsJ6d34fT6Q",
								Name: "Sharon M. Draper",

								LegacyId:        51942,
								WebUrl:          "https://www.gr.com/author/show/51942.Sharon_M_Draper",
								ProfileImageUrl: "https://i.gr-assets.com/images/S/compressed.photo.gr.com/authors/1236906847i/51942._UX200_CR0,49,200,200_.jpg",
								Description:     "<i>Sharon M. Draper</i> is a professional educator as well as an accomplished writer. She has been honored as the National Teacher of the Year, is a five-time winner of the Coretta Scott King Literary Award, and is a New York Times bestselling author. She lives in Cincinnati, Ohio.",
							},
						},
						Stats: gr.BookInfoStatsBookOrWorkStats{
							AverageRating: 4.35,
							RatingsCount:  156543,
							RatingsSum:    680605.75,
						},
						TitlePrimary: "Out of My Mind",
						WebUrl:       "https://www.gr.com/book/show/6609765-out-of-my-mind",
					},
					Work: gr.BookWithWorkWork{
						Id:       "kca://work/amzn1.gr.work.v1.DaUnQI3cWL066Bo8_EL8-A",
						LegacyId: 6803732,
						Details: gr.BookWithWorkWorkDetails{
							WebUrl:          "https://www.gr.com/work/6803732-out-of-my-mind",
							PublicationTime: 1268121600000,
						},
						BestBook: gr.BookWithWorkWorkBestBook{
							LegacyId: 6609765,
							PrimaryContributorEdge: gr.BookWithWorkWorkBestBookPrimaryContributorEdgeBookContributorEdge{
								Node: gr.BookWithWorkWorkBestBookPrimaryContributorEdgeBookContributorEdgeNodeContributor{
									LegacyId: 51942,
								},
							},
						},
						Editions: gr.BookWithWorkWorkEditionsBooksConnection{
							Edges: []gr.BookWithWorkWorkEditionsBooksConnectionEdgesBooksEdge{
								{
									Node: gr.BookWithWorkWorkEditionsBooksConnectionEdgesBooksEdgeNodeBook{
										BookInfo: gr.BookInfo{
											LegacyId: 6609765,
											Title:    "Out of My Mind",
											Details: gr.BookInfoDetailsBookDetails{
												Language: gr.BookInfoDetailsBookDetailsLanguage{
													Name: "English",
												},
											},
											PrimaryContributorEdge: gr.BookInfoPrimaryContributorEdgeBookContributorEdge{
												Node: gr.BookInfoPrimaryContributorEdgeBookContributorEdgeNodeContributor{
													LegacyId: 51942,
												},
											},
										},
									},
								},
								{
									Node: gr.BookWithWorkWorkEditionsBooksConnectionEdgesBooksEdgeNodeBook{
										BookInfo: gr.BookInfo{
											LegacyId: dupeEditionID, // Should be ignored since this is a dupe.
											Title:    "OUT OF MY MIND",
											Details: gr.BookInfoDetailsBookDetails{
												Language: gr.BookInfoDetailsBookDetailsLanguage{
													Name: "English",
												},
											},
											PrimaryContributorEdge: gr.BookInfoPrimaryContributorEdgeBookContributorEdge{
												Node: gr.BookInfoPrimaryContributorEdgeBookContributorEdgeNodeContributor{
													LegacyId: 51942,
												},
											},
										},
									},
								},
								{
									Node: gr.BookWithWorkWorkEditionsBooksConnectionEdgesBooksEdgeNodeBook{
										BookInfo: gr.BookInfo{
											LegacyId: 6609767, // Should be included since this is an audiobook.
											Title:    "OUT OF MY MIND",
											Details: gr.BookInfoDetailsBookDetails{
												Format: "Audible Audio",
												Language: gr.BookInfoDetailsBookDetailsLanguage{
													Name: "English",
												},
											},
											PrimaryContributorEdge: gr.BookInfoPrimaryContributorEdgeBookContributorEdge{
												Node: gr.BookInfoPrimaryContributorEdgeBookContributorEdgeNodeContributor{
													LegacyId: 51942,
												},
											},
										},
									},
								},
								{
									Node: gr.BookWithWorkWorkEditionsBooksConnectionEdgesBooksEdgeNodeBook{
										BookInfo: gr.BookInfo{
											LegacyId: 6609766, // Should be included since it's a different language.
											Title:    "Some other edition",
											Details: gr.BookInfoDetailsBookDetails{
												Language: gr.BookInfoDetailsBookDetailsLanguage{
													Name: "German",
												},
											},
											PrimaryContributorEdge: gr.BookInfoPrimaryContributorEdgeBookContributorEdge{
												Node: gr.BookInfoPrimaryContributorEdgeBookContributorEdgeNodeContributor{
													LegacyId: 51942,
												},
											},
										},
									},
								},
								{
									Node: gr.BookWithWorkWorkEditionsBooksConnectionEdgesBooksEdgeNodeBook{
										BookInfo: gr.BookInfo{
											LegacyId: 6609768, // Should be excluded since the primary author doesn't match.
											Title:    "misattributed translation",
											PrimaryContributorEdge: gr.BookInfoPrimaryContributorEdgeBookContributorEdge{
												Node: gr.BookInfoPrimaryContributorEdgeBookContributorEdgeNodeContributor{
													LegacyId: 9999999999,
												},
											},
										},
									},
								},
							},
						},
					},
				}}
				return nil

			}
			if req.OpName == "GetAuthorWorks" {
				gaw, ok := res.Data.(*gr.GetAuthorWorksResponse)
				if !ok {
					panic(gaw)
				}
				gaw.GetWorksByContributor = gr.GetAuthorWorksGetWorksByContributorContributorWorksConnection{
					Edges: []gr.GetAuthorWorksGetWorksByContributorContributorWorksConnectionEdgesContributorWorksEdge{{
						Node: gr.GetAuthorWorksGetWorksByContributorContributorWorksConnectionEdgesContributorWorksEdgeNodeWork{
							Id: "kca://work/amzn1.gr.work.v1.DaUnQI3cWL066Bo8_EL8-A",
							BestBook: gr.GetAuthorWorksGetWorksByContributorContributorWorksConnectionEdgesContributorWorksEdgeNodeWorkBestBook{
								LegacyId: 6609765,
								PrimaryContributorEdge: gr.GetAuthorWorksGetWorksByContributorContributorWorksConnectionEdgesContributorWorksEdgeNodeWorkBestBookPrimaryContributorEdgeBookContributorEdge{
									Role: "Author",
									Node: gr.GetAuthorWorksGetWorksByContributorContributorWorksConnectionEdgesContributorWorksEdgeNodeWorkBestBookPrimaryContributorEdgeBookContributorEdgeNodeContributor{
										LegacyId: 51942,
									},
								},
								SecondaryContributorEdges: []gr.GetAuthorWorksGetWorksByContributorContributorWorksConnectionEdgesContributorWorksEdgeNodeWorkBestBookSecondaryContributorEdgesBookContributorEdge{},
							},
						},
					}},
				}
			}
			return nil
		}).AnyTimes()

	cache := newMemoryCache()
	getter, err := NewGRGetter(cache, gql, &http.Client{Transport: upstream}, "")
	require.NoError(t, err)

	ctrl, err := NewController(cache, getter, nil, nil)
	require.NoError(t, err)

	go ctrl.Run(t.Context())
	t.Cleanup(func() { ctrl.Shutdown(t.Context()) })

	t.Run("GetBook", func(t *testing.T) {
		bookBytes, ttl, err := ctrl.GetBook(ctx, 6609765)
		assert.NoError(t, err)
		assert.NotZero(t, ttl)

		var work workResource
		require.NoError(t, json.Unmarshal(bookBytes, &work))

		assert.Equal(t, int64(6803732), work.ForeignID)
		require.Len(t, work.Authors, 1)
		require.Len(t, work.Authors[0].Works, 1)
		assert.Equal(t, int64(51942), work.Authors[0].ForeignID)

		require.Len(t, work.Books, 1)
		assert.Equal(t, int64(6609765), work.Books[0].ForeignID)
		assert.Equal(t, int64(680606), work.Books[0].RatingSum)

		assert.Equal(t, "eng", work.Books[0].Language)
	})

	t.Run("GetWork", func(t *testing.T) {
		// Make sure our cache is empty so we actually exercise the work refresh.
		require.NoError(t, ctrl.cache.Expire(t.Context(), WorkKey(6803732)))
		require.NoError(t, ctrl.cache.Expire(t.Context(), BookKey(6609765)))

		_, _, err := ctrl.GetWork(ctx, 6803732)
		assert.NoError(t, err)

		waitForDenorm(ctrl)

		// Queue metrics can reach zero before asynchronously submitted edges
		// arrive. Observe the actual catalogue rather than a fixed sleep.
		var work workResource
		require.EventuallyWithT(t, func(collect *assert.CollectT) {
			workBytes, ttl, err := ctrl.GetWork(ctx, 6803732)
			require.NoError(collect, err)
			assert.NotZero(collect, ttl)
			require.NoError(collect, json.Unmarshal(workBytes, &work))
			require.Len(collect, work.Books, 3)
		}, 5*time.Second, 10*time.Millisecond)

		require.Len(t, work.Authors, 1)
		assert.Equal(t, int64(51942), work.Authors[0].ForeignID)
		require.Len(t, work.Authors[0].Works, 1)

		require.Len(t, work.Books, 3)
		assert.Equal(t, int64(6609765), work.Books[0].ForeignID)
		assert.Equal(t, int64(6609766), work.Books[1].ForeignID)
		assert.Equal(t, int64(6609767), work.Books[2].ForeignID)
	})

	t.Run("GetAuthor", func(t *testing.T) {
		waitForDenorm(ctrl)

		authorBytes, ttl, err := ctrl.GetAuthor(ctx, 51942)
		require.NoError(t, err)
		assert.NotZero(t, ttl)

		// author -> .Works.Authors.Works must not be null, but books can be

		var author AuthorResource
		require.NoError(t, json.Unmarshal(authorBytes, &author))

		assert.Equal(t, int64(51942), author.ForeignID)
		require.Len(t, author.Works, 1)
		require.Len(t, author.Works[0].Authors, 1)
		require.Len(t, author.Works[0].Books, 3, author.Works[0].Books)
	})
}

func TestReleaseDate(t *testing.T) {
	tests := []struct {
		given float64
		want  string
	}{
		{
			given: 715935600000,
			want:  "1992-09-08 07:00:00",
		},
		{
			// C#'s DateTime.Parse doesn't handle years before 1AD, so we omit
			// them.
			given: -73212048000000,
			want:  "",
		},
		{
			// Similarly dates after 9999 are likely typos and should be ignored.
			given: 253402329599999,
			want:  "",
		},
		{
			given: -62135596700000,
			want:  "0001-01-01 00:01:40",
		},
		{
			given: -62135596800000,
			want:  "0001-01-01 00:00:00",
		},
		{
			given: -62135596900000,
			want:  "",
		},
	}

	for _, tt := range tests {
		t.Run(fmt.Sprint(tt.given), func(t *testing.T) {
			got := releaseDate(tt.given)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestBatchError(t *testing.T) {
	// If one of our results returns a 404, the other results should still succeed.

	host := os.Getenv("GR_HOST")
	if host == "" {
		t.Skip("missing GR_HOST env var")
		return
	}

	gql, err := NewGRGQL(t.Context(), "", "", time.Second, 2, nil)
	require.NoError(t, err)

	var err1, err2 error

	wg := sync.WaitGroup{}
	wg.Go(func() {
		_, err1 = gr.GetAuthorWorks(t.Context(), gql, gr.GetWorksByContributorInput{
			Id: "kca://author/amzn1.gr.author.v1.lDq44Mxx0gBfWyqfZwEI1Q",
		}, gr.PaginationInput{Limit: 1})
	})

	wg.Go(func() {
		_, err2 = gr.GetAuthorWorks(t.Context(), gql, gr.GetWorksByContributorInput{
			Id: "kca://author",
		}, gr.PaginationInput{Limit: 1})
	})

	wg.Wait()

	assert.NoError(t, err1)

	gqlErr := &gqlerror.Error{}
	assert.ErrorAs(t, err2, &gqlErr)
}

func TestLegacyAuthorIDtoKCA(t *testing.T) {
	const xmlBody = `<?xml version="1.0" encoding="UTF-8"?>
<GoodreadsResponse>
	<author>
		<name>H.G. Wells</name>
		<books>
			<book>
				<authors>
					<author>
						<name>H.G. Wells</name>
						<uri>kca://author/amzn1.gr.author.v1.ceXeF_yU3pr4RWEaisG6LQ</uri>
					</author>
				</authors>
			</book>
		</books>
	</author>
</GoodreadsResponse>`

	t.Run("direct", func(t *testing.T) {
		c := gomock.NewController(t)
		upstreamRT := hardcover.NewMocktransport(c)
		upstreamRT.EXPECT().RoundTrip(gomock.Any()).DoAndReturn(func(r *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{},
				Body:       io.NopCloser(strings.NewReader(xmlBody)),
				Request:    r,
			}, nil
		}).Times(1)
		g, err := NewGRGetter(newMemoryCache(), nil, newTestUpstream(upstreamRT), "")
		require.NoError(t, err)

		kca, err := g.legacyAuthorIDtoKCA(t.Context(), 880695)
		require.NoError(t, err)
		assert.Equal(t, "kca://author/amzn1.gr.author.v1.ceXeF_yU3pr4RWEaisG6LQ", kca)
	})

	t.Run("byparr fallback", func(t *testing.T) {
		c := gomock.NewController(t)

		var replayed string
		byparr := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body)
			assert.NoError(t, err)
			var req byparrRequest
			assert.NoError(t, json.Unmarshal(body, &req))
			assert.Equal(t, "request.get", req.Cmd)
			replayed = req.URL

			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"status":"ok","solution":{"status":200,"response":%q}}`, xmlBody)
		}))
		t.Cleanup(byparr.Close)

		// The AWS WAF challenge answers with a 202 and an empty body.
		upstreamRT := hardcover.NewMocktransport(c)
		upstreamRT.EXPECT().RoundTrip(gomock.Any()).DoAndReturn(func(r *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusAccepted,
				Header:     http.Header{},
				Body:       io.NopCloser(strings.NewReader("")),
				Request:    r, // http.Transport sets this; the scoped URL is absolute.
			}, nil
		}).Times(1)
		g, err := NewGRGetter(newMemoryCache(), nil, newTestUpstream(upstreamRT), byparr.URL)
		require.NoError(t, err)

		kca, err := g.legacyAuthorIDtoKCA(t.Context(), 880695)
		require.NoError(t, err)
		assert.Equal(t, "kca://author/amzn1.gr.author.v1.ceXeF_yU3pr4RWEaisG6LQ", kca)
		assert.Equal(t, "https://"+_testUpstreamHost+"/author/show/880695?key="+_grkey, replayed)
	})

	t.Run("403 replays via byparr", func(t *testing.T) {
		c := gomock.NewController(t)
		byparr := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"status":"ok","solution":{"status":200,"response":%q}}`, xmlBody)
		}))
		t.Cleanup(byparr.Close)

		upstreamRT := hardcover.NewMocktransport(c)
		upstreamRT.EXPECT().RoundTrip(gomock.Any()).DoAndReturn(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("")), Request: r}, nil
		}).Times(1)
		// Wired like NewUpstream: errorProxyTransport turns the 403 into an error.
		g, err := NewGRGetter(newMemoryCache(), nil, newTestUpstream(errorProxyTransport{upstreamRT}), byparr.URL)
		require.NoError(t, err)

		kca, err := g.legacyAuthorIDtoKCA(t.Context(), 880695)
		require.NoError(t, err)
		assert.Equal(t, "kca://author/amzn1.gr.author.v1.ceXeF_yU3pr4RWEaisG6LQ", kca)
	})

	t.Run("byparr refused upstream", func(t *testing.T) {
		c := gomock.NewController(t)
		byparr := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"status":"ok","solution":{"status":403,"response":"<html>Forbidden</html>"}}`)
		}))
		t.Cleanup(byparr.Close)

		upstreamRT := hardcover.NewMocktransport(c)
		upstreamRT.EXPECT().RoundTrip(gomock.Any()).DoAndReturn(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusAccepted, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("")), Request: r}, nil
		}).Times(1)
		g, err := NewGRGetter(newMemoryCache(), nil, newTestUpstream(upstreamRT), byparr.URL)
		require.NoError(t, err)

		_, err = g.legacyAuthorIDtoKCA(t.Context(), 880695)
		assert.ErrorContains(t, err, "upstream returned 403")
	})

	t.Run("author not found", func(t *testing.T) {
		c := gomock.NewController(t)
		upstreamRT := hardcover.NewMocktransport(c)
		upstreamRT.EXPECT().RoundTrip(gomock.Any()).DoAndReturn(func(r *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{},
				Body:       io.NopCloser(strings.NewReader("author not found")),
				Request:    r,
			}, nil
		}).Times(1)
		g, err := NewGRGetter(newMemoryCache(), nil, &http.Client{Transport: upstreamRT}, "")
		require.NoError(t, err)

		_, err = g.legacyAuthorIDtoKCA(t.Context(), 30)
		var s statusErr
		require.ErrorAs(t, err, &s)
		assert.Equal(t, http.StatusNotFound, s.Status())
	})

	t.Run("page not found", func(t *testing.T) {
		c := gomock.NewController(t)
		upstreamRT := hardcover.NewMocktransport(c)
		upstreamRT.EXPECT().RoundTrip(gomock.Any()).DoAndReturn(func(r *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{},
				Body:       io.NopCloser(strings.NewReader("Page not found")),
				Request:    r,
			}, nil
		}).Times(1)
		g, err := NewGRGetter(newMemoryCache(), nil, &http.Client{Transport: upstreamRT}, "")
		require.NoError(t, err)

		_, err = g.legacyAuthorIDtoKCA(t.Context(), 69411488)
		var s statusErr
		require.ErrorAs(t, err, &s)
		assert.Equal(t, http.StatusNotFound, s.Status())
	})

	t.Run("no byparr configured", func(t *testing.T) {
		c := gomock.NewController(t)
		upstreamRT := hardcover.NewMocktransport(c)
		upstreamRT.EXPECT().RoundTrip(gomock.Any()).DoAndReturn(func(r *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusAccepted,
				Status:     "202 Accepted",
				Header:     http.Header{},
				Body:       io.NopCloser(strings.NewReader("")),
				Request:    r,
			}, nil
		}).Times(1)
		g, err := NewGRGetter(newMemoryCache(), nil, &http.Client{Transport: upstreamRT}, "")
		require.NoError(t, err)

		_, err = g.legacyAuthorIDtoKCA(t.Context(), 880695)
		assert.ErrorContains(t, err, "202 Accepted")
		assert.ErrorContains(t, err, "BYPARR_URL")
	})
}

func TestUnwrapBrowserText(t *testing.T) {
	t.Parallel()

	assert.Equal(t, `[{"q":"a&b"}]`, string(unwrapBrowserText([]byte(
		`<head><link rel="stylesheet" href="resource://content-accessible/plaintext.css"></head><body><pre>[{"q":"a&amp;b"}]</pre></body>`))))
	assert.Equal(t, `[]`, string(unwrapBrowserText([]byte(`<html><body><pre style="word-wrap: break-word">[]</pre></body></html>`))))
	assert.Equal(t, `[{"a":1}]`, string(unwrapBrowserText([]byte(`[{"a":1}]`))))
}

func TestParseLegacyAuthor(t *testing.T) {
	t.Parallel()

	const author = `<author><name>H.G. Wells</name><link>https://example.com/a</link><books><book><link>https://example.com/b</link><authors><author><name>H.G. Wells</name><link>https://example.com/a</link><uri>kca://author/x</uri></author></authors></book></books></author>`

	for name, body := range map[string]string{
		"rooted":           `<?xml version="1.0"?><GoodreadsResponse><Request><method>author_show</method></Request>` + author + `</GoodreadsResponse>`,
		"rootless":         `<Request><method>author_show</method></Request>` + author + `trailing text`,
		"starts at author": author,
		"unmatched close":  author + `</GoodreadsResponse>`,
		"trailing junk":    author + `<div><p>unclosed &nbsp; <br>`,
		"byparr replay":    "\n  <Request>\n    <authentication>true</authentication>\n  </Request>\n  " + author + "\n\n",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			a, found, err := parseLegacyAuthor([]byte(body))
			require.NoError(t, err)
			require.True(t, found)
			assert.Equal(t, "H.G. Wells", a.Name)
			require.Len(t, a.Books, 1)
			require.Len(t, a.Books[0].Book.Authors, 1)
			assert.Equal(t, "kca://author/x", a.Books[0].Book.Authors[0].Author.URI)
		})
	}

	t.Run("no author", func(t *testing.T) {
		t.Parallel()
		_, found, err := parseLegacyAuthor([]byte(`<GoodreadsResponse><Request/></GoodreadsResponse>`))
		require.NoError(t, err)
		assert.False(t, found)
	})
}

func TestGRIntegration(t *testing.T) {
	t.Parallel()

	// Sanity check that we're authorized for all relevant endpoints.
	host := os.Getenv("GR_HOST")
	if host == "" {
		t.Skip("missing GR_HOST env var")
		return
	}

	cache := newMemoryCache()

	upstream, err := NewUpstream(host, "")
	require.NoError(t, err)

	gql, err := NewGRGQL(t.Context(), "", "", time.Second, 6, nil)
	require.NoError(t, err)

	getter, err := NewGRGetter(cache, gql, upstream, os.Getenv("BYPARR_URL"))
	require.NoError(t, err)
	ctrl, err := NewController(cache, getter, nil, nil)
	go ctrl.Run(t.Context())

	require.NoError(t, err)

	t.Run("GetAuthor", func(t *testing.T) {
		t.Parallel()
		authorBytes, ttl, err := ctrl.GetAuthor(t.Context(), 4178)
		require.NoError(t, err)
		assert.NotZero(t, ttl)

		var author AuthorResource
		err = json.Unmarshal(authorBytes, &author)
		assert.NoError(t, err)

		assert.Equal(t, int64(4178), author.ForeignID)
		assert.Equal(t, "kca://author/amzn1.gr.author.v1.VfEWMQPvTR8GjRuUBKEFag", author.KCA)
	})

	t.Run("GetBook", func(t *testing.T) {
		t.Parallel()
		bookBytes, ttl, err := ctrl.GetBook(t.Context(), 394535)
		require.NoError(t, err)
		assert.NotZero(t, ttl)

		var work workResource
		err = json.Unmarshal(bookBytes, &work)
		assert.NoError(t, err)

		assert.Equal(t, int64(394535), work.Books[0].ForeignID)
	})

	t.Run("GetWork", func(t *testing.T) {
		t.Parallel()
		workBytes, ttl, err := ctrl.GetWork(t.Context(), 1930437)
		assert.NoError(t, err)
		assert.NotZero(t, ttl)

		var work workResource
		err = json.Unmarshal(workBytes, &work)
		assert.NoError(t, err)

		assert.Equal(t, int64(1930437), work.ForeignID)
	})

	t.Run("GetAuthorBooks", func(t *testing.T) {
		t.Parallel()
		iter := getter.GetAuthorBooks(t.Context(), 4178)
		gotBook := false
		for _, err := range iter {
			require.NoError(t, err)
			gotBook = true
			break
		}
		assert.True(t, gotBook)
	})

	t.Run("Search", func(t *testing.T) {
		t.Parallel()
		results, err := getter.Search(t.Context(), "the crossing")
		require.NoError(t, err)

		expected := SearchResource{
			BookID:  365990,
			BookKCA: "kca://book/amzn1.gr.book.v1.i-aa0ymWB_-ICVJYuY5Amg",
			WorkID:  1930437,
			WorkKCA: "kca://work/amzn1.gr.work.v1.2-db5Xry2nHPiqQ2OVuQ0g",
			Author: SearchResourceAuthor{
				ID:  4178,
				KCA: "kca://author/amzn1.gr.author.v1.VfEWMQPvTR8GjRuUBKEFag",
			},
		}
		assert.Contains(t, results, expected)
	})

	t.Run("Search (asin)", func(t *testing.T) {
		t.Parallel()
		results, err := getter.Search(t.Context(), "B0192CTMYG")
		require.NoError(t, err)

		expected := SearchResource{
			BookID: 61209488,
			WorkID: 4640799,
			Author: SearchResourceAuthor{
				ID: 1077326,
			},
		}
		assert.Contains(t, results, expected)
	})

	t.Run("Search (isbn)", func(t *testing.T) {
		t.Parallel()
		results, err := getter.Search(t.Context(), "9780439554930")
		require.NoError(t, err)

		expected := SearchResource{
			BookID: 3,
			WorkID: 4640799,
			Author: SearchResourceAuthor{
				ID: 1077326,
			},
		}
		assert.Contains(t, results, expected)
	})

	t.Run("Series", func(t *testing.T) {
		t.Parallel()
		series, err := getter.GetSeries(t.Context(), 40910) // Mistborn
		require.NoError(t, err)

		assert.Equal(t, "The Mistborn Saga", series.Title)
	})

	t.Run("Recommended", func(t *testing.T) {
		t.Parallel()
		recommended, err := getter.Recommendations(t.Context(), 0)
		require.NoError(t, err)
		assert.NotEmpty(t, recommended.WorkIDs)
	})
}

type gqlFunc func(context.Context, *graphql.Request, *graphql.Response) error

func (f gqlFunc) MakeRequest(ctx context.Context, req *graphql.Request, resp *graphql.Response) error {
	return f(ctx, req, resp)
}

// TestGRGetBookPrefersKCA checks that GetBook looks a book up by KCA ID when
// the mapping is known, and falls back to the legacy ID otherwise.
func TestGRGetBookPrefersKCA(t *testing.T) {
	t.Parallel()

	const bookID, kca = int64(365990), "kca://book/amzn1.gr.book.v1.i-aa0ymWB_-ICVJYuY5Amg"
	book := gr.BookWithWork{
		BookInfo: gr.BookInfo{Id: kca, LegacyId: bookID, Title: "The Crossing"},
		Work:     gr.BookWithWorkWork{LegacyId: 1930437, BestBook: gr.BookWithWorkWorkBestBook{LegacyId: bookID}},
	}

	for _, tt := range []struct {
		name     string
		remember string
		kcaErr   error
		want     []string
	}{
		{name: "unknown KCA uses legacy ID", want: []string{"GetBook"}},
		{name: "known KCA", remember: kca, want: []string{"GetBookByKCA"}},
		{name: "KCA lookup fails", remember: kca, kcaErr: errNotFound, want: []string{"GetBookByKCA", "GetBook"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var ops []string
			gql := gqlFunc(func(_ context.Context, req *graphql.Request, resp *graphql.Response) error {
				ops = append(ops, req.OpName)
				switch r := resp.Data.(type) {
				case *gr.GetBookByKCAResponse:
					if tt.kcaErr != nil {
						return tt.kcaErr
					}
					r.GetBook = gr.GetBookByKCAGetBook{BookWithWork: book}
				case *gr.GetBookResponse:
					r.GetBookByLegacyId = gr.GetBookGetBookByLegacyIdBook{BookWithWork: book}
				}
				return nil
			})
			g, err := NewGRGetter(newMemoryCache(), gql, nil, "")
			require.NoError(t, err)
			g.rememberBookKCA(t.Context(), bookID, tt.remember)

			out, workID, _, err := g.GetBook(t.Context(), bookID, nil)
			require.NoError(t, err)
			assert.NotEmpty(t, out)
			assert.Equal(t, int64(1930437), workID)
			assert.Equal(t, tt.want, ops)
		})
	}

	t.Run("KCA from an expired cache entry", func(t *testing.T) {
		t.Parallel()
		g, err := NewGRGetter(newMemoryCache(), nil, nil, "")
		require.NoError(t, err)
		cached, err := json.Marshal(mapToWorkResource(book.BookInfo, book.Work))
		require.NoError(t, err)
		assert.Equal(t, kca, g.bookKCA(t.Context(), bookID, cached))
		assert.Empty(t, g.bookKCA(t.Context(), bookID+1, cached))
	})
}

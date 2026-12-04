// Package search is a thin API layer for fulltext searching with Opensearch.
package search

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/opensearch-project/opensearch-go/v5"
	"github.com/opensearch-project/opensearch-go/v5/opensearchapi"
	requestsigner "github.com/opensearch-project/opensearch-go/v5/signer/awsv2"

	"github.com/mailstepcz/pointer"
	"github.com/mailstepcz/serr"
)

// MaxResultWindow is OpenSearch's default index.max_result_window. Regular searches
// cannot retrieve results past this position (from + size). Use scrolling for deeper
// traversal.
const MaxResultWindow = 10000

// awsDNSCacheRefresh is how often the AWS client re-resolves the endpoint, whose addresses change on a blue/green deployment of the domain.
const awsDNSCacheRefresh = 10 * time.Second

const (
	// indexNotFoundType is the OpenSearch error type of a request on a missing index.
	indexNotFoundType = "index_not_found_exception"
	// documentMissingType is the OpenSearch error type of an update of a missing document.
	documentMissingType = "document_missing_exception"
	// notFoundResult is the result of a delete of a missing document.
	notFoundResult = "not_found"
)

var (
	// ErrOpensearchRequestFailed is part of every error status OpenSearch answers a document or search request with; match [ErrDocumentNotFound], [ErrIndexNotFound] and [ErrDocumentHasNewerVersion] before it.
	ErrOpensearchRequestFailed = errors.New("OpenSearch error")
	// ErrResultWindowExceeded signifies that the requested pagination window
	// (from + size) exceeds MaxResultWindow and cannot be served by a regular search.
	ErrResultWindowExceeded = errors.New("OpenSearch result window exceeded")
	// ErrOpensearchBadRequest signifies that a JSON request for Opensearch is ill-formed.
	ErrOpensearchBadRequest = errors.New("OpenSearch bad request")
	// ErrDocumentNotFound signifies that no document was found.
	ErrDocumentNotFound = errors.New("document not found")
	// ErrIndexNotFound signifies that the index or alias the request addresses does not exist; [AliasGet] and [AliasSwitch] report a missing alias as [ErrAliasNotFound].
	ErrIndexNotFound = errors.New("index not found")
	// ErrDocumentHasNewerVersion document is already present in the index and document version is lover than the provided document.
	ErrDocumentHasNewerVersion = errors.New("document cannot be indexed, document has a newer version")

	// ErrScrollDeleteFailed represents an error from OpenSearch that scroll delete request was not successful.
	ErrScrollDeleteFailed = errors.New("OpenSearch scroll delete request failed")
	// ErrScrollNotFreed represents an error from OpenSearch when scroll delete request was
	// successful, but requested scroll was not freed.
	ErrScrollNotFreed = errors.New("OpenSearch scroll was not freed")
	// ErrScrollNotDefined OpenSearch scrollID is not defined.
	ErrScrollNotDefined = errors.New("OpenSearch scrollID is not defined")
)

// NewClient creates a new OpenSearch client that sends every request to the configured addresses; unless cfg sets them, it turns off the node discovery and node stats polling of opensearch-go.
func NewClient(ctx context.Context, cfg opensearch.Config) (*opensearchapi.Client, error) {
	if cfg.DiscoverNodesOnStart == nil {
		cfg.DiscoverNodesOnStart = new(false)
	}
	if cfg.DiscoverNodesInterval == 0 {
		cfg.DiscoverNodesInterval = -1
	}
	if cfg.NodeStatsInterval == 0 {
		cfg.NodeStatsInterval = -1
	}
	return opensearchapi.NewClient(opensearchapi.Config{Client: cfg})
}

// NewAWSClient creates a new OpenSearch client for an AWS hosted engine like [NewClient]; it re-resolves the endpoint every 10s instead of the default 60s.
func NewAWSClient(ctx context.Context, url string, awsCfg aws.Config) (*opensearchapi.Client, error) {
	signer, err := requestsigner.NewSignerWithService(awsCfg, "es")
	if err != nil {
		return nil, err
	}
	return NewClient(ctx, opensearch.Config{
		Addresses:       []string{url},
		Signer:          signer,
		DNSCacheRefresh: awsDNSCacheRefresh,
	})
}

// Index indexes a document; it returns [ErrDocumentHasNewerVersion] for a version conflict and [ErrIndexNotFound] for a missing index that auto-create does not create.
func Index[T any](ctx context.Context, cl *opensearchapi.Client, index, id string, doc *T, params ...IndexParam) error {
	return indexDoc(ctx, cl, index, id, doc, params...)
}

// IndexWithRefresh indexes a document with refresh = true parameter; it returns [ErrDocumentHasNewerVersion] for a version conflict and [ErrIndexNotFound] for a missing index that auto-create does not create.
// https://opensearch.org/docs/latest/api-reference/document-apis/index-document/#query-parameters
func IndexWithRefresh[T any](ctx context.Context, cl *opensearchapi.Client, index, id string, doc *T, params ...IndexParam) error {
	return indexDoc(ctx, cl, index, id, doc, append(params, WithIndexParamRefresh(RefreshTypeTrue))...)
}

func indexDoc[T any](ctx context.Context, cl *opensearchapi.Client, index, id string, doc *T, params ...IndexParam) error {
	// opensearch-go indexes a document without an id under a generated one
	if id == "" {
		return serr.New("unable to index document without id", serr.String("index", index))
	}

	b, err := json.Marshal(doc)
	if err != nil {
		return err
	}

	req := opensearchapi.IndexReq{
		Index: index,
		ID:    id,
		Body:  bytes.NewReader(b),
	}

	if d, ok := any(doc).(VersionedDocument); ok {
		params = append(params,
			WithIndexParamVersion(d.Version()),
			WithIndexParamVersionType(d.VersionType()),
		)
	}

	if len(params) != 0 {
		var indexParams opensearchapi.IndexParams
		for _, param := range params {
			param(&indexParams)
		}
		req.Params = &indexParams
	}

	resp, err := cl.Document.Index(ctx, req)
	if err != nil {
		return writeError(resp.Inspect(), err)
	}
	return nil
}

// Update updates a document; it returns [ErrDocumentNotFound] for a missing document, [ErrIndexNotFound] for a missing index that auto-create does not create, and [ErrDocumentHasNewerVersion] for a version conflict.
func Update[T any](ctx context.Context, cl *opensearchapi.Client, index, id string, doc *T, opts ...UpdateOption) error {
	b, err := json.Marshal(doc)
	if err != nil {
		return err
	}

	var params *opensearchapi.UpdateParams
	// apply all options
	if len(opts) > 0 {
		params = new(opensearchapi.UpdateParams)
		for _, opt := range opts {
			opt(params)
		}
	}

	return updateDoc(ctx, cl, opensearchapi.UpdateReq{Index: index, ID: id, BodyReader: bytes.NewReader(b), Params: params})
}

// UpdateWithRefresh updates a document with refresh = true parameter; it returns [ErrDocumentNotFound] for a missing document, [ErrIndexNotFound] for a missing index that auto-create does not create, and [ErrDocumentHasNewerVersion] for a version conflict.
// https://opensearch.org/docs/latest/api-reference/document-apis/update-document/#query-parameters
func UpdateWithRefresh[T any](ctx context.Context, cl *opensearchapi.Client, index, id string, doc *T) error {
	b, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	return updateDoc(ctx, cl, opensearchapi.UpdateReq{Index: index, ID: id, BodyReader: bytes.NewReader(b), Params: &opensearchapi.UpdateParams{Refresh: string(RefreshTypeTrue)}})
}

// UpdatePartial updates only specified fields on document; it returns [ErrDocumentNotFound] for a missing document, [ErrIndexNotFound] for a missing index that auto-create does not create, and [ErrDocumentHasNewerVersion] for a version conflict.
func UpdatePartial(ctx context.Context, cl *opensearchapi.Client, index, id string, partialDoc map[string]any) error {
	return updatePartialDoc(ctx, cl, index, id, partialDoc, nil)
}

// UpdatePartialWithRefresh updates only specified fields on document with refresh = true parameter; it returns [ErrDocumentNotFound] for a missing document, [ErrIndexNotFound] for a missing index that auto-create does not create, and [ErrDocumentHasNewerVersion] for a version conflict.
// https://opensearch.org/docs/latest/api-reference/document-apis/update-document/#query-parameters
func UpdatePartialWithRefresh(ctx context.Context, cl *opensearchapi.Client, index, id string, partialDoc map[string]any) error {
	return updatePartialDoc(ctx, cl, index, id, partialDoc, &opensearchapi.UpdateParams{Refresh: string(RefreshTypeTrue)})
}

func updatePartialDoc(ctx context.Context, cl *opensearchapi.Client, index, id string, partialDoc map[string]any, params *opensearchapi.UpdateParams) error {
	b, err := json.Marshal(partialDoc)
	if err != nil {
		return err
	}
	return updateDoc(ctx, cl, opensearchapi.UpdateReq{Index: index, ID: id, Body: &opensearchapi.UpdateBody{Doc: b}, Params: params})
}

func updateDoc(ctx context.Context, cl *opensearchapi.Client, req opensearchapi.UpdateReq) error {
	resp, err := cl.Update(ctx, req)
	if err != nil {
		return writeError(resp.Inspect(), err)
	}
	return nil
}

// Delete deletes a document; it returns [ErrDocumentNotFound] when the document does not exist and [ErrIndexNotFound] when its index does not.
func Delete(ctx context.Context, cl *opensearchapi.Client, index, id string) error {
	return deleteDoc(ctx, cl, index, id, nil)
}

// DeleteWithRefresh deletes a document with refresh = true parameter; it returns [ErrDocumentNotFound] when the document does not exist and [ErrIndexNotFound] when its index does not.
// https://opensearch.org/docs/latest/api-reference/document-apis/delete-document/#query-parameters
func DeleteWithRefresh(ctx context.Context, cl *opensearchapi.Client, index, id string) error {
	return deleteDoc(ctx, cl, index, id, &opensearchapi.DeleteParams{Refresh: string(RefreshTypeTrue)})
}

func deleteDoc(ctx context.Context, cl *opensearchapi.Client, index, id string, params *opensearchapi.DeleteParams) error {
	resp, err := cl.Document.Delete(ctx, opensearchapi.DeleteReq{
		Index:  index,
		ID:     id,
		Params: params,
	})
	if err != nil {
		return requestError(resp.Inspect(), err)
	}
	return nil
}

// Get gets a document; it returns [ErrDocumentNotFound] when the document does not exist and [ErrIndexNotFound] when its index does not.
func Get[T any](ctx context.Context, cl *opensearchapi.Client, index, id string) (*T, error) {
	sresp, err := cl.Document.Get(ctx, opensearchapi.GetReq{
		Index: index,
		ID:    id,
	})
	if err != nil {
		return nil, requestError(sresp.Inspect(), err)
	}
	if !sresp.Found {
		return nil, ErrDocumentNotFound
	}
	var doc T
	if err := json.Unmarshal(sresp.Source, &doc); err != nil {
		return nil, err
	}
	return &doc, err
}

// Search searches for documents.
// The orderBy argument is the column by which to order the results. A hyphen at its beginning signifies descending order.
// It returns [ErrIndexNotFound] for a missing index.
func Search[T any](ctx context.Context, cl *opensearchapi.Client, index string, expr Expr, orderBy string, pag *Pagination) ([]IDedDocument[T], int, error) {
	query, err := buildQuery(expr, orderBy, pag)
	if err != nil {
		return nil, 0, err
	}

	b, err := json.Marshal(query)
	if err != nil {
		return nil, 0, err
	}

	osResp, err := cl.Search(ctx, &opensearchapi.SearchReq{
		Indices:    []string{index},
		BodyReader: bytes.NewReader(b),
	})
	if err != nil {
		return nil, 0, requestError(osResp.Inspect(), err)
	}

	total, err := totalHits(osResp.Hits.Total)
	if err != nil {
		return nil, 0, err
	}

	docs, err := mapDocs[T](osResp.Hits.Hits)
	if err != nil {
		return nil, 0, err
	}

	return docs, total, nil
}

// Scroll starts new scroll on given index; it returns [ErrIndexNotFound] for a missing index.
func Scroll[T any](ctx context.Context, cl *opensearchapi.Client, index string, expr Expr, orderBy string, size int, scrollWindow time.Duration) (*Scroller[T], error) {
	res, err := StartScroll[T](ctx, cl, index, expr, orderBy, size, scrollWindow)
	if err != nil {
		return nil, err
	}
	return newScroller(res, cl, scrollWindow), nil
}

// StartScroll starts a scroll returning batches of size, kept alive for scrollWindow after each request; free it with [StopScroll] when done.
// It returns [ErrIndexNotFound] for a missing index; a failed start clears the scroll it opened and joins an error of that clear.
func StartScroll[T any](ctx context.Context, cl *opensearchapi.Client, index string, expr Expr, orderBy string, size int, scrollWindow time.Duration) (*ScrollResponse[T], error) {
	resp, openedScrollID, err := openScroll[T](ctx, cl, index, expr, orderBy, size, scrollWindow)
	if err != nil {
		// the caller gets no id to clear the scroll the failed start opened
		if openedScrollID != nil {
			if stopErr := StopScroll(ctx, cl, *openedScrollID); stopErr != nil {
				err = errors.Join(err, stopErr)
			}
		}
		return nil, err
	}
	return resp, nil
}

// NextScroll returns the next batch of results and the scroll id, which can change; free the scroll with [StopScroll] when done.
func NextScroll[T any](ctx context.Context, cl *opensearchapi.Client, scrollID string, scrollWindow time.Duration) (*ScrollResponse[T], error) {
	osResponse, err := cl.Scroll.Get(ctx, opensearchapi.ScrollReq{
		// a long scroll id in the path may exceed the URL length limit
		Body: &opensearchapi.ScrollBody{ScrollID: &scrollID},
		Params: &opensearchapi.ScrollParams{
			Scroll: scrollWindow,
		},
	})
	if err != nil {
		return nil, requestError(osResponse.Inspect(), err)
	}

	if osResponse.ScrollID == nil {
		return nil, ErrScrollNotDefined
	}

	total, err := totalHits(osResponse.Hits.Total)
	if err != nil {
		return nil, err
	}

	docs, err := mapDocs[T](osResponse.Hits.Hits)
	if err != nil {
		return nil, err
	}

	return &ScrollResponse[T]{
		Docs:     docs,
		ScrollID: *osResponse.ScrollID,
		Total:    total,
	}, nil

}

// StopScroll frees up resources tied up to given scroll.
func StopScroll(ctx context.Context, cl *opensearchapi.Client, scrollID string) error {
	osResponse, err := cl.Scroll.Delete(ctx, &opensearchapi.ClearScrollReq{
		// a long scroll id in the path may exceed the URL length limit
		Body: &opensearchapi.ClearScrollBody{ScrollID: new(opensearchapi.NewScrollIDsFromString(scrollID))},
	})
	if err != nil {
		return requestError(osResponse.Inspect(), err)
	}

	if !osResponse.Succeeded {
		return serr.Wrap("", ErrScrollDeleteFailed, serr.String("scrollID", scrollID))
	}

	// a scroll holds a search context on every shard, num_freed counts them
	if osResponse.NumFreed == 0 {
		return serr.Wrap("", ErrScrollNotFreed, serr.String("scrollID", scrollID))
	}

	return nil
}

// openScroll opens a scroll and reads its first batch; it returns the id of the opened scroll on an error too and does not clear it.
func openScroll[T any](ctx context.Context, cl *opensearchapi.Client, index string, expr Expr, orderBy string, size int, scrollWindow time.Duration) (*ScrollResponse[T], *string, error) {
	query, err := buildQuery(expr, orderBy, nil)
	if err != nil {
		return nil, nil, err
	}

	query.Size = &size

	b, err := json.Marshal(query)
	if err != nil {
		return nil, nil, err
	}

	osResponse, err := cl.Search(ctx, &opensearchapi.SearchReq{
		Indices:    []string{index},
		BodyReader: bytes.NewReader(b),
		Params: &opensearchapi.SearchParams{
			Scroll: scrollWindow,
		},
	})
	if err != nil {
		// a search with failed shards still opens the scroll
		return nil, osResponse.ScrollID, requestError(osResponse.Inspect(), err)
	}

	if osResponse.ScrollID == nil {
		return nil, nil, ErrScrollNotDefined
	}

	total, err := totalHits(osResponse.Hits.Total)
	if err != nil {
		return nil, osResponse.ScrollID, err
	}

	docs, err := mapDocs[T](osResponse.Hits.Hits)
	if err != nil {
		return nil, osResponse.ScrollID, err
	}

	return &ScrollResponse[T]{
		Docs:     docs,
		Total:    total,
		ScrollID: *osResponse.ScrollID,
	}, osResponse.ScrollID, nil
}

// requestError returns [osError] of a request OpenSearch answered with an error status and err of any other failed request, e.g. a transport or partial-failure error.
func requestError(insp opensearchapi.Inspect, err error) error {
	if insp.Response != nil && insp.Response.IsError() {
		return osError(insp.Response)
	}
	return err
}

// writeError is [requestError] of an index or update request; it adds [ErrDocumentHasNewerVersion] to a version conflict.
func writeError(insp opensearchapi.Inspect, err error) error {
	if insp.Response != nil && insp.Response.StatusCode == http.StatusConflict {
		return errors.Join(ErrDocumentHasNewerVersion, osError(insp.Response))
	}
	return requestError(insp, err)
}

func osError(resp *opensearch.Response) error {
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	errs := []error{ErrOpensearchRequestFailed}
	if resp.StatusCode == http.StatusNotFound {
		if notFoundErr := notFoundSentinel(b); notFoundErr != nil {
			errs = append(errs, notFoundErr)
		}
	}
	return serr.WrapMulti("search failed", errs, serr.Int("statusCode", resp.StatusCode), serr.String("body", string(b)))
}

// notFoundSentinel returns [ErrDocumentNotFound] or [ErrIndexNotFound] when a 404 response body names what is missing.
func notFoundSentinel(body []byte) error {
	var structErr opensearch.StructError
	if json.Unmarshal(body, &structErr) == nil {
		switch structErr.Err.Type {
		case indexNotFoundType:
			return ErrIndexNotFound
		case documentMissingType:
			return ErrDocumentNotFound
		}
	}

	// a get or delete of a missing document answers with a document body, not an error
	var docResp struct {
		Error  json.RawMessage `json:"error"`
		Found  *bool           `json:"found"`
		Result string          `json:"result"`
	}
	if json.Unmarshal(body, &docResp) == nil && docResp.Error == nil && ((docResp.Found != nil && !*docResp.Found) || docResp.Result == notFoundResult) {
		return ErrDocumentNotFound
	}
	return nil
}

// withIndexNotFound joins [ErrIndexNotFound] to an error whose [opensearch.StructError] reports a missing index.
func withIndexNotFound(err error) error {
	if structErr, ok := errors.AsType[*opensearch.StructError](err); ok && structErr.Err.Type == indexNotFoundType {
		return errors.Join(ErrIndexNotFound, err)
	}
	return err
}

func mapDocs[T any](hits []opensearchapi.SearchHit) ([]IDedDocument[T], error) {
	docs := make([]IDedDocument[T], 0, len(hits))
	for _, h := range hits {
		var doc T
		if err := json.Unmarshal(h.Source, &doc); err != nil {
			return nil, err
		}
		docs = append(docs, IDedDocument[T]{
			ID:       stringValue(h.ID),
			Document: &doc,
		})
	}

	return docs, nil
}

// totalHits returns the hit count of a search or scroll response, 0 when the response has none.
func totalHits(total *opensearchapi.SearchHitsMetadataTotal) (int, error) {
	if total == nil {
		return 0, nil
	}
	hits, err := total.TotalHits()
	if err != nil {
		return 0, serr.Wrap("reading total hits", err)
	}
	return int(hits.Value), nil
}

// stringValue returns the string p points to, "" for nil.
func stringValue(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

func buildQuery(expr Expr, orderBy string, pag *Pagination) (*searchQuery, error) {
	maps, err := expr.Map(OpenSearch)
	if err != nil {
		return nil, err
	}
	if m, ok := maps.(Map); ok {
		maps = []Map{m} // the "must" attribute shall be an array
	}
	arr, ok := maps.([]Map)
	if !ok {
		return nil, fmt.Errorf("%w %T", ErrOpensearchBadRequest, maps)
	}

	q := searchQuery{
		Query: searchBool{
			Bool: searchMust{
				Must: arr,
			},
		},
		Sort: nil,
		From: nil,
		Size: nil,
	}
	if orderBy != "" {
		dir := "asc"
		if orderBy[0] == '-' {
			dir = "desc"
			orderBy = orderBy[1:]
		}
		field := orderBy
		q.Sort = []map[string]any{
			{
				field: map[string]string{
					"order": dir,
				},
			},
		}
	}
	if pag != nil {
		if pag.From+pag.Size > MaxResultWindow {
			return nil, serr.Wrap("", ErrResultWindowExceeded,
				serr.Int("fromOffset", pag.From),
				serr.Int("size", pag.Size),
				serr.Int("maxResultWindow", MaxResultWindow))
		}
		q.From = &pag.From
		q.Size = &pag.Size
	}

	return &q, nil
}

// Pagination contains the offset and limit for searches.
type Pagination struct {
	From int
	Size int
}

// Convertor provides a [Convert] method to convert the document into a domain object.
type Convertor[T any] interface {
	Convert(string) (*T, error)
}

// IDedDocument is an IDed document.
type IDedDocument[T any] struct {
	ID       string
	Document *T
}

// ScrollResponse represents scroll response.
type ScrollResponse[T any] struct {
	Docs     []IDedDocument[T]
	ScrollID string
	Total    int
}

// Convert converts a document conforming to [Convertor] into a domain object.
func Convert[T any, D any, PD interface {
	pointer.Pointer[D]
	Convertor[T]
}](doc IDedDocument[D]) (*T, error) {
	return PD(doc.Document).Convert(doc.ID)
}

type searchQuery struct {
	Query searchBool       `json:"query"`
	Sort  []map[string]any `json:"sort,omitempty"`
	From  *int             `json:"from,omitempty"`
	Size  *int             `json:"size,omitempty"`
}

type searchBool struct {
	Bool searchMust `json:"bool"`
}

type searchMust struct {
	Must any `json:"must"`
}

// UpdateOption allows customization of Update behavior.
type UpdateOption func(*opensearchapi.UpdateParams)

// WithRefresh sets the refresh flag to "true".
// https://opensearch.org/docs/latest/api-reference/document-apis/update-document/#query-parameters
func WithRefresh() UpdateOption {
	return func(p *opensearchapi.UpdateParams) {
		p.Refresh = "true"
	}
}

// WithRetryOnConflict sets how many times the update should be retried on conflict.
func WithRetryOnConflict(n int) UpdateOption {
	return func(p *opensearchapi.UpdateParams) {
		p.RetryOnConflict = n
	}
}

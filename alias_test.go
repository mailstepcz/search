package search

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/opensearch-project/opensearch-go/v5"
	"github.com/opensearch-project/opensearch-go/v5/opensearchapi"
	"github.com/stretchr/testify/require"
)

func TestAliasGet(t *testing.T) {
	t.Run("the alias is looked up with the alias named as the index", func(t *testing.T) {
		ctx := t.Context()
		req := require.New(t)

		var path string
		cl := newFakeAPIClient(t, func(r *http.Request) (int, string) {
			path = r.URL.Path
			return http.StatusOK, `{"products-1": {"aliases": {"products": {}}}}`
		})

		alias, err := AliasGet(ctx, cl, "products")
		req.NoError(err)
		req.Equal("/products/_alias/products", path)
		req.Equal(&Alias{Name: "products", Index: "products-1"}, alias)
	})

	t.Run("a missing alias - should fail", func(t *testing.T) {
		ctx := t.Context()
		req := require.New(t)

		cl := newFakeAPIClient(t, func(*http.Request) (int, string) {
			return http.StatusNotFound, `{"error": "alias [products] missing", "status": 404}`
		})

		_, err := AliasGet(ctx, cl, "products")
		req.ErrorIs(err, ErrAliasNotFound)
	})

	t.Run("an alias on two indices - should fail", func(t *testing.T) {
		ctx := t.Context()
		req := require.New(t)

		cl := newFakeAPIClient(t, func(*http.Request) (int, string) {
			return http.StatusOK, `{"products-1": {"aliases": {"products": {}}}, "products-2": {"aliases": {"products": {}}}}`
		})

		_, err := AliasGet(ctx, cl, "products")
		req.ErrorContains(err, "unexpected index count for alias")
		req.NotErrorIs(err, ErrAliasNotFound)
	})

	t.Run("a forbidden lookup is not reported as a missing alias - should fail", func(t *testing.T) {
		ctx := t.Context()
		req := require.New(t)

		cl := newFakeAPIClient(t, func(*http.Request) (int, string) {
			return http.StatusForbidden, `{"error": {"root_cause": [{"type": "security_exception", "reason": "no permissions"}], "type": "security_exception", "reason": "no permissions"}, "status": 403}`
		})

		_, err := AliasGet(ctx, cl, "products")
		req.Error(err)
		req.NotErrorIs(err, ErrAliasNotFound)
	})
}

func TestAliasSwitch(t *testing.T) {
	t.Run("the alias moves from the old index to the new one in one request", func(t *testing.T) {
		ctx := t.Context()
		req := require.New(t)

		var aliasesBody string
		cl := newFakeAPIClient(t, func(r *http.Request) (int, string) {
			if r.Method == http.MethodGet {
				return http.StatusOK, `{"products-1": {"aliases": {"products": {}}}}`
			}
			b, err := io.ReadAll(r.Body)
			if err != nil {
				return http.StatusInternalServerError, err.Error()
			}
			aliasesBody = string(b)
			return http.StatusOK, `{"acknowledged": true}`
		})

		req.NoError(AliasSwitch(ctx, cl, "products", "products-2"))
		req.JSONEq(`{"actions": [{"add": {"index": "products-2", "alias": "products"}}, {"remove": {"index": "products-1", "alias": "products", "must_exist": true}}]}`, aliasesBody)
	})

	t.Run("a switch that lost the race to another switch - should fail", func(t *testing.T) {
		ctx := t.Context()
		req := require.New(t)

		cl := newFakeAPIClient(t, func(r *http.Request) (int, string) {
			if r.Method == http.MethodGet {
				return http.StatusOK, `{"products-1": {"aliases": {"products": {}}}}`
			}
			return http.StatusNotFound, `{"error": {"root_cause": [{"type": "aliases_not_found_exception", "reason": "aliases [products] missing"}], "type": "aliases_not_found_exception", "reason": "aliases [products] missing"}, "status": 404}`
		})

		err := AliasSwitch(ctx, cl, "products", "products-2")
		req.ErrorIs(err, ErrAliasMoved)
	})
}

func TestAliasSwitchFrom(t *testing.T) {
	t.Run("the alias moves from the given old index without looking the alias up", func(t *testing.T) {
		ctx := t.Context()
		req := require.New(t)

		var requests []string
		var aliasesBody string
		cl := newFakeAPIClient(t, func(r *http.Request) (int, string) {
			requests = append(requests, r.Method+" "+r.URL.Path)
			if r.Method != http.MethodPost {
				return http.StatusInternalServerError, `{}`
			}
			b, err := io.ReadAll(r.Body)
			if err != nil {
				return http.StatusInternalServerError, err.Error()
			}
			aliasesBody = string(b)
			return http.StatusOK, `{"acknowledged": true}`
		})

		req.NoError(AliasSwitchFrom(ctx, cl, "products", "products-1", "products-2"))
		req.Equal([]string{"POST /_aliases"}, requests)
		req.JSONEq(`{"actions": [{"add": {"index": "products-2", "alias": "products"}}, {"remove": {"index": "products-1", "alias": "products", "must_exist": true}}]}`, aliasesBody)
	})

	t.Run("the alias no longer on the old index - should fail", func(t *testing.T) {
		ctx := t.Context()
		req := require.New(t)

		cl := newFakeAPIClient(t, func(*http.Request) (int, string) {
			return http.StatusNotFound, `{"error": {"root_cause": [{"type": "aliases_not_found_exception", "reason": "aliases [products] missing"}], "type": "aliases_not_found_exception", "reason": "aliases [products] missing"}, "status": 404}`
		})

		err := AliasSwitchFrom(ctx, cl, "products", "products-1", "products-2")
		req.ErrorIs(err, ErrAliasMoved)
		req.NotErrorIs(err, ErrAliasNotFound)
	})

	t.Run("the old index already deleted - should fail", func(t *testing.T) {
		ctx := t.Context()
		req := require.New(t)

		cl := newFakeAPIClient(t, func(*http.Request) (int, string) {
			return http.StatusNotFound, `{"error": {"root_cause": [{"type": "index_not_found_exception", "reason": "no such index [products-1]", "index": "products-1"}], "type": "index_not_found_exception", "reason": "no such index [products-1]", "index": "products-1"}, "status": 404}`
		})

		err := AliasSwitchFrom(ctx, cl, "products", "products-1", "products-2")
		req.ErrorIs(err, ErrAliasMoved)
		req.NotErrorIs(err, ErrIndexNotFound)
	})

	t.Run("a missing new index is not reported as a moved alias - should fail", func(t *testing.T) {
		ctx := t.Context()
		req := require.New(t)

		cl := newFakeAPIClient(t, func(*http.Request) (int, string) {
			return http.StatusNotFound, `{"error": {"root_cause": [{"type": "index_not_found_exception", "reason": "no such index [products-2]", "index": "products-2"}], "type": "index_not_found_exception", "reason": "no such index [products-2]", "index": "products-2"}, "status": 404}`
		})

		err := AliasSwitchFrom(ctx, cl, "products", "products-1", "products-2")
		req.ErrorIs(err, ErrIndexNotFound)
		req.NotErrorIs(err, ErrAliasMoved)
	})

	t.Run("the new index is missing - should fail", func(t *testing.T) {
		ctx := t.Context()
		req := require.New(t)

		// two requests go to OpenSearch: the lookup of the alias, then its switch
		cl := newFakeAPIClient(t, func(r *http.Request) (int, string) {
			if r.URL.Path == "/products/_alias/products" {
				return http.StatusOK, `{"products-1": {"aliases": {"products": {}}}}`
			}
			return http.StatusNotFound, missingIndexBody
		})

		req.ErrorIs(AliasSwitch(ctx, cl, "products", "products-2"), ErrIndexNotFound)
	})
}

func TestAliasSet(t *testing.T) {
	t.Run("the index is missing - should fail", func(t *testing.T) {
		ctx := t.Context()
		req := require.New(t)

		cl := newFakeAPIClient(t, func(*http.Request) (int, string) {
			return http.StatusNotFound, missingIndexBody
		})

		req.ErrorIs(AliasSet(ctx, cl, "products-2", "products"), ErrIndexNotFound)
	})

	t.Run("a forbidden request is not reported as a missing index - should fail", func(t *testing.T) {
		ctx := t.Context()
		req := require.New(t)

		cl := newFakeAPIClient(t, func(*http.Request) (int, string) {
			return http.StatusForbidden, forbiddenBody
		})

		err := AliasSet(ctx, cl, "products-2", "products")
		req.Error(err)
		req.NotErrorIs(err, ErrIndexNotFound)
	})
}

// healthCheckBody answers the health checks of the client.
const healthCheckBody = `{"name":"node-1","cluster_name":"test","version":{"number":"3.7.0","distribution":"opensearch"}}`

func newFakeAPIClient(t *testing.T, respond func(r *http.Request) (int, string)) *opensearchapi.Client {
	t.Helper()

	cl, err := NewClient(t.Context(), opensearch.Config{
		Addresses: []string{"http://localhost:9200"},
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			statusCode, body := http.StatusOK, healthCheckBody
			// the client checks the node on its own with GET / and GET /_cluster/health
			if r.URL.Path != "/" && r.URL.Path != "/_cluster/health" {
				statusCode, body = respond(r)
			}
			return &http.Response{
				StatusCode: statusCode,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader(body)),
			}, nil
		}),
	})
	require.NoError(t, err)
	return cl
}

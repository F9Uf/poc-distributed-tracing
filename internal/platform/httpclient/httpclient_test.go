package httpclient_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/F9Uf/poc-distributed-tracing/internal/platform/httpclient"
)

func TestPostJSONSendsBodyAndReturnsStatus(t *testing.T) {
	var gotBody, gotType, gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		gotBody, gotType, gotPath = string(b), r.Header.Get("Content-Type"), r.URL.Path
		w.WriteHeader(http.StatusConflict)
	}))
	defer srv.Close()

	c := httpclient.New(srv.URL + "/")
	status, err := c.PostJSON(context.Background(), "/a/b", map[string]any{"k": "v"})
	if err != nil {
		t.Fatal(err)
	}
	if status != http.StatusConflict || gotPath != "/a/b" || gotType != "application/json" || gotBody != `{"k":"v"}` {
		t.Fatalf("status=%d path=%q type=%q body=%q", status, gotPath, gotType, gotBody)
	}
}

func TestPostJSONReturnsTransportError(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close()
	if _, err := httpclient.New(url).PostJSON(context.Background(), "/x", nil); err == nil {
		t.Fatal("want error for unreachable server")
	}
}

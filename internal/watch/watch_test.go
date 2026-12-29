package watch

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestThePageIsServedOnLoopbackAlone(t *testing.T) {
	for _, at := range []string{"0.0.0.0:4712", ":4712", "10.0.0.1:4712", "[::]:4712"} {
		if err := (&Server{}).Serve(context.Background(), at); err == nil || !strings.Contains(err.Error(), "loopback") {
			t.Errorf("%s: %v", at, err)
		}
	}
}

// Another site's page can have a browser ask this one. It must not split
// shards, nor read what they hold.
func TestAnotherSiteIsTurnedAway(t *testing.T) {
	reached := false
	page := guarded(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { reached = true }))
	for _, c := range []struct {
		method, host, header string
		in                   bool
	}{
		{"GET", "127.0.0.1:4712", "", true},
		{"GET", "localhost:4712", "", true},
		{"GET", "evil.example:4712", "", false}, // a name that was made to point here
		{"POST", "127.0.0.1:4712", "page", true},
		{"POST", "127.0.0.1:4712", "", false}, // a form of another site
		{"POST", "evil.example", "page", false},
	} {
		reached = false
		r := httptest.NewRequest(c.method, "/split", nil)
		r.Host = c.host
		if c.header != "" {
			r.Header.Set("X-Planarian", c.header)
		}
		page.ServeHTTP(httptest.NewRecorder(), r)
		if reached != c.in {
			t.Errorf("%s from %s with %q: let in %v", c.method, c.host, c.header, reached)
		}
	}
}

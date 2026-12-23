package oauth

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/prefectlabs/fastmcp-go/auth/ssrf"
	"github.com/prefectlabs/fastmcp-go/store"
)

// These tests measure the live heap, so none of them is parallel.

// liveHeap is the size of what the program still holds.
func liveHeap() int64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc) //nolint:gosec // G115: a heap fits an int64.
}

// checkHeld fails when keep has grown by more than limit bytes since base,
// and logs by how much.
func checkHeld(t *testing.T, base, limit int64, keep any) {
	t.Helper()
	held := liveHeap() - base
	runtime.KeepAlive(keep)
	t.Logf("held %.1f MiB", float64(held)/(1<<20))
	if held > limit {
		t.Errorf("held %d bytes, want at most %d", held, limit)
	}
}

// failedHost refuses every request with an error as long as its URL.
func failedHost(_ context.Context, rawURL string, _ http.Header, _ ...int) (*ssrf.Response, error) {
	return nil, fmt.Errorf("%w: HTTP 404 fetching %s", ssrf.ErrFetch, rawURL)
}

func TestTokenRequestsWithLongClientIDsHoldNoMemory(t *testing.T) { //nolint:paralleltest // It measures the heap.
	calls := 0
	m := NewCIMDManager(CIMDOptions{Logger: discardLogger(), Fetcher: &CIMDFetcher{send: func(ctx context.Context, rawURL string, h http.Header, s ...int) (*ssrf.Response, error) {
		calls++
		return failedHost(ctx, rawURL, h, s...)
	}}})
	p, err := NewProvider(NewStoreBackend(store.NewMemory(), StoreBackendOptions{}), Options{BaseURL: "https://server.example.com", CIMD: m})
	if err != nil {
		t.Fatal(err)
	}
	h := routesOf(t, p)
	base := liveHeap()
	for i := range 1000 {
		id := "https://evil.example/" + strconv.Itoa(i) + "/" + strings.Repeat("x", 60<<10)
		if rec := serveCIMD(t, h, http.MethodPost, "/token", url.Values{"grant_type": {"refresh_token"}, "refresh_token": {"r"}, "client_id": {id}}); rec.Code != http.StatusUnauthorized {
			t.Fatalf("token = %d %q", rec.Code, rec.Body.String())
		}
	}
	checkHeld(t, base, 1<<20, m)
	if calls != 0 {
		t.Errorf("fetched %d documents, want none", calls)
	}
}

func TestRememberedFailuresHoldLittleMemory(t *testing.T) { //nolint:paralleltest // It measures the heap.
	f := &CIMDFetcher{send: failedHost}
	base := liveHeap()
	for i := range 1100 {
		id := "https://evil.example/" + strconv.Itoa(i) + "/"
		_, _ = f.Fetch(t.Context(), id+strings.Repeat("x", 2048-len(id)))
	}
	checkHeld(t, base, 4<<20, f)
}

// An expired failure goes at the next fetch, however few there are.
func TestExpiredFailuresAreForgotten(t *testing.T) {
	t.Parallel()
	clock := newTestClock()
	f := &CIMDFetcher{Now: clock.Now, send: failedHost}
	for i := range 100 {
		_, _ = f.Fetch(t.Context(), "https://evil.example/"+strconv.Itoa(i))
	}
	clock.Advance(cimdFailureLifetime)
	_, _ = f.Fetch(t.Context(), "https://evil.example/last")
	if len(f.failures) != 1 {
		t.Errorf("remembered %d failures, want 1", len(f.failures))
	}
}

func TestTheDocumentCacheHoldsLittleMemory(t *testing.T) { //nolint:paralleltest // It measures the heap.
	cases := map[string]struct {
		pad    int
		etag   int
		member string
	}{
		"a URL padded with slashes": {pad: 60 << 10},
		"long validators":           {etag: 60 << 10},
		"lists of empty strings":    {pad: 1500, etag: 1024, member: `"contacts": ["",` + strings.Repeat(`"",`, 800) + `""]`},
	}
	for name, c := range cases { //nolint:paralleltest // It measures the heap.
		t.Run(name, func(t *testing.T) {
			f := &CIMDFetcher{send: func(_ context.Context, rawURL string, _ http.Header, _ ...int) (*ssrf.Response, error) {
				doc := documentFor(strings.TrimRight(rawURL, "/"))
				if c.member != "" {
					doc = withMember(doc, c.member)
				}
				return &ssrf.Response{Body: []byte(doc), StatusCode: http.StatusOK, Header: http.Header{"Etag": {strings.Repeat("e", c.etag)}, "Last-Modified": {strings.Repeat("e", c.etag)}, "Cache-Control": {"max-age=999999999"}}}, nil
			}}
			base := liveHeap()
			for i := range 1000 {
				_, _ = f.Fetch(t.Context(), "https://evil.example/"+strconv.Itoa(i)+strings.Repeat("/", c.pad))
			}
			checkHeld(t, base, 32<<20, f)
		})
	}
}

func TestReplayProtectionHoldsNoAssertionText(t *testing.T) { //nolint:paralleltest // It measures the heap.
	m := NewCIMDManager(CIMDOptions{Logger: discardLogger()})
	long := strings.Repeat("j", 45000)
	base := liveHeap()
	for i := range 5000 {
		if err := m.replay.remember(t.Context(), "https://evil.example/"+strconv.Itoa(i/1000), strconv.Itoa(i)+long, 1e12, 1); err != nil {
			t.Fatal(err)
		}
	}
	checkHeld(t, base, 4<<20, m)
}

// The most a replay cache holds: its whole room, each jti from a client of
// its own.
func TestAFullReplayCacheHoldsLittleMemory(t *testing.T) { //nolint:paralleltest // It measures the heap.
	m := NewCIMDManager(CIMDOptions{Logger: discardLogger()})
	base := liveHeap()
	for i := range cimdMaxJTIs + 1 {
		id := "https://evil.example/" + strconv.Itoa(i)
		if err := m.replay.remember(t.Context(), id+strings.Repeat("x", 500), "j", 1e12, 1); err != nil {
			t.Fatal(err)
		}
	}
	checkHeld(t, base, 64<<20, m)
}

// An anonymous request for a code or a registration stores a record, so
// what one record may hold is bounded.
func TestStoredAuthorizationRecordsAreBounded(t *testing.T) {
	t.Parallel()
	long := strings.Repeat("x", 60<<10)
	authorize := func(name, value string) url.Values {
		q := url.Values{"response_type": {"code"}, "client_id": {"pub"}, "redirect_uri": {"http://localhost:3000/cb"}, "code_challenge": {"c"}, "code_challenge_method": {"S256"}}
		q.Set(name, value)
		return q
	}
	cases := map[string]url.Values{
		"code_challenge": authorize("code_challenge", long),
		"scope":          authorize("scope", strings.Repeat("read ", 10000)+"read"),
		"resource":       authorize("resource", "https://server.example.com/"+strings.Repeat("./", 10000)+"mcp"),
		"state":          authorize("state", long),
	}
	for name, form := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := &recordingStore{Memory: store.NewMemory()}
			backend := NewStoreBackend(s, StoreBackendOptions{})
			client := &Client{ClientID: "pub", TokenEndpointAuthMethod: "none", Scope: "read", RedirectURIs: []string{"http://localhost:3000/cb"}}
			if err := backend.RegisterClient(t.Context(), client); err != nil {
				t.Fatal(err)
			}
			p, err := NewProvider(backend, Options{BaseURL: "https://server.example.com"})
			if err != nil {
				t.Fatal(err)
			}
			serveCIMD(t, routesOf(t, p), http.MethodPost, "/authorize", form)
			for _, value := range s.values() {
				if len(value) > 4096 {
					t.Errorf("stored %d bytes", len(value))
				}
			}
		})
	}
}

func TestALargeRegistrationIsRefused(t *testing.T) {
	t.Parallel()
	s := &recordingStore{Memory: store.NewMemory()}
	p, err := NewProvider(NewStoreBackend(s, StoreBackendOptions{}), Options{BaseURL: "https://server.example.com", ClientRegistration: ClientRegistrationOptions{Enabled: true}})
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string]struct {
		name int
		want int
	}{"at the limit": {16<<10 - 100, http.StatusCreated}, "over the limit": {16 << 10, http.StatusBadRequest}}
	for name, c := range cases {
		body := fmt.Sprintf(`{"redirect_uris": ["http://localhost:1/cb"], "client_name": "%s"}`, strings.Repeat("A", c.name))
		rec := httptest.NewRecorder()
		routesOf(t, p).ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "https://server.example.com/register", strings.NewReader(body)))
		if rec.Code != c.want {
			t.Errorf("%s: %d %.200s", name, rec.Code, rec.Body.String())
		}
	}
}

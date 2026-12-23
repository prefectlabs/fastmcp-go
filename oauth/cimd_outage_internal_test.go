package oauth

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prefectlabs/fastmcp-go/auth/ssrf"
	"github.com/prefectlabs/fastmcp-go/store"
)

// docSender answers every fetch with the URL's document, fresh for a
// minute.
func docSender(_ context.Context, rawURL string, _ http.Header, _ ...int) (*ssrf.Response, error) {
	return &ssrf.Response{Body: []byte(documentFor(rawURL)), StatusCode: http.StatusOK, Header: http.Header{"Cache-Control": {"max-age=60"}}}, nil
}

// Strangers' fetches of other documents on a client's domain delay the
// fetch of its document, and do not refuse it.
func TestAFetchWaitsForASlotOnItsDomain(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := &CIMDFetcher{send: func(ctx context.Context, rawURL string, h http.Header, s ...int) (*ssrf.Response, error) {
			if rawURL != testDocURL {
				time.Sleep(time.Second)
				return nil, ssrf.ErrFetch
			}
			return docSender(ctx, rawURL, h, s...)
		}}
		startSlowFetches(f, 8, func(i int) string { return "https://client.example.com/" + strconv.Itoa(i) })
		if _, err := f.Fetch(t.Context(), testDocURL); err != nil {
			t.Errorf("Fetch with every slot of the domain taken = %v", err)
		}
		time.Sleep(time.Minute) // The strangers' fetches end.
	})
}

// A cached document is refreshed whatever strangers fetch from its domain,
// even once it is too old to stand in.
func TestARefreshDoesNotWaitForStrangers(t *testing.T) {
	t.Parallel()
	for _, age := range []time.Duration{2 * time.Minute, 2 * time.Hour} {
		t.Run(age.String(), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				hits := 0
				release := make(chan struct{})
				f := &CIMDFetcher{send: func(ctx context.Context, rawURL string, h http.Header, s ...int) (*ssrf.Response, error) {
					if rawURL != testDocURL {
						<-release
						return nil, ssrf.ErrFetch
					}
					hits++
					return docSender(ctx, rawURL, h, s...)
				}}
				_, _ = f.Fetch(t.Context(), testDocURL)
				time.Sleep(age)
				startSlowFetches(f, 4, func(i int) string { return "https://client.example.com/" + strconv.Itoa(i) })
				begin := time.Now()
				_, err := f.Fetch(t.Context(), testDocURL)
				took := time.Since(begin)
				close(release)
				synctest.Wait()
				if err != nil || hits != 2 || took != 0 {
					t.Errorf("Fetch = %v after %v and %d fetches of the document", err, took, hits)
				}
			})
		})
	}
}

func TestADocumentInUseIsNotEvicted(t *testing.T) {
	t.Parallel()
	hits := 0
	f := &CIMDFetcher{maxEntries: 10, send: func(ctx context.Context, rawURL string, h http.Header, s ...int) (*ssrf.Response, error) {
		if rawURL == testDocURL {
			hits++
		}
		return docSender(ctx, rawURL, h, s...)
	}}
	for i := range 100 {
		_, _ = f.Fetch(t.Context(), testDocURL)
		_, _ = f.Fetch(t.Context(), "https://evil.example/"+strconv.Itoa(i))
	}
	if hits != 1 {
		t.Errorf("fetched the document in use %d times, want 1", hits)
	}
}

func TestAStaleDocumentIsServedWhenItsNameDoesNotResolve(t *testing.T) {
	t.Parallel()
	const id = "https://client.invalid/oauth/client.json"
	clock := newTestClock()
	f := &CIMDFetcher{Now: clock.Now, send: docSender}
	_, _ = f.Fetch(t.Context(), id)
	clock.Advance(2 * time.Minute)
	f.send = nil // The real fetcher, for which .invalid never resolves.
	doc, err := f.Fetch(t.Context(), id)
	if err != nil || doc == nil {
		t.Errorf("Fetch = %v, %v, want the cached document", doc, err)
	}
}

// A host whose address is no longer allowed never gets its cached document
// served, in place of a refresh or after it.
func TestADocumentAtAnUnsafeAddressIsDropped(t *testing.T) {
	t.Parallel()
	clock := newTestClock()
	f := &CIMDFetcher{Now: clock.Now, send: docSender}
	_, _ = f.Fetch(t.Context(), testDocURL)
	clock.Advance(2 * time.Minute)
	for _, answer := range []error{ssrf.ErrUnsafeURL, fmt.Errorf("%w: connection refused", ssrf.ErrFetch)} {
		f.send = func(context.Context, string, http.Header, ...int) (*ssrf.Response, error) { return nil, answer }
		if doc, err := f.Fetch(t.Context(), testDocURL); err == nil {
			t.Errorf("after %v: Fetch = %v, want an error", answer, doc)
		}
		clock.Advance(time.Minute)
	}
}

func TestAHangingHostDelaysAStaleDocumentBriefly(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := &CIMDFetcher{send: docSender}
		_, _ = f.Fetch(t.Context(), testDocURL)
		time.Sleep(2 * time.Minute)
		f.send = func(ctx context.Context, _ string, _ http.Header, _ ...int) (*ssrf.Response, error) {
			<-ctx.Done()
			return nil, ssrf.ErrFetch
		}
		var waits []time.Duration
		for range 2 {
			begin := time.Now()
			if _, err := f.Fetch(t.Context(), testDocURL); err != nil {
				t.Errorf("Fetch = %v, want the cached document", err)
			}
			waits = append(waits, time.Since(begin))
		}
		// The second joins the refresh that is still running.
		if waits[0] > 2*time.Second || waits[1] != 0 {
			t.Errorf("served after %v, want 2s and then at once", waits)
		}
		time.Sleep(time.Minute)
	})
}

// A client whose document cannot be fetched now is told to come back, not
// that it is unknown, on which it might throw its sign-in away.
func TestAnOutageOfTheDocumentsHostAnswers503(t *testing.T) {
	t.Parallel()
	q := url.Values{"response_type": {"code"}, "client_id": {testDocURL}, "redirect_uri": {"http://localhost:1/callback"}, "code_challenge": {"c"}}
	requests := []struct {
		method, target string
		form           url.Values
	}{
		{http.MethodPost, "/token", url.Values{"grant_type": {"refresh_token"}, "refresh_token": {"r"}, "client_id": {testDocURL}}},
		{http.MethodPost, "/revoke", url.Values{"token": {"t"}, "client_id": {testDocURL}}},
		{http.MethodGet, "/authorize?" + q.Encode(), nil},
	}
	for _, r := range requests {
		t.Run(r.target[:6], func(t *testing.T) {
			t.Parallel()
			host := newDocHost(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) })
			m := managerFor(host, CIMDOptions{Logger: discardLogger()})
			p, err := NewProvider(publicBackend(t, store.NewMemory()), Options{BaseURL: "https://server.example.com", CIMD: m, Revocation: true, Logger: slog.New(slog.NewTextHandler(failOnWrite{t}, nil))})
			if err != nil {
				t.Fatal(err)
			}
			rec := serveCIMD(t, routesOf(t, p), r.method, r.target, r.form)
			if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") != "10" || !strings.Contains(rec.Body.String(), `"error":"temporarily_unavailable"`) {
				t.Errorf("got %d, Retry-After %q, %s", rec.Code, rec.Header().Get("Retry-After"), rec.Body.String())
			}
		})
	}
}

// failOnWrite fails the test when something is logged.
type failOnWrite struct{ t *testing.T }

func (f failOnWrite) Write(p []byte) (int, error) {
	f.t.Errorf("logged %s", p)
	return len(p), nil
}

// Anyone can cause these warnings, so they are few and short.
func TestWarningsAboutDocumentsAreLimited(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	clock := newTestClock()
	m := NewCIMDManager(CIMDOptions{Now: clock.Now, Logger: slog.New(slog.NewTextHandler(&logs, nil)), Fetcher: &CIMDFetcher{Now: clock.Now, send: failedHost}})
	for range 2 {
		for i := range 500 {
			_, _ = m.GetClient(t.Context(), "https://evil.example/"+strconv.Itoa(i)+"/"+strings.Repeat("x", 2000))
		}
		clock.Advance(time.Minute)
	}
	lines := strings.Count(logs.String(), "\n")
	if lines != 20 || logs.Len()/lines > 1024 || !strings.Contains(logs.String(), "suppressed=490") {
		t.Errorf("%d lines of %d bytes on average: %.600s", lines, logs.Len()/max(lines, 1), logs.String())
	}
}

func TestAFetcherWithNoRoomIsUnavailable(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		host := &slowHost{release: make(chan struct{})}
		f := &CIMDFetcher{send: host.send}
		startSlowFetches(f, 4, func(i int) string { return "https://slow.example.com/" + strconv.Itoa(i) })
		begin := time.Now()
		_, err := f.Fetch(t.Context(), "https://slow.example.com/another")
		took := time.Since(begin)
		close(host.release)
		synctest.Wait()
		if !errors.Is(err, errCIMDBusy) || took != 5*time.Second {
			t.Errorf("Fetch = %v after %v, want busy after 5s", err, took)
		}
	})
}

// A document served while its refresh hung is dropped once the refresh
// finds that its host may not be fetched from.
func TestARefreshThatEndsLateStillDropsTheDocument(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := &CIMDFetcher{send: docSender}
		_, _ = f.Fetch(t.Context(), testDocURL)
		time.Sleep(2 * time.Minute)
		f.send = func(context.Context, string, http.Header, ...int) (*ssrf.Response, error) {
			time.Sleep(5 * time.Second)
			return nil, ssrf.ErrUnsafeURL
		}
		_, during := f.Fetch(t.Context(), testDocURL)
		time.Sleep(4 * time.Second)
		_, after := f.Fetch(t.Context(), testDocURL)
		if during != nil || !errors.Is(after, ssrf.ErrUnsafeURL) {
			t.Errorf("Fetch = %v while the refresh ran, then %v", during, after)
		}
	})
}

// A request that waits for a slot ends with its client, and a key set waits
// for one as a document does.
func TestAWaitForASlotEnds(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		host := &slowHost{release: make(chan struct{})}
		f := &CIMDFetcher{send: host.send}
		startSlowFetches(f, 4, func(i int) string { return "https://slow.example.com/" + strconv.Itoa(i) })
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, left := f.Fetch(ctx, "https://slow.example.com/another")
		_, keys := f.fetchJWKS(t.Context(), "https://slow.example.com/jwks")
		close(host.release)
		synctest.Wait()
		if !errors.Is(left, context.DeadlineExceeded) || !errors.Is(keys, errCIMDBusy) {
			t.Errorf("document = %v, key set = %v", left, keys)
		}
	})
}

func TestFetchRefusesALongURLWithoutQuotingIt(t *testing.T) {
	t.Parallel()
	long := "https://evil.example/" + strings.Repeat("x", 2048)
	_, err := (&CIMDFetcher{send: docSender}).Fetch(t.Context(), long)
	if !errors.Is(err, ErrInvalidCIMD) || strings.Contains(err.Error(), "evil") || IsCIMDClientID(long) || !IsCIMDClientID(long[:2048]) {
		t.Errorf("Fetch = %v", err)
	}
}

// A remembered failure is the first one, cut short.
func TestARememberedFailureKeepsItsKindAndTheStartOfItsText(t *testing.T) {
	t.Parallel()
	f := &CIMDFetcher{send: failedHost}
	id := "https://evil.example/" + strings.Repeat("x", 2000)
	_, first := f.Fetch(t.Context(), id)
	_, again := f.Fetch(t.Context(), id)
	if !errors.Is(again, ssrf.ErrFetch) || errors.Is(again, ssrf.ErrUnsafeURL) || again.Error() != first.Error()[:256]+"..." {
		t.Errorf("Fetch = %v", again)
	}
}

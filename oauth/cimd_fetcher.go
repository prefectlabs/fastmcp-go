package oauth

import (
	"bytes"
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/mail"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/prefectlabs/fastmcp-go/auth/ssrf"
)

// Limits of the document fetch and cache, Python FastMCP's.
const (
	cimdMaxSize        = 5120
	cimdMaxJWKSSize    = 64 << 10
	cimdMaxEntries     = 1000
	cimdDefaultTTL     = time.Hour
	cimdDefaultTimeout = 10 * time.Second
	cimdOverallTimeout = 30 * time.Second
)

// A CIMDFetcher fetches client ID metadata documents and caches them, with
// the rules of Python FastMCP's CIMDFetcher. Every fetch goes through
// [ssrf.Fetcher]: https only, no private or loopback addresses, no
// redirects, and at most 5120 bytes. The cache follows the response's
// Cache-Control, Expires, ETag, and Last-Modified headers, with an hour
// for a response that sets no lifetime, and keeps at most 1000 documents,
// dropping the one used least recently. It keeps no ETag or Last-Modified
// over 1024 bytes. A URL over 2048 bytes is refused.
//
// Requests for a URL that is already being fetched wait for that fetch
// rather than starting another. The fetch runs apart from the request that
// started it, so a client that hangs up does not fail it for the others.
// At most 256 fetches of new documents and key sets run at once, and at
// most 4 to one registrable domain, such as example.com or example.co.uk;
// refreshes of cached documents have limits of their own, 64 and 4. At most
// 64 connections are open to one address. A request past a limit on fetches
// waits up to 5 seconds for one to end, and then fails. A URL whose fetch
// failed is not fetched again for 10 seconds; the request fails with the
// same error.
//
// When a cached document has expired and cannot be refreshed, because a
// limit refused the fetch or the host could not be reached or answered
// with an error status, the cached document is served for up to an hour
// past its expiry, unless its response required revalidation. A request
// waits at most 2 seconds for the refresh, which goes on behind it. A
// refresh that gets an invalid document, or finds the host at an address
// that may not be fetched, fails and drops the cached document.
//
// The zero value is ready to use. A CIMDFetcher is safe for concurrent use
// and must not be copied after first use.
type CIMDFetcher struct {
	// Timeout bounds each connect, TLS handshake, read, and write of a
	// fetch. Zero means 10 seconds. The whole fetch is bounded at 30
	// seconds.
	Timeout time.Duration
	// Now returns the current time, which decides whether a cached
	// document is fresh. Nil means time.Now.
	Now func() time.Time

	// send performs the HTTP request. Nil means through an ssrf.Fetcher;
	// tests in this package set it to reach a local server, which the
	// ssrf package refuses.
	send func(ctx context.Context, rawURL string, header http.Header, statuses ...int) (*ssrf.Response, error)
	// maxEntries caps the cache. Zero means cimdMaxEntries.
	maxEntries int
	// maxFailures caps the remembered failures. Zero means
	// cimdMaxFailures.
	maxFailures int

	mu sync.Mutex
	// entries maps a URL to its element in order, whose value is a
	// *cimdCacheEntry; order lists them least recently used first.
	entries  map[string]*list.Element
	order    *list.List
	inflight map[string]*cimdFetch
	// fetches are the slots of fetches of new documents and key sets, and
	// refreshes those of cached documents. released is closed, and
	// replaced, when one is given back.
	fetches, refreshes *cimdSlots
	released           chan struct{}
	addressOpen        map[netip.Addr]int
	// failures are the failed fetches remembered, by URL, and failureAge
	// lists them oldest first.
	failures   map[string]*cimdFailureError
	failureAge []*cimdFailureError
}

// A cimdCacheEntry is a cached document and what the response said about
// caching it.
type cimdCacheEntry struct {
	url          string
	doc          *CIMDDocument
	etag         string
	lastModified string
	policy       cimdCachePolicy
}

// A cimdCachePolicy is how long a response may be cached, from its
// headers. Python FastMCP's _CIMDCachePolicy.
type cimdCachePolicy struct {
	etag, lastModified string
	expiresAt          time.Time
	freshness          time.Duration
	noStore            bool
	mustRevalidate     bool
}

// A cimdFetch is a fetch in progress, which every request for its URL
// waits for.
type cimdFetch struct {
	done    chan struct{}
	started time.Time
	doc     *CIMDDocument
	err     error
}

func (f *CIMDFetcher) now() time.Time {
	if f.Now != nil {
		return f.Now()
	}
	return time.Now()
}

// Fetch returns the document at clientIDURL: from the cache while it is
// fresh, and otherwise fetched, revalidated with If-None-Match and
// If-Modified-Since when the cached copy has an ETag or Last-Modified, and
// checked. A document whose client_id is not clientIDURL, ignoring
// trailing slashes, is refused. An error wraps [ErrInvalidCIMD] for the
// document's content, [ssrf.ErrUnsafeURL] for a URL that may not be
// fetched, or [ssrf.ErrFetch] for a fetch that failed; when ctx ends
// first, Fetch returns its error and the fetch goes on for later requests.
func (f *CIMDFetcher) Fetch(ctx context.Context, clientIDURL string) (*CIMDDocument, error) {
	if len(clientIDURL) > maxClientIDLength {
		return nil, errClientIDTooLong
	}
	call, stale, err := f.start(ctx, clientIDURL)
	if err != nil {
		return serveStale(stale, err)
	}
	// Without a stale document there is nothing to serve early.
	var late <-chan time.Time
	if stale != nil {
		timer := time.NewTimer(time.Until(call.started.Add(cimdStaleWait)))
		defer timer.Stop()
		late = timer.C
	}
	select {
	case <-call.done:
	case <-late:
		// A refresh that has ended decides, since it may have found that
		// the document must not be served.
		select {
		case <-call.done:
		default:
			return stale.clone(), nil
		}
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if call.err != nil {
		return serveStale(stale, call.err)
	}
	return call.doc.clone(), nil
}

// start returns the fetch that a request for clientIDURL waits for, which
// it starts unless one is running, and the cached document that may stand
// in for one that cannot be fetched, or nil. A fresh cached document is a
// fetch that has ended. With a document that may stand in, it does not wait
// for a slot.
func (f *CIMDFetcher) start(ctx context.Context, clientIDURL string) (call *cimdFetch, stale *CIMDDocument, err error) {
	domain := fetchDomain(clientIDURL)
	var giveUp <-chan time.Time
	f.mu.Lock()
	defer f.mu.Unlock()
	f.initLocked()
	for {
		now := f.now()
		cached := f.lookupLocked(clientIDURL)
		stale = nil
		if cached != nil && !cached.policy.mustRevalidate {
			f.order.MoveToBack(f.entries[clientIDURL])
			if now.Before(cached.policy.expiresAt) {
				return cachedFetch(cached.doc), nil, nil
			}
			if now.Before(cached.policy.expiresAt.Add(cimdMaxStale)) {
				stale = cached.doc
			}
		}
		f.forgetFailuresLocked()
		if failure, ok := f.failures[clientIDURL]; ok {
			return nil, stale, failure
		}
		if running, ok := f.inflight[clientIDURL]; ok {
			return running, stale, nil
		}
		slots := f.fetches
		if cached != nil {
			slots = f.refreshes
		}
		if slots.take(domain) {
			return f.runLocked(ctx, clientIDURL, slots, domain), stale, nil
		}
		if stale != nil {
			return nil, stale, errCIMDBusy
		}
		if giveUp == nil {
			timer := time.NewTimer(cimdSlotWait)
			defer timer.Stop()
			giveUp = timer.C
		}
		if err := f.awaitReleaseLocked(ctx, giveUp); err != nil {
			return nil, nil, err
		}
	}
}

// cachedFetch is a fetch that has ended with doc.
func cachedFetch(doc *CIMDDocument) *cimdFetch {
	call := &cimdFetch{done: make(chan struct{}), doc: doc}
	close(call.done)
	return call
}

// runLocked starts the fetch of clientIDURL, which holds one of slots.
func (f *CIMDFetcher) runLocked(ctx context.Context, clientIDURL string, slots *cimdSlots, domain string) *cimdFetch {
	call := &cimdFetch{done: make(chan struct{}), started: time.Now()}
	f.inflight[clientIDURL] = call
	// The fetch keeps ctx's values but not its cancellation, and has its
	// own deadline instead.
	fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cimdOverallTimeout)
	go func() {
		defer cancel()
		call.doc, call.err = f.refresh(fetchCtx, clientIDURL)
		f.mu.Lock()
		delete(f.inflight, clientIDURL)
		f.releaseLocked(slots, domain)
		// A busy refusal says nothing about the host, so it is not
		// remembered.
		if call.err != nil && !errors.Is(call.err, errCIMDBusy) {
			f.rememberFailureLocked(clientIDURL, call.err)
			if !maybeStale(call.err) {
				f.dropLocked(clientIDURL)
			}
		}
		f.mu.Unlock()
		close(call.done)
	}()
	return call
}

// fetchJWKS fetches the key set at a document's jwks_uri with the limits
// of a fetch of a new document: a slot of those for new documents, one of
// its registrable domain's, and its connections counted against the
// address limit. The verifier runs it apart from the request, so without
// them assertions that each need a new verifier would each hold a
// connection for up to 30 seconds after the client hung up.
func (f *CIMDFetcher) fetchJWKS(ctx context.Context, rawURL string) ([]byte, error) {
	domain := fetchDomain(rawURL)
	f.mu.Lock()
	f.initLocked()
	timer := time.NewTimer(cimdSlotWait)
	defer timer.Stop()
	for !f.fetches.take(domain) {
		if err := f.awaitReleaseLocked(ctx, timer.C); err != nil {
			f.mu.Unlock()
			return nil, err
		}
	}
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.releaseLocked(f.fetches, domain)
	}()
	send := f.send
	if send == nil {
		fetcher := &ssrf.Fetcher{MaxSize: cimdMaxJWKSSize, Timeout: f.timeout(), OverallTimeout: cimdOverallTimeout, Admit: f.admit}
		send = fetcher.FetchResponse
	}
	resp, err := send(ctx, rawURL, nil, http.StatusOK)
	if err != nil {
		return nil, err
	}
	return resp.Body, nil
}

// A cimdJWKSTransport serves the key set requests of the verifier for one
// jwks_uri through fetchJWKS. It fetches uri, the one URL the verifier asks
// for.
type cimdJWKSTransport struct {
	fetcher *CIMDFetcher
	uri     string
}

func (t cimdJWKSTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	body, err := t.fetcher.fetchJWKS(req.Context(), t.uri)
	if err != nil {
		return nil, err
	}
	return &http.Response{
		Status:        "200 OK",
		StatusCode:    http.StatusOK,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        http.Header{},
		Body:          io.NopCloser(bytes.NewReader(body)),
		ContentLength: int64(len(body)),
		Request:       req,
	}, nil
}

func (f *CIMDFetcher) initLocked() {
	if f.entries == nil {
		f.entries, f.order, f.inflight = map[string]*list.Element{}, list.New(), map[string]*cimdFetch{}
		f.fetches, f.refreshes, f.released = newCIMDSlots(cimdMaxFetches), newCIMDSlots(cimdReservedRefreshes), make(chan struct{})
		f.addressOpen, f.failures = map[netip.Addr]int{}, map[string]*cimdFailureError{}
	}
}

// serveStale returns stale in place of a fetch that failed with err, when
// there is a stale document and maybeStale allows it; otherwise it returns
// err.
func serveStale(stale *CIMDDocument, err error) (*CIMDDocument, error) {
	if stale != nil && maybeStale(err) {
		return stale.clone(), nil
	}
	return nil, err
}

// maybeStale reports whether a stale document may stand in for a fetch that
// failed with err: when err is a refusal for want of a slot or a failure to
// reach the host. An invalid document, or an address that may not be
// fetched, is an answer about the client, not an outage.
func maybeStale(err error) bool {
	return (errors.Is(err, errCIMDBusy) || errors.Is(err, ssrf.ErrFetch) || errors.Is(err, ssrf.ErrUnavailable)) && !errors.Is(err, ErrInvalidCIMD)
}

func (f *CIMDFetcher) lookupLocked(rawURL string) *cimdCacheEntry {
	if el, ok := f.entries[rawURL]; ok {
		entry, _ := el.Value.(*cimdCacheEntry)
		return entry
	}
	return nil
}

// refresh fetches the document, revalidating the cached copy when it can,
// and updates the cache. The lock is not held while the request runs.
func (f *CIMDFetcher) refresh(ctx context.Context, clientIDURL string) (*CIMDDocument, error) {
	f.mu.Lock()
	cached := f.lookupLocked(clientIDURL)
	f.mu.Unlock()

	header := http.Header{}
	statuses := []int{http.StatusOK}
	if cached != nil {
		if cached.etag != "" {
			header.Set("If-None-Match", cached.etag)
		}
		if cached.lastModified != "" {
			header.Set("If-Modified-Since", cached.lastModified)
		}
		if len(header) > 0 {
			statuses = append(statuses, http.StatusNotModified)
		}
	}
	resp, err := f.sender()(ctx, clientIDURL, header, statuses...)
	if err != nil {
		return nil, fmt.Errorf("oauth: cannot fetch the client ID metadata document %s: %w", clientIDURL, err)
	}

	now := f.now()
	if resp.StatusCode == http.StatusNotModified {
		// A 304 is only accepted with a cached copy to revalidate. It may
		// leave out headers that did not change, so without its own
		// freshness headers the cached lifetime carries over.
		policy := cimdCachePolicy{
			expiresAt:      now.Add(cached.policy.freshness),
			freshness:      cached.policy.freshness,
			mustRevalidate: cached.policy.mustRevalidate,
		}
		if hasFreshnessHeaders(resp.Header) {
			policy = parseCachePolicy(resp.Header, now)
		}
		f.store(&cimdCacheEntry{
			url:          clientIDURL,
			doc:          cached.doc,
			etag:         cmpOr(policy.etag, cached.etag),
			lastModified: cmpOr(policy.lastModified, cached.lastModified),
			policy:       policy,
		})
		return cached.doc, nil
	}

	policy := parseCachePolicy(resp.Header, now)
	doc, err := ParseCIMDDocument(resp.Body)
	if err != nil {
		return nil, err
	}
	if strings.TrimRight(doc.ClientID, "/") != strings.TrimRight(clientIDURL, "/") {
		return nil, fmt.Errorf("%w: CIMD client_id mismatch: document says %q but was fetched from %q", ErrInvalidCIMD, doc.ClientID, clientIDURL)
	}
	if doc.JWKSURI != "" {
		if err := checkJWKSURI(doc.JWKSURI); err != nil {
			return nil, fmt.Errorf("%w: CIMD jwks_uri failed SSRF validation: %w", ErrInvalidCIMD, err)
		}
	}
	f.store(&cimdCacheEntry{url: clientIDURL, doc: doc, etag: policy.etag, lastModified: policy.lastModified, policy: policy})
	return doc, nil
}

func (f *CIMDFetcher) sender() func(context.Context, string, http.Header, ...int) (*ssrf.Response, error) {
	if f.send != nil {
		return f.send
	}
	fetcher := &ssrf.Fetcher{MaxSize: cimdMaxSize, Timeout: f.timeout(), OverallTimeout: cimdOverallTimeout, RequirePath: true, Admit: f.admit}
	return fetcher.FetchResponse
}

func (f *CIMDFetcher) timeout() time.Duration {
	if f.Timeout <= 0 {
		return cimdDefaultTimeout
	}
	return f.Timeout
}

// store caches an entry, or drops the URL's entry when the response said
// no-store. When the cache is full, the entry used least recently goes.
func (f *CIMDFetcher) store(entry *cimdCacheEntry) {
	f.mu.Lock()
	defer f.mu.Unlock()
	el, exists := f.entries[entry.url]
	switch {
	case entry.policy.noStore:
		f.dropLocked(entry.url)
	case exists:
		el.Value = entry
		f.order.MoveToBack(el)
	default:
		f.entries[entry.url] = f.order.PushBack(entry)
	}
	limit := f.maxEntries
	if limit <= 0 {
		limit = cimdMaxEntries
	}
	for f.order.Len() > limit {
		oldest := f.order.Front()
		evicted, _ := f.order.Remove(oldest).(*cimdCacheEntry)
		delete(f.entries, evicted.url)
	}
}

// dropLocked removes the cached document at rawURL, if there is one.
func (f *CIMDFetcher) dropLocked(rawURL string) {
	if el, ok := f.entries[rawURL]; ok {
		f.order.Remove(el)
		delete(f.entries, rawURL)
	}
}

// checkJWKSURI refuses a jwks_uri that the JWKS fetch would refuse without
// resolving it: one that is not https, has no host, or names an address
// literal that ssrf.IsAllowed refuses. The fetch itself checks the
// addresses a name resolves to, each time it runs.
func checkJWKSURI(raw string) error {
	u, err := url.Parse(raw)
	switch {
	case err != nil:
		return errors.New("invalid URL")
	case u.Scheme != "https":
		return errors.New("URL must use HTTPS, got: " + u.Scheme)
	}
	if ip, err := netip.ParseAddr(u.Hostname()); err == nil && !ssrf.IsAllowed(ip) {
		return errors.New("URL names a blocked IP address")
	}
	return nil
}

// hasFreshnessHeaders reports whether a response sets its own lifetime.
func hasFreshnessHeaders(h http.Header) bool {
	_, cc := h["Cache-Control"]
	_, exp := h["Expires"]
	return cc || exp
}

// validator returns the ETag or Last-Modified header, or "" for one too
// long to keep; the document is then fetched whole each time.
func validator(h http.Header, name string) string {
	value := strings.Join(h.Values(name), ", ")
	if len(value) > cimdMaxValidator {
		return ""
	}
	return value
}

// parseCachePolicy reads the caching headers of a response received at
// now, as Python FastMCP's _parse_cache_policy does: max-age wins over
// Expires, a response with neither lasts an hour, no-store keeps it out of
// the cache, and no-cache makes each use revalidate it.
func parseCachePolicy(h http.Header, now time.Time) cimdCachePolicy {
	policy := cimdCachePolicy{
		etag:         validator(h, "Etag"),
		lastModified: validator(h, "Last-Modified"),
	}
	var maxAge *time.Duration
	maxAgeSeen := false
	for part := range strings.SplitSeq(strings.Join(h.Values("Cache-Control"), ", "), ",") {
		directive := strings.ToLower(strings.TrimFunc(part, isPythonSpace))
		switch {
		case directive == "no-store":
			policy.noStore = true
		case directive == "no-cache":
			policy.mustRevalidate = true
		case !maxAgeSeen && strings.HasPrefix(directive, "max-age="):
			// Only the first max-age counts, even when it does not parse.
			maxAgeSeen = true
			if seconds, ok := pythonInt(strings.TrimFunc(directive[len("max-age="):], isPythonSpace)); ok {
				age := time.Duration(max(0, seconds)) * time.Second
				maxAge = &age
			}
		}
	}
	switch {
	case maxAge != nil:
		policy.expiresAt = now.Add(*maxAge)
	case h.Get("Expires") != "":
		expires, err := parseHTTPDate(strings.Join(h.Values("Expires"), ", "))
		policy.expiresAt = expires
		if err != nil {
			policy.expiresAt = now.Add(cimdDefaultTTL)
		}
	default:
		policy.expiresAt = now.Add(cimdDefaultTTL)
	}
	policy.freshness = max(0, policy.expiresAt.Sub(now))
	return policy
}

// maxAgeSeconds caps max-age so that the lifetime fits a time.Duration;
// it is still close to three centuries.
const maxAgeSeconds = math.MaxInt64 / int64(time.Second)

// pythonInt reads a decimal integer as Python's int() does: an optional
// sign, then ASCII digits with single underscores between them. A value
// beyond maxAgeSeconds reads as maxAgeSeconds, or its negative.
func pythonInt(s string) (int64, bool) {
	negative := false
	if s != "" && (s[0] == '+' || s[0] == '-') {
		negative, s = s[0] == '-', s[1:]
	}
	if s == "" || s[0] == '_' || s[len(s)-1] == '_' || strings.Contains(s, "__") {
		return 0, false
	}
	var value int64
	for _, c := range []byte(strings.ReplaceAll(s, "_", "")) {
		if c < '0' || c > '9' {
			return 0, false
		}
		value = min(value*10+int64(c-'0'), maxAgeSeconds)
	}
	if negative {
		value = -value
	}
	return value, true
}

// parseHTTPDate reads an Expires date as Python's parsedate_to_datetime
// does, in the RFC 5322 form or the other forms HTTP allows.
func parseHTTPDate(s string) (time.Time, error) {
	if t, err := mail.ParseDate(s); err == nil {
		return t, nil
	}
	return http.ParseTime(s)
}

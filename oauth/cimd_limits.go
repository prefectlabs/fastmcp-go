package oauth

import (
	"context"
	"errors"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"golang.org/x/net/publicsuffix"

	"github.com/prefectlabs/fastmcp-go/auth/ssrf"
)

// Limits on fetching, which Python FastMCP does not have. Anyone can name
// a document URL on a host that answers slowly, so without them the
// server would hold a connection and a goroutine for each such request,
// even after the client hangs up.
//
// The per-domain limit counts registrable domains, so many hostnames under
// one domain share it, and the per-address limit counts the addresses the
// fetches dial. Many clients' documents share a CDN or static hosting
// address, so the per-address limit is 16 domains' worth: a few slow
// domains on a shared address leave room for the others there, and the
// fetches for new documents still need 4 addresses to hold. Refreshes of
// cached documents have slots of their own, in all and on each domain, so
// fetches of new documents cannot starve them.
const (
	cimdMaxFetches        = 256
	cimdReservedRefreshes = 64
	cimdMaxDomainFetches  = 4
	cimdMaxAddressFetches = 16 * cimdMaxDomainFetches
	cimdMaxFailures       = 1000
	cimdFailureLifetime   = 10 * time.Second
	// cimdSlotWait is how long a fetch waits for a slot.
	cimdSlotWait = 5 * time.Second
	// cimdMaxStale is how long past its expiry a cached document is still
	// served when it cannot be refreshed, and cimdStaleWait how long a
	// request waits for the refresh before it is.
	cimdMaxStale  = time.Hour
	cimdStaleWait = 2 * time.Second
	// cimdMaxValidator is the longest ETag or Last-Modified kept, in
	// bytes. Real ones are far shorter.
	cimdMaxValidator = 1024
	// cimdMaxFailureText is how much of a failed fetch's error is kept or
	// logged, in bytes. It quotes the URL.
	cimdMaxFailureText = 256
)

// errCIMDBusy is the error of a fetch that was not started because too
// many are running.
var errCIMDBusy = errors.New("oauth: too many client ID metadata documents are being fetched")

// cimdSlots counts the fetches running against one limit in all and one
// for each registrable domain.
type cimdSlots struct {
	max      int
	running  int
	byDomain map[string]int
}

func newCIMDSlots(limit int) *cimdSlots {
	return &cimdSlots{max: limit, byDomain: map[string]int{}}
}

func (s *cimdSlots) take(domain string) bool {
	if s.running >= s.max || s.byDomain[domain] >= cimdMaxDomainFetches {
		return false
	}
	s.running++
	s.byDomain[domain]++
	return true
}

// releaseLocked gives back a slot, and wakes the fetches that wait for
// one.
func (f *CIMDFetcher) releaseLocked(slots *cimdSlots, domain string) {
	slots.running--
	if slots.byDomain[domain]--; slots.byDomain[domain] == 0 {
		delete(slots.byDomain, domain)
	}
	close(f.released)
	f.released = make(chan struct{})
}

// awaitReleaseLocked waits, with the lock given up meanwhile, until a slot
// is given back. It fails with errCIMDBusy when giveUp fires first, and
// with ctx's error when ctx ends first.
func (f *CIMDFetcher) awaitReleaseLocked(ctx context.Context, giveUp <-chan time.Time) error {
	released := f.released
	f.mu.Unlock()
	defer f.mu.Lock()
	select {
	case <-released:
		return nil
	case <-giveUp:
		return errCIMDBusy
	case <-ctx.Done():
		return ctx.Err()
	}
}

// fetchDomain returns the registrable domain of the host a fetch of rawURL
// connects to, such as example.co.uk for a.b.example.co.uk, for the limit
// on fetches to one domain. A host that is an address, or is itself a
// public suffix, is its own domain.
func fetchDomain(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return rawURL
	}
	host := strings.ToLower(u.Hostname())
	domain, err := publicsuffix.EffectiveTLDPlusOne(host)
	if err != nil {
		return host
	}
	return domain
}

// admit counts a connection a fetch is about to open to addr, and refuses
// it when cimdMaxAddressFetches are already open. It is the ssrf.Fetcher's
// Admit, which sees the address the fetch dials.
func (f *CIMDFetcher) admit(addr netip.Addr) (func(), error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.initLocked()
	if f.addressOpen[addr] >= cimdMaxAddressFetches {
		return nil, errCIMDBusy
	}
	f.addressOpen[addr]++
	return func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.addressOpen[addr]--; f.addressOpen[addr] == 0 {
			delete(f.addressOpen, addr)
		}
	}, nil
}

// A cimdFailureError is a failed fetch, remembered until it may be retried. It
// is an error that keeps the start of the text of the fetch's own, which
// may quote a long URL, and which of the errors that callers tell apart it
// wraps.
type cimdFailureError struct {
	url   string
	until time.Time
	text  string
	kinds []error
}

func (e *cimdFailureError) Error() string   { return e.text }
func (e *cimdFailureError) Unwrap() []error { return e.kinds }

// rememberFailureLocked remembers that a fetch of rawURL failed, so it is
// not fetched again for a while. When the table is full, it is not
// remembered.
func (f *CIMDFetcher) rememberFailureLocked(rawURL string, err error) {
	f.forgetFailuresLocked()
	limit := f.maxFailures
	if limit <= 0 {
		limit = cimdMaxFailures
	}
	if len(f.failures) >= limit {
		return
	}
	failure := &cimdFailureError{url: rawURL, until: f.now().Add(cimdFailureLifetime), text: strings.Clone(shortened(err.Error()))}
	for _, kind := range []error{ErrInvalidCIMD, ssrf.ErrUnsafeURL, ssrf.ErrFetch, ssrf.ErrUnavailable} {
		if errors.Is(err, kind) {
			failure.kinds = append(failure.kinds, kind)
		}
	}
	f.failures[rawURL] = failure
	f.failureAge = append(f.failureAge, failure)
}

// forgetFailuresLocked forgets the failures that have expired. All last as
// long, so those remembered first expire first.
func (f *CIMDFetcher) forgetFailuresLocked() {
	now := f.now()
	for len(f.failureAge) > 0 && !now.Before(f.failureAge[0].until) {
		delete(f.failures, f.failureAge[0].url)
		f.failureAge[0] = nil
		f.failureAge = f.failureAge[1:]
	}
}

// shortened cuts text that a stranger may have written to
// cimdMaxFailureText bytes.
func shortened(text string) string {
	if len(text) <= cimdMaxFailureText {
		return text
	}
	return strings.ToValidUTF8(text[:cimdMaxFailureText], "") + "..."
}

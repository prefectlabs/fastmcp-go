package ssrf

import "errors"

// ErrUnsafeURL is wrapped by every error that refuses a URL before or while
// connecting: a URL that is not https, has no host, has an invalid port, or
// resolves to an address that IsAllowed refuses.
var ErrUnsafeURL = errors.New("ssrf: unsafe URL")

// ErrFetch is wrapped by every error from a fetch that was allowed but failed:
// a status that is not allowed, a response over the size cap, a timeout, or a
// connection error.
var ErrFetch = errors.New("ssrf: fetch failed")

// ErrUnavailable is wrapped, as well as ErrUnsafeURL or ErrFetch, by the
// error of a fetch that may succeed later: the host's name did not resolve,
// the connection failed, the host took too long, or it answered 429 or a 5xx
// status. A host at an address that IsAllowed refuses is not unavailable.
var ErrUnavailable = errors.New("ssrf: the host is unavailable")

// ssrfError carries the message FastMCP's Python ssrf module uses for the same
// failure, so a caller that shows it reads the same text in both ports. The
// kind is ErrUnsafeURL or ErrFetch; unavailable adds ErrUnavailable; cause,
// when set, is the error that led to it.
type ssrfError struct {
	kind  error
	msg   string
	cause error

	unavailable bool
}

func (e *ssrfError) Error() string { return e.msg }

func (e *ssrfError) Unwrap() []error {
	wrapped := []error{e.kind}
	if e.unavailable {
		wrapped = append(wrapped, ErrUnavailable)
	}
	if e.cause != nil {
		wrapped = append(wrapped, e.cause)
	}
	return wrapped
}

func unsafeURL(msg string) error { return &ssrfError{kind: ErrUnsafeURL, msg: msg} }

func fetchFailed(msg string, cause error) error {
	return &ssrfError{kind: ErrFetch, msg: msg, cause: cause}
}

// unavailable is a failed fetch that may succeed later.
func unavailable(msg string, cause error) error {
	return &ssrfError{kind: ErrFetch, msg: msg, cause: cause, unavailable: true}
}

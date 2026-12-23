package oauth

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strings"
)

// retryUnavailable is the Retry-After of an answer to
// ErrCIMDUnavailable, in seconds: cimdFailureLifetime.
const retryUnavailable = "10"

// internalError answers as Starlette does for an exception a handler does
// not catch, without its text, which it logs with logFailure. A client
// whose document cannot be fetched now, which the CIMD manager has logged,
// is no fault of this server's, and gets 503.
func (p *Provider) internalError(w http.ResponseWriter, r *http.Request, err error, secrets []string) {
	if errors.Is(err, ErrCIMDUnavailable) {
		w.Header().Set("Retry-After", retryUnavailable)
		tokenResponse(w, http.StatusServiceUnavailable, tokenErrorBody{
			Error:       "temporarily_unavailable",
			Description: "The client ID metadata document cannot be fetched now",
		})
		return
	}
	p.logFailure(r, err, secrets)
	plainText(w, http.StatusInternalServerError, "Internal Server Error")
}

// logFailure logs why a request failed for a reason that the client's
// answer leaves out: the route, and err without the secrets that the
// request carried, which a backend may have put in it. A client that has
// hung up is a cause of its own, so what it made fail is no error.
func (p *Provider) logFailure(r *http.Request, err error, secrets []string) {
	level := slog.LevelError
	if errors.Is(r.Context().Err(), context.Canceled) {
		level = slog.LevelInfo
	}
	p.logAt(level, r, redacted(err.Error(), secrets))
}

func (p *Provider) logAt(level slog.Level, r *http.Request, text string) {
	p.logger().Log(r.Context(), level, "oauth: a request failed", "route", r.URL.Path, "error", text)
}

func (p *Provider) logger() *slog.Logger { return cmp.Or(p.opts.Logger, slog.Default()) }

// secretFields are the parameters that no log may hold: each one is a
// credential, or a redirect URI, whose query may hold one.
var secretFields = []string{
	"assertion", "client_assertion", "client_secret", "code", "code_verifier", "redirect_uri", "refresh_token", "token",
}

// secretsOf returns the values of f, and of r's Basic credentials, that no
// log may hold.
func secretsOf(r *http.Request, f form) []string {
	var secrets []string
	for _, name := range secretFields {
		secrets = append(secrets, f[name])
	}
	if encoded, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Basic "); ok {
		_, secret, _ := decodeBasic(encoded)
		secrets = append(secrets, encoded, secret)
	}
	return secrets
}

// redacted returns text with each of secrets, as it is or as a URL's query
// writes it, replaced. The longest goes first, so that no secret that
// starts with another is left in part.
func redacted(text string, secrets []string) string {
	var values []string
	for _, secret := range secrets {
		if secret != "" {
			values = append(values, secret, url.QueryEscape(secret))
		}
	}
	slices.SortFunc(values, func(a, b string) int { return cmp.Compare(len(b), len(a)) })
	var pairs []string
	for _, value := range values {
		pairs = append(pairs, value, "[redacted]")
	}
	return strings.NewReplacer(pairs...).Replace(text)
}

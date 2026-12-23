package oauth_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	fastmcp "github.com/prefectlabs/fastmcp-go"
	"github.com/prefectlabs/fastmcp-go/oauth"
)

// logLines returns a logger, and the lines it has logged without the time.
func logLines() (*slog.Logger, func() string) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
		if a.Key == slog.TimeKey {
			return slog.Attr{}
		}
		return a
	}}))
	return logger, logs.String
}

// The client learns nothing of a failure that is not its own, so the log
// has the route and the error, once, and nothing the client sent that could
// be used again.
func TestAFailedRequestIsLoggedOnceWithoutItsSecrets(t *testing.T) {
	t.Parallel()
	refresh := url.Values{"grant_type": {"refresh_token"}, "client_id": {"client-1"}, "refresh_token": {"my-refresh-token"}}
	revoke := url.Values{"client_id": {"client-1"}, "client_secret": {""}, "token": {"my-token"}}
	register := strings.NewReader(`{"redirect_uris":["http://localhost:3000/my-callback"]}`)
	cases := map[string]struct {
		script       func(b *scriptedBackend)
		method, path string
		body         any
		want         string
	}{
		"/authorize, reading the client": {func(b *scriptedBackend) {
			b.getClient = func(context.Context, string) (*oauth.Client, error) { return nil, errBackend }
		}, http.MethodGet, authorizeQuery(), nil, `error="backend unavailable"`},
		"/authorize, reading the client for an error": {func(b *scriptedBackend) {
			b.getClient = func(context.Context, string) (*oauth.Client, error) { return nil, errBackend }
		}, http.MethodGet, "/authorize?client_id=client-1", nil, `error="backend unavailable"`},
		"/authorize, in the backend": {func(b *scriptedBackend) {
			b.authorize = func(_ context.Context, _ *oauth.Client, p oauth.AuthorizationParams) (string, error) {
				return "", fmt.Errorf("storing %s: %w", p.RedirectURI, errBackend)
			}
		}, http.MethodGet, authorizeQuery(), nil, `error="storing [redacted]: backend unavailable"`},
		"/token, a code": {func(b *scriptedBackend) {
			b.loadCode = func(_ context.Context, _ *oauth.Client, code string) (*oauth.AuthorizationCode, error) {
				return nil, fmt.Errorf("reading codes/%s: %w", code, errBackend)
			}
		}, http.MethodPost, "/token", codeExchange("my-code"), `error="reading codes/[redacted]: backend unavailable"`},
		"/token, a refresh token": {func(b *scriptedBackend) {
			b.loadRefresh = func(_ context.Context, _ *oauth.Client, token string) (*oauth.RefreshToken, error) {
				return nil, fmt.Errorf("reading %s: %w", token, errBackend)
			}
		}, http.MethodPost, "/token", refresh, `error="reading [redacted]: backend unavailable"`},
		"/token, no client": {func(b *scriptedBackend) {
			b.getClient = func(context.Context, string) (*oauth.Client, error) { return nil, errBackend }
		}, http.MethodPost, "/token", refresh, `error="backend unavailable"`},
		"/revoke": {func(b *scriptedBackend) {
			b.loadAccess = func(_ context.Context, token string) (*fastmcp.VerifiedToken, error) {
				return nil, fmt.Errorf("reading %s: %w", token, errBackend)
			}
		}, http.MethodPost, "/revoke", revoke, `error="reading [redacted]: backend unavailable"`},
		"/revoke, no client": {func(b *scriptedBackend) {
			b.getClient = func(context.Context, string) (*oauth.Client, error) { return nil, errBackend }
		}, http.MethodPost, "/revoke", revoke, `error="backend unavailable"`},
		"/register": {func(b *scriptedBackend) {
			b.registerClient = func(_ context.Context, c *oauth.Client) error {
				return fmt.Errorf("storing %s with %s: %w", c.RedirectURIs[0], c.ClientSecret, errBackend)
			}
		}, http.MethodPost, "/register", register, `error="storing [redacted] with [redacted]: backend unavailable"`},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			backend := newScriptedBackend()
			registeredClient(t, backend)
			tc.script(backend)
			logger, logged := logLines()
			s := newTestServer(t, backend, oauth.Options{
				Logger: logger, Revocation: true,
				ClientRegistration: oauth.ClientRegistrationOptions{Enabled: true},
			})

			s.do(tc.method, tc.path, tc.body)

			route, _, _ := strings.Cut(tc.path, "?")
			if want := `level=ERROR msg="oauth: a request failed" route=` + route + " " + tc.want + "\n"; logged() != want {
				t.Errorf("logged %s\nwant   %s", logged(), want)
			}
		})
	}
}

// A body that cannot be read is the client's connection, not the server.
func TestABodyThatCannotBeReadIsLoggedAsInfo(t *testing.T) {
	t.Parallel()
	logger, logged := logLines()
	s := newTestServer(t, newScriptedBackend(), oauth.Options{Logger: logger})
	s.do(http.MethodPost, "/token", failingReader{}, "Content-Type", "application/x-www-form-urlencoded")
	if want := `level=INFO msg="oauth: a request failed" route=/token error="connection reset"` + "\n"; logged() != want {
		t.Errorf("logged %s\nwant   %s", logged(), want)
	}
}

// A client's secret is as secret in a Basic header, and a client that has
// hung up is what made its request fail.
func TestAHungUpRequestIsLoggedAsInfoWithoutItsBasicCredentials(t *testing.T) {
	t.Parallel()
	encoded := base64.StdEncoding.EncodeToString([]byte("client-1:my%2Fsecret"))
	backend := newScriptedBackend()
	backend.getClient = func(ctx context.Context, _ string) (*oauth.Client, error) {
		return nil, fmt.Errorf("asking with %s, my/secret, and my%%2Fsecret: %w", encoded, ctx.Err())
	}
	logger, logged := logLines()
	s := newTestServer(t, backend, oauth.Options{Logger: logger})
	ctx, hangUp := context.WithCancel(t.Context())
	hangUp()
	form := url.Values{"grant_type": {"refresh_token"}, "client_id": {"client-1"}, "refresh_token": {"r-1"}}
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "http://localhost:8000/token", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Authorization", "Basic "+encoded)

	s.handler.ServeHTTP(httptest.NewRecorder(), req)

	want := `level=INFO msg="oauth: a request failed" route=/token error="asking with [redacted], [redacted], and [redacted]: context canceled"` + "\n"
	if logged() != want {
		t.Errorf("logged %s\nwant   %s", logged(), want)
	}
}

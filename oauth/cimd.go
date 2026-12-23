package oauth

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/prefectlabs/fastmcp-go/auth"
	"github.com/prefectlabs/fastmcp-go/auth/ssrf"
	"github.com/prefectlabs/fastmcp-go/store"
)

// CIMDOptions configure a [CIMDManager].
type CIMDOptions struct {
	// DefaultScope is the scope of a client whose document names none.
	DefaultScope string
	// ValidScopes are the scopes the server allows. A scope a document
	// names is narrowed to these, since the client wrote the document.
	// Nil leaves it as the document names it.
	ValidScopes []string
	// AllowedRedirectPatterns are the server's redirect URI patterns,
	// which a redirect URI must match as well as the document's
	// redirect_uris. Nil configures none, so only the document decides.
	AllowedRedirectPatterns []string
	// Fetcher fetches and caches documents. Nil means a new
	// [CIMDFetcher] with Now.
	Fetcher *CIMDFetcher
	// Now returns the current time, for assertion lifetimes and replay
	// protection. Nil means time.Now.
	Now func() time.Time
	// Logger receives a warning for a document that cannot be fetched,
	// at most 10 a minute, since anyone can cause one. Nil means
	// slog.Default().
	Logger *slog.Logger
	// ReplayStore, when not nil, keeps the jtis of accepted assertions,
	// so that servers sharing it refuse an assertion any of them
	// accepted. Nil keeps them in this process.
	ReplayStore store.Store
}

// A CIMDManager resolves clients whose client ID is a client ID metadata
// document URL, and checks their private_key_jwt assertions. It is Python
// FastMCP's CIMDClientManager with its CIMDAssertionValidator. A
// CIMDManager is safe for concurrent use.
//
// Replay protection remembers each assertion's jti until it expires, in
// this process unless ReplayStore is set. Servers behind a load balancer
// that each keep their own do not catch an assertion replayed to another
// server. In this process, each client may have 1,000 jtis remembered,
// and when 100,000 are, the one that expires first is forgotten.
type CIMDManager struct {
	defaultScope string
	validScopes  []string
	patterns     []string
	fetcher      *CIMDFetcher
	now          func() time.Time
	warnings     *limitedWarnings

	replay *replayCache

	mu          sync.Mutex
	verifiers   map[string]*auth.JWTVerifier
	verifierAge []string
}

// Limits of assertion checking, Python FastMCP's.
const (
	cimdMaxAssertionLifetime = 300
	cimdClockSkew            = 30
	cimdMaxVerifiers         = 100
)

// cimdAssertionAlgorithms are the signing algorithms a private_key_jwt
// assertion may use: those whose public keys a client can publish.
var cimdAssertionAlgorithms = []string{"RS256", "RS384", "RS512", "PS256", "PS384", "PS512", "ES256", "ES384", "ES512"}

// NewCIMDManager returns a manager configured by opts.
func NewCIMDManager(opts CIMDOptions) *CIMDManager {
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	fetcher := opts.Fetcher
	if fetcher == nil {
		fetcher = &CIMDFetcher{Now: opts.Now}
	}
	warnings := newLimitedWarnings(cmp.Or(opts.Logger, slog.Default()), now)
	return &CIMDManager{
		defaultScope: opts.DefaultScope,
		validScopes:  slices.Clone(opts.ValidScopes),
		patterns:     slices.Clone(opts.AllowedRedirectPatterns),
		fetcher:      fetcher,
		now:          now,
		warnings:     warnings,
		replay:       newReplayCache(opts.ReplayStore, warnings),
		verifiers:    map[string]*auth.JWTVerifier{},
	}
}

// IsCIMDClientID reports whether clientID is a client ID metadata document
// URL, as [IsCIMDClientID] does.
func (m *CIMDManager) IsCIMDClientID(clientID string) bool { return IsCIMDClientID(clientID) }

// RestrictScope returns the scopes of a space-separated scope that are
// among ValidScopes, space-separated, or "" when none are. It returns
// scope unchanged when ValidScopes is nil. Python FastMCP's
// CIMDClientManager.restrict_scope.
func (m *CIMDManager) RestrictScope(scope string) string {
	if m.validScopes == nil {
		return scope
	}
	var kept []string
	for s := range strings.SplitSeq(scope, " ") {
		if s != "" && slices.Contains(m.validScopes, s) {
			kept = append(kept, s)
		}
	}
	return strings.Join(kept, " ")
}

// ErrCIMDUnavailable is the error of [CIMDManager.GetClient] for a client
// whose document cannot be fetched now: its host cannot be reached, takes
// too long, or answers 429 or a 5xx status, or this server is fetching too
// many. It says nothing about the client, so the token, revocation, and
// authorization endpoints answer it with 503 and a Retry-After header.
var ErrCIMDUnavailable = errors.New("oauth: the client ID metadata document cannot be fetched now")

// GetClient fetches the document at clientID and returns a client built
// from it, with the document in Client.CIMD and a RedirectPolicy that
// requires a redirect URI to match both the document's redirect_uris and
// AllowedRedirectPatterns. It returns nil and no error when clientID is
// not a document URL, or the document is missing, not valid, or at an
// address that may not be fetched, which it logs, as Python returns None.
// When the document cannot be fetched now, but may be later, its error
// wraps [ErrCIMDUnavailable], where Python returns None. Unlike Python, it
// also returns nil for a document without the authorization_code grant or
// the code response type, which dynamic client registration would refuse. A
// document may list the JWT bearer grant, for servers that offer it to such
// clients; the client does not get it. It returns ctx's error when ctx ends
// first. The client's scope is the document's, narrowed by RestrictScope, or
// DefaultScope when the document names none.
func (m *CIMDManager) GetClient(ctx context.Context, clientID string) (*Client, error) {
	if !IsCIMDClientID(clientID) {
		return nil, nil
	}
	doc, err := m.fetcher.Fetch(ctx, clientID)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		m.warnings.warn("CIMD fetch failed", "client_id", shortened(clientID), "error", shortened(err.Error()))
		if errors.Is(err, errCIMDBusy) || errors.Is(err, ssrf.ErrUnavailable) {
			return nil, ErrCIMDUnavailable
		}
		return nil, nil
	}
	// The document's author chose its grant types, as a client that
	// registers itself does, so it gets no more than registration allows.
	// A document is one for every server, though, so a grant this server
	// keeps from it is left out, where registration refuses it.
	grants := slices.DeleteFunc(slices.Clone(doc.GrantTypes), func(g string) bool { return g == GrantJWTBearer })
	if problem := grantProblem(grants, doc.ResponseTypes); problem != "" {
		m.warnings.warn("CIMD document refused", "client_id", shortened(clientID), "reason", problem)
		return nil, nil
	}
	scope := m.defaultScope
	if doc.Scope != "" {
		scope = m.RestrictScope(doc.Scope)
	}
	return &Client{
		ClientID:                clientID,
		ClientName:              doc.ClientName,
		GrantTypes:              grants,
		Scope:                   scope,
		TokenEndpointAuthMethod: doc.TokenEndpointAuthMethod,
		CIMD:                    doc,
		RedirectPolicy:          cimdRedirects{patterns: m.patterns},
	}, nil
}

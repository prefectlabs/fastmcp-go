# Handoff: response caching (workstream 28)

Built on this branch and rebased onto main at 5f580b9 (transforms).
Remove this file when the work lands.

## Done

- `middleware.NewResponseCachingMiddleware(ResponseCachingOptions)`,
  matching Python's ResponseCachingMiddleware, with `Statistics()`.
- `fastmcp.ChangeGeneration(ctx) uint64` (changes_generation.go).  It
  moves on every change-bus publish, which includes the server's
  Enable/Disable, component changes, providers, version filters,
  transforms, per-caller session rules, and mounted children's changes.
  Every cache key includes it.
- Keys hash the access token, client ID, issuer, subject, generation,
  version selector, canonical arguments, and whether the client
  declared tasks.  Errors, input rounds and task results are never
  cached; store failures fall through to running the request.
- Checks run by the builder: `GOTOOLCHAIN=go1.27.5 make check` (root
  13805/13805 statements), `go test -race -shuffle=on -count=5
  ./middleware .`, and Go 1.26.12 tests before the rebase.  After the rebase the
  coordinator ran `make conformance` (189 passed / 2 failed, the
  baseline) and `make interop`; both passed.

## Left

1. Fix the security review's findings (review stopped early; probes
   verified the first two):
   - `AddMiddleware` (middleware.go) does not move `ChangeGeneration`,
     so a call cached before a deny or auth middleware was added is
     still served from cache.  Probe confirmed.
   - `NotifyResourceUpdated` (notify.go) does not move it either,
     though the docs say the Notify methods do: a re-read after the
     notification returns the stale copy for up to an hour.  Probe
     confirmed.
   - Every token-less request shares one "anonymous" partition, so a
     stdio caller's `EnableComponents` result can reach a token-less
     HTTP caller on a server that serves both.
   - A rule written by another replica, or a rule expiring at its 24h
     TTL, does not move the generation; docs/middleware.md overstates
     this.
   - With `MaxEntries < 0` the index in caching_index.go never evicts.
   Not yet examined: argument key collisions through case-insensitive
   field matching, a stored null served as an empty result, the task
   parameter missing from the key, whether `s.MCP().RemoveTools` moves
   the generation, lists cached while a provider was failing, and
   `skill://` URIs under mounted namespaces.
2. Squash, probe macOS and Windows with a draft PR, land on main.

## Departures from Python

- Lists key on the generation and the caller.  Caching fails open when
  the store fails.  `MaxEntries` (default 10,000) is new.
- An error result is never cached; Python caches some.
- A hit runs `CheckToolCallHeaders` first, because in Go the header
  check runs after middleware.
- `ChangeGeneration` counts changes in this process only; a rule another
  process writes to a shared session store does not move it.

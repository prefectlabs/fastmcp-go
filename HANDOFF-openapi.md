# Handoff: workstream 29 (OpenAPI), branch `openapi`

Rebased onto origin/main 5f580b9 (transforms). All work is in the nested
`openapi` module. No root files are changed yet.

## Read first

- `openapi/openapi.go`: the public API (options, `New`, `NewProvider`,
  `RouteMap`, `ComponentType`, `Component`).
- `openapi/provider.go`: component building, `CallTool`, `ReadResource`.
- `openapi/caller.go`: HTTP sending, redirect policy, header forwarding,
  error text and masking.
- `openapi/request.go`, `openapi/serialize.go`: Python's RequestDirector.
- `openapi/routes.go`, `openapi/document.go`, `openapi/schema_*.go`: parser
  and schema conversion, ported from Python origin/main.
- `openapi/testdata/golden.py`: generates Python goldens (see below).

## Done

- Parser, schema conversion, naming, route maps, request building, calls,
  resource reads, transport safety.
- `TestComponentsMatchPython`: 67 documents in `testdata/docs` list the same
  tools/resources/templates as Python, in two configurations, after
  normalizing three root-level differences (Python's default tool title,
  empty `_meta.fastmcp.tags`, list order). The golden server adds
  `middleware.NewDereferenceRefsMiddleware()` because Python adds it by
  default.
- `TestCallsMatchPython`: 66 cases in `testdata/calls/cases.json` against
  `testdata/calls/store.json`; requests and results match Python except the
  departures listed in `callDepartures` (calls_test.go).
- `openapi_test.go`: transforms (namespace + `transform.Tools` rename,
  namespaced template read), refusals of bad docs/base URLs, `WithServerURL`,
  redirects (cross-origin always refused, default client follows none, 10
  redirect cap), transport error masking, timeout, size bound, masked
  errors, header forwarding (Authorization/Cookie/Mcp-* never forwarded),
  component options, route maps, `ForbidsTasks`.

## Regenerating goldens

    cd openapi
    PYTHONPATH=~/tmp/oa29-py/fastmcp_slim ~/src/github.com/PrefectHQ/fastmcp/.venv/bin/python testdata/golden.py

That runs Python FastMCP origin/main (4.2.9.dev). The script header also
works with `uv run --script` against fastmcp==4.2.8, which differs only in
`_json_body_accepts_extra_properties` (the "body accepts extra properties"
case). `testdata/golden/calls.json` is modified and uncommitted-regenerated
after removing `"meta": null` from the "form schemas" case; regenerate
once more before landing.

## Left to do (in order)

1. Coverage: 86.9% (`GOWORK=off go test -coverprofile`). Gaps: unreachable
   error branches in routes.go/document.go after kin validation (write an
   internal test building `&document{root: ...}` directly, table of broken
   docs), `acceptsNull` false branches (internal table test; server
   validation blocks them from outside), json.go `equal`/`decode` errors,
   naming edge cases (unique-name skip loop, slug that empties, a template
   with no path params, `NewRequest` failure on a path like `/x%zz`), an
   output-schema tool whose API returns a non-object. A `testdata/docs/naming.json`
   fixture for the naming cases was drafted and removed because it had a
   JSON syntax error (an extra `}` after the `/c` get operation).
2. Examples for every exported identifier (`openapi/example_test.go`,
   package `openapi_test`), and update `openapi/doc.go`.
3. Docs: `docs/openapi.md` (front matter), `docs/llms.txt`,
   `internal/doctest/pages_test.go` `pages`, `internal/doctest/api_test.go`
   `publicPackages` add "openapi", CHANGELOG [Unreleased], 
   `skills/fastmcp-server/references/go.md`.
4. Interop test `openapi/interop_python_test.go` (build tag `interop`):
   same document served by Python fastmcp==4.2.8 and Go gives the same
   tools/list. Needs a line in the root Makefile `interop` target: ask the
   coordinator before editing root files.
5. Checks not yet run: `make check` (GOTOOLCHAIN=go1.27.5), lint
   (`.golangci.yml`; expect findings), conformance, race x5 shuffled,
   `GOTOOLCHAIN=go1.26.12 go test ./...` per module.

## State of checks

- `GOWORK=off go test ./...` in openapi: ok, 86.9% coverage.
- `go vet`: clean. gofmt: clean.
- Nothing else run yet.

## Decisions and departures from Python

- `NewProvider(doc []byte, ...Option) (fastmcp.Provider, error)` returns the
  interface; `New(name, doc, ...Option) (*fastmcp.Server, error)`. JSON
  documents only (no YAML yet).
- Base URL must come from `WithBaseURL`; `WithServerURL()` opts in to the
  document's `servers[0]` (Python uses it by default). Must be absolute
  http(s).
- kin-openapi v0.154.0 validates the document and refuses external refs;
  generation reads ordered raw JSON because order decides names, first media
  type, and first 2xx. Python skips broken/external refs with a warning;
  Go refuses the document (`testdata/refused/`).
- Redirects: default client follows none (as httpx); cross-origin always
  refused; `WithHTTPClient`'s policy applies to same-origin.
- Response bodies bounded at 1 MiB (`WithMaxResponseSize`); Python has none.
- Transport errors masked as "the request to the API failed", cause logged
  to `slog.Default()`. Timeout and 429 messages are Python's, always shown.
- Header forwarding as Python: `fastmcp.Headers(ctx)` minus `Mcp-*`, never
  replacing a header the request sets; `WithForwardedHeaders` restricts,
  `WithoutForwardedHeaders` disables. Authorization/Cookie never forwarded.
- Unmasked error text has no "Error calling tool 'x': " prefix, matching the
  Go root package (Python adds it).
- No strict unknown-argument check: Python only does it under
  strict_input_validation (default off), and Go root has no such setting.
- Go root validates provider arguments against the listed schema, so a null
  for an optional non-nullable parameter is refused where Python drops it.
- Nested values in query/form/multipart are JSON, not Python repr. Header
  values with line breaks and Latin-1 bodies with non-Latin-1 text are
  refused. Tool text repeats the API's numbers as written (Python rewrites
  them via pydantic).
- `0`/`1` accepted as 3.0 exclusive-bound flags, as pydantic accepts them.

## Root-level gaps to report

- Python gives every tool a default title from its name; Go root does not.
- Python sends `_meta.fastmcp.tags: []` when empty; Go omits it.

## Environment

- Private TMPDIR: `~/tmp/oa29.4xxq`. No background processes left.

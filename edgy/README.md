# Edgy's Pingora fork

This repository is [cloudflare/pingora](https://github.com/cloudflare/pingora) with the
changes [Edgy](https://github.com/cosmic-entropy-official/edgy) needs. Every change is kept
API-compatible with upstream, so Edgy can switch between this fork and crates.io Pingora.

## Branches

| Branch | What it is |
| --- | --- |
| `main` | Upstream `main`, plus this folder and the sync workflow. Merged from upstream weekly. |
| `edgy/vX.Y` | The upstream `X.Y.Z` release tag plus the Edgy patches, one commit per change. Edgy's `[patch.crates-io]` points here. The newest one is current. |
| `sync/X.Y.Z` | Made by the sync workflow: the Edgy patches moved onto upstream release `X.Y.Z`, opened as a pull request into `edgy/vX.Y`. |

Older `edgy/vX.Y` branches are kept so released Edgy versions keep building.

## Staying current with upstream

`.github/workflows/edgy-sync-upstream.yml` runs every Monday (and on demand from the
Actions tab, optionally for one tag). It runs `edgy/sync-upstream.sh --push`, which:

1. merges upstream `main` into `main`;
2. when upstream has a release the newest `edgy/vX.Y` does not contain:
   - **patch release** (0.9.1 to 0.9.2): merges the tag into `edgy/v0.9` on `sync/0.9.2`;
   - **new minor** (0.9 to 0.10): creates `edgy/v0.10` at the pristine tag and replays the
     patch stack onto it on `sync/0.10.0`. Patches upstream already ships are dropped
     automatically;
3. checks that the patched crates build, then opens a pull request `sync/<tag>` into
   `edgy/vX.Y`. If the patches conflict, it opens an issue instead.

After merging the pull request, bump Edgy: set the `pingora-*` versions in its root
`Cargo.toml` to the new release, point `[patch.crates-io]` at the new branch, run
`cargo update -p pingora-core`, and fix any upstream API changes.

Run it by hand the same way (without `--push` it only builds the local `sync/<tag>`
branch, and on a conflict leaves the rebase or merge in progress for you to finish):

```sh
edgy/sync-upstream.sh               # newest upstream release
edgy/sync-upstream.sh --tag 0.10.0  # a specific one
```

### Setup

- Actions must be enabled for the fork (Actions tab), since GitHub disables scheduled
  workflows on forks until then.
- Upstream releases change files under `.github/workflows`, and GitHub refuses those pushes
  from the built-in `GITHUB_TOKEN`. Add a repository secret `EDGY_SYNC_TOKEN`: a fine-grained
  token for this repository with Contents, Pull requests, Issues and Workflows set to
  read and write. Without it the workflow still runs, but its pushes fail whenever the
  upstream delta touches a workflow file.
- Settings > Actions > General: allow GitHub Actions to create pull requests.

## Patches on `edgy/v0.9` (Pingora 0.9.1)

1. **h1 server: send a held-back response header with the first body bytes.** One
   `send(2)` instead of two for a typical Content-Length response.
2. **Zero-copy sendfile for cache hits.** `HandleHit::file_region()`,
   `Session::write_body_sendfile()`, `ProxyHttp::cache_hit_sendfile_filter()`.
3. **HTTP/1 request parsing: status codes, 501 for unknown codings.** 414 / 431 / 505
   instead of a generic 400, HTTP/1.x with x > 1 handled as HTTP/1.1 (RFC 9110 2.5), and
   501 for `Transfer-Encoding: gzip, chunked` (upstream would forward the still-gzipped
   body labelled plain chunked). The rest of the original RFC 9112 patch (absolute-form
   targets, strict Content-Length and Transfer-Encoding) is upstream since 0.9.0 and was
   dropped.
4. **h1: flush every body write.** Content-Length bodies reach the client as each chunk
   arrives (LL-HLS / LL-DASH).
5. **proxy: resume an upstream body that broke mid-transfer.**
   `Session::resume_upstream_body` and `ProxyHttp::upstream_resume_response_filter()`.

Upstream 0.9.0 also shipped a sharded shutdown `Notify`, so the fork's own version of that
change was dropped.

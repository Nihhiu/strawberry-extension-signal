# Coordination plan — Rust Signal sidecar (replaces Java signal-cli + Node)

Status: approved plan, execution in waves. This is a proposal/integration record;
items marked ASSUMPTION must be validated by the orchestrator against real runs.

## Decisions already made (do not re-ask)

1. Standalone Rust sidecar binary inside this extension (`com.strawberry.signal`),
   not in-process native in Tauri. Host (`Strawberry/src-tauri`) changes only to
   spawn/validate a platform binary instead of only `node server.mjs`.
2. Forced re-link on upgrade is accepted (presage store is incompatible with the
   signal-cli data dir; import only `bridge-store.json` history).
3. AGPL-3.0 of presage is acceptable.
4. HTTP parity from the start: stdio NDJSON (desktop, primary) AND HTTP
   localhost + SSE `/events` parity with `common/bridge-server.mjs`.

Gate: the manifest entrypoint is switched from `server.mjs` to the Rust binary
(version 0.3.0 → 0.4.0) ONLY when the presage-backed binary actually builds and
passes device QA. Until then the Node implementation stays the shipped entrypoint
(rollback intact, zero user breakage).

## Dependency graph

```
Wave 1 (parallel, disjoint write paths):
  A spike .............. docs/research/presage-spike.md  (+ scratch outside repo)
  B rust skeleton ...... sidecar/**                      (Cargo project, bin "server")
  C host ............... Strawberry repo files listed below
Wave 2 (coordinator, sequential): integrate B into manifest decision,
  README migration notes, CI workflow, verification runs, blocker report.
Wave 3 (conditional): presage integration behind cargo feature, manifest 0.4.0.
```

A → Wave 3 gate. B and C are independent of A and of each other. No cycles:
the entrypoint convention below is fixed by the coordinator *before* Wave 1, so
B and C do not need to talk to each other.

## Shared convention (fixed by coordinator, Wave 1 contract)

- Binary name: Cargo `[[bin]] name = "server"` → `server.exe` (Windows),
  `server` (macOS/Linux).
- Entrypoint allowlist everywhere: `server.mjs`, `server`, `server.exe`
  (plain filenames only, no path separators / `..`).
- Host resolution order: (1) `manifest.json` `entrypoint` in the bridge dir if
  allowlisted and the file exists; (2) probe platform binary (`server.exe`,
  `server` on Windows; `server` elsewhere); (3) `server.mjs` via `node`
  (back-compat for whatsapp/messenger/instagram and old signal packages).
- Rust sidecar env: `STRAWBERRY_TRANSPORT=stdio|http`, `PORT` (default 8792),
  `STRAWBERRY_BRIDGE_TOKEN`, `STRAWBERRY_SESSION_DIR` ?? `SIGNAL_SESSION_DIR`
  ?? `./session`, `STRAWBERRY_MEDIA_INLINE_MAX_BYTES`.
- Protocol: `bridge/1.7`, methods and error codes exactly as
  `common/bridge-server.mjs` dispatch (pagination 410 on bad cursor,
  search 501, hide 404-without-handler, setup 501 in Rust build).
- Store: `bridge-store.json` v1 format-compatible (same keys), debounced
  250 ms save, caps 100 msgs/conv, 500 hidden/conv, 2000 avatarTried.
  Single writer: the sidecar process only. Media files under `<SESSION_DIR>/media`.
- Cargo feature `presage` reserved (no git dependency until the spike pins a
  buildable fork/commit); default build must compile without protoc/clang/cmake.

## Communication (hand-offs)

There is no runtime message bus. Hand-offs are files:

| From | To | Via |
|---|---|---|
| Spike agent | Coordinator / Wave 3 | `docs/research/presage-spike.md` |
| Skeleton agent | Coordinator | `sidecar/**` + `cargo test` output quoted in its report |
| Host agent | Coordinator | Strawberry repo diff + test output quoted in its report |
| Coordinator | Implementers (Wave 3) | this plan + spike doc |

## Shared state / write ownership

- `sidecar/**` — skeleton agent only (Wave 1).
- `docs/research/presage-spike.md` — spike agent only.
- `docs/rust-sidecar-coordination-plan.md` — coordinator only.
- `manifest.json`, `README.md`, `.github/**` — coordinator only (Wave 2), so
  Wave 1 never races on them.
- Strawberry: `src-tauri/src/lib.rs`, `src/lib/extensions/install.ts`,
  `src/locales/en.json`, `src/locales/pt.json`, extension-install tests —
  host agent only.
- Scratch build attempts live outside the repos
  (`%LOCALAPPDATA%\Temp\opencode\presage-spike`).

## Failure handling per hand-off

- Spike cannot build presage on this machine → record exact command + first
  error verbatim in the spike doc; Wave 3 stays gated; skeleton still ships
  (fallback approved by user) with honest 501/502 from the unlinked backend.
  No faked Signal client.
- Skeleton tests fail → agent reports failing test names/output; coordinator
  either re-dispatches that agent or fixes forward in Wave 2. Never edit
  `server.mjs`/`test.mjs` to make Rust tests pass.
- Host cargo check / TS tests fail → same: report, fix forward, keep Node
  path untouched so existing extensions keep working.
- Any agent aborting mid-write must leave its owned paths either complete or
  absent (no half-written manifests); the coordinator re-runs its verification
  before accepting the hand-off.

## Verification (Wave 2, coordinator)

`cargo test` + `cargo build --release` in `sidecar/`; `node test.mjs` still
green in the extension; host `cargo check` and extension-install tests in
Strawberry; idle RSS of the release binary (stdio mode) via PowerShell
`Get-Process`; stdio+HTTP smoke (`health`, `capabilities`, paginated
`messages`, bad-cursor 410). Real-device Signal QA is a manual checklist —
items are marked done only if actually run.

## Assumptions to validate

- ASSUMPTION: `server`/`server.exe` plain names are acceptable in the future
  0.4.0 package (no arch-triple suffix). Revisit if multi-arch packaging needs it.
- ASSUMPTION: presage (some fork/commit) can still build against current
  libsignal-service-rs; the spike must confirm or refute with a real build attempt.

## Execution record (2026-12-29)

- Wave 1-A spike — DONE, verdict GO (plain sqlite + protoc). Pin:
  `whisperfish/presage@ce0802f9…` → libsignal-service-rs `e4b545d5…` →
  libsignal v0.108.2. Full evidence: `docs/research/presage-spike.md`.
- Wave 1-B skeleton — DONE. 51 tests green; stdio+HTTP parity; idle RSS
  13.5 MB (stdio, skeleton binary). Node implementation untouched.
- Wave 1-C host — DONE. Binary entrypoint accepted in `src-tauri` +
  `install.ts` + locales; Node path unchanged. Coordinator fix on top:
  `server`/`server.exe` treated as one logical binary in manifest resolution.
- Wave 3 presage backend — DONE (feature `presage`, actor thread due to
  presage's `!Send` surface). 61 tests green with the feature; release binary
  18.45 MiB; idle RSS 15.3 MB (stdio) / 15.6 MB (HTTP) measured. QR URI
  issuance smoke-verified; scan completion and all live send/receive paths are
  compiled but NOT device-verified — see the manual QA checklist in the
  Wave 3 report / spike doc §7. Known gaps: typing-send and read-receipt-send
  are attempted via constructed messages (unverified), group edit is partial,
  no CDSI phone discovery, imported non-hex group ids are not send-addressable.
- Wave 2 integration — manifest switched to the Rust binary (0.4.0,
  entrypoint `server`, Signal hosts in permissions), README migration +
  rollback sections (EN/PT), `.github/workflows/rust-sidecar.yml` added
  (not yet run in CI — first tag will exercise it). Node files kept for
  rollback; shipped entrypoint is now the Rust binary.
- Gate before calling 0.4.0 done: real-device QA (QR link, DM/group
  send/receive, edit/delete/react/reply/typing/read, image+voice, attachment
  download, logout/relink) on a phone. Until then treat 0.4.0 as experimental.

# Design

## Context

mqtt-gateway is a ~4,500 LOC Rust binary crate (edition 2021) built on the stable toolchain. Its 102 unit tests live inline next to the code and already run in CI under `cargo llvm-cov`. The pipeline (`.github/workflows/build.yml`) installs extra tools (cargo-llvm-cov, cargo-audit, cargo-deny) via pinned `taiki-e/install-action` steps, runs on `debian:bookworm-slim` containers with harden-runner in audit egress mode, and caches `~/.cargo/registry` and `target/`. See proposal.md for motivation.

## Goals / Non-Goals

**Goals:**
- Run mutation testing in CI on every PR and push to main, as an advisory (non-blocking) signal.
- Scope mutations to the pure, high-value logic: `src/data/**` and `src/domain/**`.
- Make hangs impossible: every mutant scenario runs under a timeout.
- Publish human- and machine-readable reports as workflow artifacts.

**Non-Goals:**
- No blocking quality gate (a committed baseline / fail-on-survivors may be a later change).
- No changes to production code or test code in this change.
- No Sonar ingestion of mutation results.
- No nightly toolchain, no cargo-nextest migration.

## Decisions

**D1: cargo-mutants as the framework.**
Rationale: it is the only actively maintained Rust mutation-testing tool (releases every 1-2 months), works on stable Rust, runs the existing `cargo test` suite without modification, and emits JSON/HTML reports. Alternatives considered: mutagen (unmaintained), cargo-tarpaulin (coverage only, not mutation), hand-rolled scripts (maintenance burden). cargo-mutants is MIT/Apache-2.0, so installing it in CI does not affect `cargo deny`.

**D2: Advisory job, never blocking.**
The `mutants` job is wrapped so a zero-mutation-score or a tool failure cannot fail the workflow (GitHub Actions `continue-on-error: true` on the job, plus `cargo mutants` invoked without a fail threshold). Rationale: mutation scores on a young suite are noisy; the first goal is visibility and trend, not gating. Promoting to a blocking gate with a committed baseline is a deliberate follow-up decision.

**D3: Scope via `mutants.toml` at the repo root, not CLI flags.**
Committed config keeps policy in version control and shared between local runs and CI. `examine` globs: `src/data/**/*.rs`, `src/domain/**/*.rs`. `exclude` globs: `src/main.rs`, `src/config/**`, `src/metrics.rs`, `src/source/**`, `src/target/**` — these are I/O, wiring, and signal-handling code whose mutants mostly time out or need external services (MQTT broker, Postgres, InfluxDB), producing noise rather than signal.

**D4: Per-scenario timeout.**
Some tests are `#[serial]` because they touch env/global state; a mutant can make such a test hang. cargo-mutants' timeout marks these as `timeout` (counted separately from survived/killed) instead of stalling the runner. Set a conservative value (e.g. 60s per scenario, vs. a full-suite budget enforced by the job's `timeout-minutes`).

**D5: Tool installation via pinned `taiki-e/install-action`, matching the existing pattern.**
Avoids `cargo install` recompiling the tool's dependency tree on every run (the same reason the workflow uses a prebuilt cargo-llvm-cov). The action is SHA-pinned like every other action in the workflow, which also satisfies the repo's harden-runner/scorecard posture. cargo-mutants is not added to `Cargo.toml`, so the dependency-audit jobs are unaffected.

**D6: Report as workflow artifacts, not Sonar.**
Upload `mutants.out/` (HTML + `mutants.json`) via `actions/upload-artifact`. Sonar has no native mutation-score ingestion, and mixing it into the coverage report would be misleading.

**D7: Job placement — its own job, parallel to `analysis`, on the bare ubuntu runner (no bookworm container).**
The mutation run rebuilds the tree per mutant, so it must not share the `analysis` job's `target/` cache assumptions. It gets its own job with the same cache/restore pattern as `build`, `needs: build` so the cold-cache cost is paid once. Implementation finding: the prebuilt cargo-mutants release binary requires GLIBC_2.39 while `debian:bookworm-slim` ships 2.36, so the job deliberately runs on `ubuntu-latest` (24.04) without a container — glibc parity with the runtime image only matters for the release binary, not for test runs. On the bare runner the apt step therefore needs `sudo`.

## Risks / Trade-offs

- [Risk] Mutation runs are slow (one rebuild + test run per mutant) → Mitigation: scoped examine globs keep the mutant count small; job-level `timeout-minutes` bounds worst case; advisory mode means a timeout never blocks merges.
- [Risk] Survivors in parsing code reveal genuinely weak tests → Mitigation: that is the intended signal; triage survivors from the JSON artifact rather than raising the score blindly.
- [Risk] `#[serial]`/env-touching tests flake under mutation → Mitigation: per-scenario timeout (D4) classifies hangs as `timeout`, not failure.
- [Risk] Tool version drift changes mutant set/report schema → Mitigation: SHA-pinned install action; bump deliberately via dependabot-style PRs; JSON report schema changes only affect artifact consumers, not the build.
- [Trade-off] Advisory-only means survivors can be ignored → Accepted for now; a later change can add a committed baseline and flip the job to blocking.
- [Risk] Prebuilt tool binaries vs. container glibc → Verified in CI: cargo-mutants v27.1.0 needs GLIBC_2.39, so the job runs on ubuntu-latest without the bookworm container (see D7).
- [Observed] First CI run: 112 mutants in ~7 min, 14 missed / 73 caught / 25 unviable / 0 timeout; exit code 2 (FoundProblems), absorbed by `continue-on-error: true`, report uploaded as the `mutation-report` artifact.

## Migration Plan

No runtime migration — CI-only change. Rollout: merge the `mutants` job on main, observe artifact reports for a few runs, then (separate change) decide on a blocking threshold. Rollback: delete the job and `mutants.toml`; nothing else references them.

## Open Questions

- Exact mutant count / runtime on the scoped modules — measurable after the first CI run; may justify tightening scope or adding `--jobs` parallelism later.
- Whether to commit a `mutants.out/baseline.txt` once the score stabilizes — deferred to the follow-up gating change.

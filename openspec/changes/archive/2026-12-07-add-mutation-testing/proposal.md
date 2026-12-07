# Proposal

## Why

Line coverage (cargo llvm-cov feeding Sonar) tells us which code the 102 unit tests execute, not whether they actually assert behavior. A test can run a line and still accept any output. Mutation testing closes that gap by injecting small faults and checking whether the suite kills them. We want this signal in CI now, as an advisory report, before deciding whether it becomes a blocking gate.

## What Changes

- Add `mutants.toml` at the repo root scoping mutation runs to the pure parsing/domain logic (`src/data/**`, `src/domain/**`) and excluding I/O and wiring code (`src/main.rs`, `src/config/**`, `src/metrics.rs`, `src/source/**`, `src/target/**`).
- Add a new advisory `mutants` job to `.github/workflows/build.yml` that installs cargo-mutants via a pinned `taiki-e/install-action` (same pattern as cargo-audit/cargo-deny/cargo-llvm-cov), runs `cargo mutants` with a per-scenario timeout, and uploads the HTML and JSON reports as workflow artifacts. The job never fails the build.
- No changes to `src/`, no new runtime or dev dependencies; cargo-mutants is a CI-installed tool only.

## Capabilities

### New Capabilities

- None. This is a pure CI/tooling change with no spec-level behavior change; `skip_specs: true` is set in this change's `.openspec.yaml`.

### Modified Capabilities

- None.

## Impact

- `.github/workflows/build.yml`: one new `mutants` job (advisory, `continue-on-error` semantics so it never blocks the pipeline).
- `mutants.toml`: new file at repo root with examine/exclude globs and timeout settings.
- CI only: cargo-mutants is installed in the runner via `taiki-e/install-action` and is not added to `Cargo.toml`, so `cargo deny`/`cargo audit` scope is unchanged.

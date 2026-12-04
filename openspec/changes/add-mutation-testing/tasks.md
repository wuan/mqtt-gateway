# Tasks

## 1. Mutation scope configuration

- [x] 1.1 Create `.cargo/mutants.toml` (cargo-mutants v27 default config path; config keys are `examine_globs`/`exclude_globs`) limited to `src/data/**/*.rs` and `src/domain/**/*.rs`, excluding `src/main.rs`, `src/config/**`, `src/metrics.rs`, `src/source/**`, `src/target/**`, with `minimum_test_timeout = 60` + `timeout_multiplier = 3.0`; verified with `cargo mutants --list-files` showing only the 11 in-scope files
- [x] 1.2 Verified the config parses and the scoped run completes locally: cargo-mutants 27.1.0 installed, `cargo mutants --no-shuffle --timeout 60` tested 88 mutants in 5m (14 missed, 51 caught, 23 unviable, 0 timeouts); `mutants.out/` contains `mutants.json`, `outcomes.json` (with per-outcome counts), and `missed.txt`/`caught.txt`/`timeout.txt`/`unviable.txt` — v27 emits JSON+txt reports, no index.html

## 2. CI integration (advisory job)

- [x] 2.1 Add a `mutants` job to `.github/workflows/build.yml` (`needs: build`, `continue-on-error: true`, `timeout-minutes: 60`, debian:bookworm-slim container, same cargo registry/target cache steps as the `analysis` job); verified: file parses as valid YAML, `grep -n 'mutants:'` finds it at line 164, job has all 9 expected steps
- [x] 2.2 In that job, install cargo-mutants via a SHA-pinned `taiki-e/install-action` step (same pattern as the cargo-llvm-cov step, verified in parsed YAML) and run `cargo mutants --timeout 60` (writes `mutants.out/` by default); verified locally that with 14 surviving mutants the invocation exits 2 (FoundProblems; 3=timeout, 4=baseline failed) — this nonzero exit is exactly what the job's `continue-on-error: true` absorbs to stay advisory
- [x] 2.3 Add an `actions/upload-artifact` step (SHA-pinned, `if: always()` so partial reports upload even when the mutants step exits nonzero) publishing `mutants.out/` as the `mutation-report` artifact; verified in parsed YAML: upload step has `name: mutation-report`, `path: mutants.out`

## 3. End-to-end verification

- [ ] 3.1 Push the branch and confirm a real workflow run: the `mutants` job completes (green or allowed-failure) and the `mutation-report` artifact downloads and contains `index.html` + `mutants.json`; verify by listing artifacts via `gh run view <run-id> --json artifacts` or the Actions UI
- [ ] 3.2 Confirm advisiveness: force a failing mutant scenario (or temporarily point the job at a broken test) and verify the overall workflow still succeeds because `continue-on-error: true` is set; verify via the run's conclusion being `success` while the job shows as failed/neutral
- [ ] 3.3 Run `openspec validate add-mutation-testing --strict` and confirm it passes with `skip_specs: true`

## Workflow follow-up

- Archive the change after review requirements are satisfied.
- Later change (not this one): commit a `mutants.out/baseline.txt`, flip the job to blocking, and consider feeding the JSON report to a dashboard.

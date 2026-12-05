# Redesign the unresolved-review-threads CI gate around the `Code Review` job

## Context

PR #130509 (re-landed #114724) added a gate: while a PR has unresolved **blocking**
AI review threads, the `PR` workflow is *limited* at config time to a tiny subset of
jobs, a separate `Review Threads` commit status + `can_be_merged.py --review-threads`
post-hook block the merge, and a reconciliation workflow re-runs the pipeline when the
threads are resolved. The feature spread across ~12 files and grew several secondary
gates (shared-head-commit fail-close, config-time live-label republish, bugfix-validation
deferral, a `Failed: review threads only` aggregate status).

We want a simpler realization of the same goal — *don't spend the expensive build/test
matrix on code that will change again* — built on praktika's existing dependency
machinery instead of a parallel gate:

- The `Code Review` job itself turns **red** when there are unresolved blocking threads.
- Expensive jobs `run_after` `Code Review`, so a red review **drops** them (GitHub Actions
  skips a job whose `needs.*` reports `pipeline_status=failure`; praktika's `hook_html`
  then marks the transitive closure `DROPPED`, which blocks the merge gate).
- When the author pushes a fix (or a human resolves/dismisses the findings and CI is
  re-run), `Code Review` re-evaluates the live thread state and goes green, releasing the
  downstream jobs.

**Mechanism relied on** (already in the codebase, no changes needed):
- `ci/praktika/runner.py::_pipeline_status` → `"failure"` iff `not result.is_ok() and not
  result.do_not_block_pipeline_on_failure()`; emitted as the job's `pipeline_status` output.
- `ci/praktika/yaml_generator.py:250` downstream `if`: `!contains(needs.*.outputs.pipeline_status, 'failure')`.
  A *filtered/cached* upstream emits empty (not `failure`), so it never blocks downstream —
  only a job that actually ran and failed does.
- `ci/praktika/hook_html.py:258` marks all transitive dependees `DROPPED` on the same condition.
- `ci/praktika/native_jobs.py:1454`+`1460` — `DROPPED` results block `Ready For Merge [PR]`;
  `allow_failure` only exempts the *failing job itself* from the merge count, nothing else.

**Trade-off (accepted):** builds now `run_after` `Code Review`, so even a clean PR waits
for the codex review (~minutes) before builds start. That is the point of the gate: trade
a few minutes of latency to avoid spending hours of build/test compute on code that is
about to change. Infra failures of the review are kept fail-open so they never cost a run.

## Decisions (confirmed with the user)

1. **Gate wiring:** add `Code Review` to `run_after` of the **build jobs** only; tests
   transitively depend on builds and are dropped with them. Explicitly gate any expensive
   job that does **not** descend from a build.
2. **Red trigger:** the job queries **live** unresolved blocking threads (reuse existing
   helpers) and is red iff `> 0`, honoring the `ignore-unresolved-threads` bypass label.
3. **Infra failures:** fail-open — report `do_not_block_pipeline_on_failure` so downstream
   still runs and `retry_infra_failures.yml` retries the review. Only the blocking-threads
   verdict drops downstream.
4. **Re-run behavior** (added by the user): when the current head commit was **already
   reviewed**, skip the expensive codex pass and only evaluate the live blocking-thread
   state — pass if all resolved.
5. **Secondary gates:** drop both the shared-head-commit fail-close and the config-time
   live-label republish in `native_jobs.py`.
6. **Keep:** the docker-digest masking in `digest.py`, and the CI-restart YAML (adapted).

## Part A — Remove the old limited-pipeline approach

- **`ci/jobs/scripts/workflow_hooks/filter_job.py`**: delete the review-threads import
  (`KV_OVERRIDE`, `KV_UNRESOLVED_COUNT`, `should_limit_pipeline`), the
  `REVIEW_THREADS_BUILD_JOBS`/`REVIEW_THREADS_TEST_JOBS`/`REVIEW_THREADS_JOBS` constants and
  their asserts, and the `should_skip_job` block that limits the pipeline (the
  `limited_by_review_threads` branch, ~lines 1076–1104) plus the now-moot "gate may only
  shrink" comment. `PRELIMINARY_JOBS` stays (used elsewhere).
- **`ci/jobs/scripts/workflow_hooks/can_be_merged.py`**: delete `check_review_threads`, the
  `--review-threads` arg handling, and the `review_threads`/`POLICY_FAILURE_MARKER` imports.
  Keep `check` and its draft/label logic.
- **`ci/jobs/scripts/workflow_hooks/new_tests_check.py`**: remove the `KV_PIPELINE_LIMITED`
  import and the deferral block (~lines 255–258). Bugfix jobs are now `DROPPED` (not run) on
  a red review, so there is no spurious "no OK/XFAIL" verdict to defer.
- **`ci/praktika/native_jobs.py`**: revert the review-threads plumbing to pre-PR shape —
  the `_REVIEW_THREADS_*` constants/helpers (~84–117), the `force_all` indirection through
  `unresolved_review_threads_force_all` and the `review_threads_pipeline_limited` kv in the
  filter-hooks / changed-files / cache passes (~1076–1192), and the `Failed: review threads
  only` aggregate status (~1351–1495). Restore `force_all = Settings.CI_FORCE_ALL_LABEL in
  Info().pr_labels`.
- **`ci/workflows/pull_request.py`**: remove the `review_threads.py` pre-hook (line 317) and
  the `can_be_merged.py --review-threads` post-hook (line 331).

## Part B — New gate on the `Code Review` job

- **`ci/jobs/scripts/workflow_hooks/review_threads.py`**: keep it as a thin helper library.
  Retain `is_blocking_review_thread`, `get_unresolved_review_threads_count`,
  `NON_BLOCKING_THREAD_PATTERN`, `AI_REVIEW_BOT_LOGIN`, `review_threads_gate_bypassed`,
  `fetch_live_labels`. Delete the gate-state storage, `merge_gate_verdict`,
  `other_open_prs_on_head`, `record_limited_pipeline_status`, the `KV_*` and
  `REVIEW_THREADS_STATUS_NAME`/`POLICY_FAILURE_MARKER` constants, and the `__main__` pre-hook.
  Rewrite the module docstring for the new role.
- **`ci/jobs/codex_review_job.py`**: after producing the review (or skipping it on a
  re-run), compute the verdict from the **live** blocking-thread count:
  - *Already reviewed this head SHA* → skip the codex subprocess entirely; go straight to
    the thread check. Detect "already reviewed" statelessly from GitHub: an app review
    recorded on the current `info.sha`, or inline review comments whose `commit_id` is the
    current `info.sha` (reuse the reviews/comments queries already in `_update_approval*`).
    `info.run_attempt` is a secondary hint, not the sole signal (an infra-retried attempt-1
    never actually reviewed).
  - `count = get_unresolved_review_threads_count(...)`; `bypassed = review_threads_gate_bypassed(fetch_live_labels(info))`.
  - `count > 0 and not bypassed` → `Result.Status.FAIL`, **exit non-zero** (red check,
    `pipeline_status=failure` → downstream dropped, merge blocked via dropped deps).
  - Otherwise → `OK`.
  - Keep the existing `except Exception` path but report it with
    `do_not_block_pipeline_on_failure=True` (fail-open: downstream still runs, review is
    retried by `retry_infra_failures.yml`).
  - Update the `_pre_review_instructions` text that points at the old gate.
- **`ci/defs/job_configs.py`**: `code_review` keeps `allow_failure=True` (so an infra error
  never adds the review itself to the merge-blockers; the dropped dependents are what block a
  real blocking verdict). No change expected, but confirm during implementation.
- **`ci/workflows/pull_request.py`**: add `Code Review` as a `run_after` dependency of the
  build jobs, e.g. extend the `set_run_after(STYLE_AND_FAST_TESTS)` lists for
  `build_jobs_with_examples` / `extra_validation_build_jobs` to include `JobNames.CODE_REVIEW`
  (define a `CODE_REVIEW_GATED = STYLE_AND_FAST_TESTS + [JobNames.CODE_REVIEW]` or similar).
  Audit the job list for any expensive job that does **not** transitively depend on a build
  (candidates: standalone perf/docs-heavy checks) and add `Code Review` to their `run_after`
  too. Do **not** gate `Code Review`’s own prerequisites (style check, fast test, docker
  builds) or it deadlocks.
- Regenerate the workflow YAML afterwards: `PYTHONPATH=./ci:. python3 -m praktika yaml`
  (updates `.github/workflows/pull_request.yml`). Inspect the generated `needs:` of a build
  and a downstream test to confirm `Code Review` appears transitively.

## Part C — Keep & adapt

- **`ci/praktika/digest.py`**: keep the byte-count masking in `run_in_docker` unchanged.
- **`.github/workflows/rerun_on_review_threads.yml`** (the "restart CI" workflow): keep it,
  but change the recorded-verdict source. It no longer reads a `Review Threads` commit
  status; instead a run is stale-blocked when its `Code Review` job concluded failure while
  **no** blocking thread is unresolved any more (or the bypass label was added). On such an
  event it re-runs the last completed `PR` run for the head commit — cached successes are
  restored, the previously-dropped jobs run, and the re-run’s `Code Review` (now a
  "already-reviewed → threads-only" pass) goes green. Simplify away the limited-vs-full and
  `Finish Workflow`-only branches that only existed for the commit-status design; keep the
  concurrency keying, the fork-PR head-branch resolution, and the scheduled `poll`.
- **`.github/workflows/retry_infra_failures.yml`**: keep the exclusion that stops a
  review-gate failure from being retried as infra. Re-point it from the `Failed: review
  threads only` description to the new signal (the `Code Review` job failed as a policy
  block, i.e. its dependents are dropped) so a genuinely blocked run is not pointlessly
  rerun, while real infra failures still are.
- **`ci/jobs/scripts/workflow_hooks/pr_labels_and_category.py`**: keep the
  `IGNORE_UNRESOLVED_THREADS = "ignore-unresolved-threads"` label (still the bypass).
- **`docs/resources/develop-contribute/contribute/continuous-integration.mdx`**: update the
  section describing the gate to the new job-based behavior (anchors + autogen markers per
  repo rules).

## Summary of the "additional gates" → disposition

| Gate / behavior (current) | Disposition |
|---|---|
| Config-time pipeline limiting to `REVIEW_THREADS_JOBS` | **Drop** → replaced by `run_after` + red `Code Review` |
| Separate `Review Threads` commit status + `check_review_threads` merge gate | **Drop** → merge blocked by dropped dependents / red check |
| Shared-head-commit fail-close (`other_open_prs_on_head`) | **Drop** (existed only for the shared commit status) |
| Config-time live-label republish + `force_all` indirection in `native_jobs.py` | **Drop** → review job reads live labels itself |
| Bugfix-validation deferral (`new_tests_check.py`) | **Drop** → bugfix jobs are `DROPPED`, not failed |
| `Failed: review threads only` aggregate status | **Drop** → not needed without the commit-status reconciliation |
| CI-restart reconciliation workflow | **Keep**, re-pointed to the `Code Review` verdict |
| `retry_infra_failures` exclusion of the gate failure | **Keep**, re-pointed to the new signal |
| Docker-digest byte-count masking (`digest.py`) | **Keep** unchanged |
| `ignore-unresolved-threads` bypass label | **Keep** |

## Branching / process

- New branch off `master` (no commits to `master`; use new commits, no amend/rebase).
- "CI Fix or Improvement" changelog category; follow `.github/PULL_REQUEST_TEMPLATE.md`.

## Verification

1. **YAML generation:** `PYTHONPATH=./ci:. python3 -m praktika yaml`; confirm
   `.github/workflows/pull_request.yml` shows `code_review` in the transitive `needs:` of a
   representative build and a downstream test, and that style/fast-test/docker/`Code Review`
   are **not** gated on `Code Review`.
2. **Unit-level logic:** run the review-threads helpers and the codex verdict path with a
   stubbed GitHub response (blocking count 0 → OK, >0 → FAIL+exit≠0, bypass label → OK,
   exception → `do_not_block`). Prefer a small `.sh`/python harness over new gtests.
3. **Dry-run the gate on a throwaway branch** via `gh workflow run PR --ref <branch>`
   against a PR with a seeded blocking thread: confirm builds/tests are `DROPPED`, the
   report + `Ready For Merge [PR]` are red, and `Code Review` is red; then resolve the
   thread, trigger `rerun_on_review_threads.yml`, and confirm the re-run restores caches,
   runs the dropped jobs, and `Code Review` goes green (threads-only pass).
4. **Infra fail-open:** force the codex subprocess to error; confirm downstream still runs
   and the review is picked up by `retry_infra_failures.yml` (not left as a hard block).
5. Full `praktika yaml` output committed; no stray references to the removed constants
   (`grep -rn "REVIEW_THREADS\|KV_PIPELINE_LIMITED\|POLICY_FAILURE_MARKER\|other_open_prs_on_head"`).

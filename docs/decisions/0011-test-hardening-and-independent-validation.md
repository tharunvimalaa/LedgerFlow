# ADR-0011: Test hardening, CI readiness and independent financial validation

Date: 2026-12-19 · Status: accepted (Stage 1G, conditionally approved; both corrections applied)

## Context
1F left four follow-ups: the CI workflow had never run and did not run the Python tests; the Python
fixture test skipped silently when `python3` was missing; the Mockito dynamic-agent warning was still
printed; and replay counted retries only in one aggregate number, so a delivery that succeeded on a
retry could not be told from one that succeeded first time. 1G also asks for a final, independent
financial validation before any benchmark (1H) is published.

## Decisions

**1. CI runs both suites, with explicit toolchains.** Two jobs (`.github/workflows/ci.yml`):
`ledgersim-python` runs the 76 standard-library tests under `-W error::ResourceWarning`; `maven` runs
`./mvnw -B clean verify` (unit and Docker-backed integration tests). Java is Temurin 25 (the enforcer
rule is `[25,26)`), Python is the `3.14` series, both set once in the workflow `env`. Both jobs check the
interpreter version themselves, so a runner that cannot supply it fails. Surefire and failsafe reports are
uploaded with `if: always()` for 14 days; the Python log likewise. Test forks are killed after 30 minutes.
The workflow has not run: there is no remote.

**2. A missing Python fails; it never skips.** `LedgerSimFixtureIT` asserts that `python3` runs (and, with
`-Dledgerflow.python.expected`, that its version starts with the configured one; CI passes it). A skipped
independent verification looks like a pass, which is worse than a failure.

**3. The Mockito agent is configured, not suppressed.** In `api` (the only module using Mockito),
`maven-dependency-plugin:properties` resolves the mockito-core jar and surefire and failsafe pass
`-javaagent:<jar>`. `-Xshare:off` goes with it because a boot-classpath agent otherwise makes the JVM
print a class-data-sharing notice. No flag that hides the dynamic-attach warning
(`-XX:+EnableDynamicAgentLoading`) is used.

**4. Replay distinguishes four outcomes, per delivery.** `first_attempt_success`, `expected_conflict`,
`recovered_by_idempotent_retry` and `genuine_failure` (plus `mismatch` for a wrong definite answer) partition
every delivery. Rules:
- Only transport errors and 503 are retried, with the identical request, because the API is idempotent.
- A retried delivery may see the replay of its own first attempt (payment: 202, `replayed: true`, effect
  `NONE`, reconciliation `UNCHANGED_<state>` or the expected outcome; invoice: 200 `REPLAYED`). It is
  accepted only in that exact shape; an ordinary delivery that shows a replay is still a mismatch.
- A recovery reports effect `NONE` and is never counted as an additional financial effect. Whether the effect
  exists exactly once is proven by the dashboard comparison and the audits, never by the response.
- Retry exhaustion is a genuine failure with an **unknown** outcome; it is listed as such and fails the run.
- Each delivery that needed more than one attempt carries one label stating only what is established:
  `confirmed_replay` (the response itself says it replayed an earlier committed request),
  `success_after_retry` (a correct response; whether the earlier attempt had committed is not established, since a
  503 or a dropped connection says nothing about it), `expected_rejection_after_retry`, `mismatch_after_retry`,
  `unknown_outcome`. No label claims a "first commit". The list is capped at 200 entries with `list_truncated`;
  the counts are always complete. (The first 1G draft labelled a success after a 503 "first commit on retry",
  which was an unproven inference; corrected in review.)

**5. `FinancialValidation`, a third opinion, in two modes.** A test-side validator (raw SQL, `numeric` sums,
ids-only joins, one repeatable-read snapshot). `validateInFlight` needs no dataset and holds at every committed
instant: it compares the ledger with the business records persisted right now (journals, balances, counters,
tenant links, explainable states) and never requires final counts, totals or state distributions.
`validateFinal` adds every figure of the LedgerSim dataset (events accounted for, aggregate totals, state
distribution) and the strict drained-state rules. It is not the `LedgerAudit` / `BusinessPostingAudit` pair, which
stay the structural and business-posting authorities; it adds what they cannot know, the dataset.
`FinancialValidationIT` proves it can fail: each of 12 defects (triggers, and where needed CHECK constraints,
disabled by a superuser inside a transaction that is always rolled back) and a cross-tenant link are detected by
final validation, the integrity ones also in flight; a correct but incomplete workload passes in flight and fails
final.

**6. Quiescence is explicit.** Anything that compares with the dataset needs a drained workload (all responses
received, all post-commit reconciliation and wake-ups finished, nothing writing). In flight, `PENDING_EVALUATION`
and an `AWAITING_INVOICE` payment whose invoice has just committed are legitimate: recovery is a later
transaction. docs/testing.md lists each check and its mode.

**7. Determinism fixes, with assertions kept.** `aLockTimeoutIsRetriedWithinTheBound` released its lock holder
after a fixed 7 s sleep; it now releases when the retry starts. The grandchild-kill test polls instead of
sleeping 500 ms. `ScratchDatabase` drops a half-built database if its constructor fails.

## Consequences
- The first push to GitHub is the first execution of the CI file; expect to fix runner details then.
- `python3` becomes a build requirement for `./mvnw verify`.
- The validator and the audits agree today; if they disagree, the disagreement is the finding, not noise.
- The replay report schema gained `accounting` and `recovery`; `classes` is unchanged.
- A validator that cannot be run under load would be useless for 1H; the in-flight mode can.

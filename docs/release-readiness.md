# Release readiness review (Stage 3E.5)

Written 2026-12-28 and updated after the Stage 3E conditional approval. **Nothing was committed, pushed, deployed or published**, and no remote exists.
This file records what was checked, what was found, the licence decision and the proposed public release procedure.

## 1. Working-tree review

| Check | Result |
|---|---|
| Personal machine paths (`/Users/<name>`, home directories) | None in any tracked or new file, including the evidence JSON under `docs/deployment-results/` and the captured API JSON. |
| Secrets, tokens, private keys, certificates | None. The only credential-like strings are documented, local-only defaults: `ledgerflow-runtime-local-only`, `ledgerflow-migrator-local-only` (database roles in a disposable local database that publishes no port) and Grafana's `ledgerflow-local-only` (loopback only, overridable). `.env`, `.env.*`, `*.pem`, `*.key` are git-ignored; only `.env.example` files are tracked. |
| Database backups and dumps | None tracked. `backups/` exists on the developer machine, is git-ignored and must never be added. |
| Generated datasets | Only the **intentional** curated demo fixture `deploy/demo/dataset/` (about 100 KB, synthetic, reproduced byte for byte by a unit test) is tracked. `data/`, `datasets/`, `*.jsonl.gz`, `ledgersim/out/`, `benchmarks/out/` are ignored. `docs/benchmark-results/` (largest file 428 KB) is curated evidence. |
| Build artifacts | `target/`, `frontend/dist/`, `frontend/node_modules/`, `frontend/.playwright-browsers/`, `frontend/test-results/`, `deploy/test/out/` (including the raw screenshot capture), `*.class`, `*.log` are ignored. |
| Images | One copy: `docs/demo-site/img/` (11 curated desktop and mobile images, 2 MB), shared by the static demonstration and the README. The 33-image raw capture lives in the ignored `deploy/test/out/screenshots/`. `docs/ui-screenshots/` (Stage 3C, deliberately extreme amounts) is kept as test evidence. |

## 2. Full Git history review (all 28 commits, one branch `main`, no tags, no stashes, no remote)

Method: every commit's tree was searched (one `git grep` per commit), every path ever added was listed, every blob size was listed, and all commit messages were read by pattern.

| Check | Result |
|---|---|
| Private keys and cloud or platform tokens (PEM blocks, `AKIA…`, `ghp_`, `github_pat_`, Slack, `sk-`, Google API key patterns) | None in any commit. |
| Credential-like assignments | Only the documented local-only defaults above, a Maven-wrapper shell fragment and a test's deliberately wrong password. |
| Machine-specific paths and personal data in file content | None (`/Users/…`, `/home/…`, `C:\Users`, the email address and the author's account name do not occur in any file in any commit). |
| Risky files ever added (keys, certificates, `.env`, backups, dumps, archives, jars, classes, CSV, JSONL, databases, `node_modules`, `target/`, logs, `.DS_Store`) | Only `.env.example` and `deploy/.env.example`. The demo fixture JSONL is added by this stage and is not in history yet. |
| Large blobs | The largest is 436 KB (a benchmark result JSON). `.git` is 17 MB. |
| Commit messages | No secrets or paths. They carry `Co-Authored-By: Claude …` trailers, which are part of the history to be preserved. |
| Author metadata | All 28 commits have author and committer `thxrun <messagetotharunvimal@gmail.com>`. The owner explicitly approved publishing this name and email address and asked that history be preserved, so **no history was rewritten or amended** and none should be. |

No finding required action. Limits of this review: it is a pattern and path search, not a replacement for a dedicated scanner; a scanner such as gitleaks run once more before the first push is cheap insurance, but was not installed here and nothing was installed.

## 3. Licence: MIT (decided by the owner)

`LICENSE` holds the standard MIT text, `Copyright (c) 2026 Tharun Vimalaadhithan`, and the README's last section links to it. Third-party software that the optional overlays *run* keeps its own licences and is
not copied into this repository: PostgreSQL (PostgreSQL licence), Apache Kafka and Prometheus (Apache-2.0), nginx (BSD-2), Python (PSF), **Grafana (AGPL-3.0)**, run unmodified as a separate container only in the optional monitoring overlay.
Using an unmodified Grafana image does not place AGPL obligations on this repository's MIT-licensed files; anyone who modifies Grafana and offers it as a network service takes on AGPL duties for that modification.
Maven dependencies keep their own licences; no dependency licence audit was performed in this stage.

## 4. Accuracy review of the documentation

- Benchmark figures in the README were re-checked against `docs/benchmark-report-2h1.md` and `docs/benchmark-report-1h1.md` (286.5 / 358.2 effects per second, 3,486,000 deliveries, 4,993,468 effects, 53,267 conflicts, 92,500 events, 20.1 / 104 ms, 3,970 ms). One sentence that read "steady-state throughput is at least 250 events/s" was replaced by what the data supports: 200/s sustained in 3 of 3 trials and 250/s in 2 of 3. No maximum capacity is claimed anywhere.
- Test counts were taken from runs: LedgerSim 93 tests, `PortableDeploymentFilesTest` 11 tests, the demo test count in `docs/progress.md`. `./mvnw verify` and `stacktest.py all` were not re-run in this stage because no production Java, base compose file or migration changed.
- The documents state that there is **no distributed tracing**, no authentication, no TLS, no user validation (the Blueprint's discovery conversations were not held) and no production readiness claim; measured results (benchmark reports, test evidence) are separated from planned work.
- Corrected in the conditional approval: the seeder's network position (it is not network isolation), the reset commands (real file lists; non-destructive shutdown separated from `down -v`), and the recovery-batch preflight (identity, not counts).

## 5. Open items (not fixed here, by instruction)

- **Kafka `MESSAGE_TOO_LARGE … splitting and retrying` warnings** from the outbox relay during the large distributed seed: recorded as a **Stage 4 investigation**. A plausible but unverified hypothesis is an interaction between producer batching and the 4096-byte topic `max.message.bytes`; the root cause is not established. No Kafka setting or production code was changed, and no loss or failed check was observed.
- No dependency licence audit; no dedicated secret scanner run.
- Verified only on macOS arm64; amd64 under emulation; Linux and Windows unverified.

## 6. Proposed public release procedure (each step needs your explicit approval; none was done)

1. Review this stage's diff and commit it locally (one commit, trailer as usual). Optionally run a secret scanner over the repository once more.
2. Create an empty GitHub repository under your account (name and visibility are your choice; start private).
3. Add it as `origin`, push `main` with the complete history (no force, no rewrite).
4. Check the rendered README on GitHub: the Mermaid diagram, the images under `docs/demo-site/img/`, and the relative links.
5. Optionally publish `docs/demo-site/` with GitHub Pages (a static page with no script that carries its own "captured demonstration, not a running backend" banner), and link it from your portfolio.
6. Only after that, consider making the repository public, and Stage 4.

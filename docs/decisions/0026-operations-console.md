# ADR-0026: The operations console (frontend) and how the gateway serves it

Date: 2026-12-23, amended 2026-12-24 (review corrections) · Status: accepted (2026-12-24, after the verification in
`docs/progress.md`, Stage 3C)

## Context
Stages 3A and 3B gave a portable stack and the read APIs a dashboard needs (ADR-0024, ADR-0025). Stage 3C adds the
console: a read-only browser UI over the real API. It must show money exactly, never invent data, tell "zero" from
"unavailable" from "not applicable", and add no runtime dependency outside the stack. The API has no authentication
and no tenant-list endpoint, and the gateway's Host/Origin rules protect it from other web pages.

## Decision
1. **Stack.** React 19, TypeScript (strict), Vite, Tailwind 4, React Router, TanStack Query and two Radix packages
   (dialog, tabs). No chart library: the only graphics are proportion bars drawn from exact integers. Every version is
   pinned exactly (`.npmrc save-exact`) and `package-lock.json` is committed. Three pins are below the newest release
   on purpose: TypeScript 6.0.3 (typescript-eslint supports TypeScript below 6.1 only), ESLint 9.39 (the a11y plugin
   supports at most ESLint 9) and jsdom 29 (jsdom 31 needs a newer Node than the 24.1 in use here). Revisit when the
   plugins catch up.
2. **Money is never a JavaScript number.** Amounts are the API's decimal strings; they are validated, formatted and
   compared with `BigInt`. An invalid value renders "Invalid amount" and is never repaired. Unknown currencies show raw
   minor units. Every large figure is also shown in raw minor units. Bar widths use floored permille from BigInt
   division and are labelled as proportions. Lint bans `parseFloat`. The money fields are strings, so they are exact.
   Evidence is free-form JSON parsed by the browser, which cannot recover the original digits of a number from 2^53
   up; the console flags any such number (and any fraction) as possibly rounded instead of showing it as exact, and
   its second view is named "parsed JSON" and says it is not the original bytes. A lossless raw view would need a
   custom JSON reader; it was judged not worth the cost for evidence the API stores as strings anyway.
3. **Honest states.** Each value is one of: a number (including zero), unavailable (the request failed or the source is
   not in this mode), not applicable, or stale (shown with its age when a refresh failed). Operations alerts only on
   unresolved recovery work; historical parked counts are history, not an alarm. No throughput, trend or worker-health
   figure is shown, because the API does not provide one.
4. **Tenant selection is scope, not login.** The selector offers the configured demo tenants plus a custom id validated
   against the API's own pattern, with permanent wording that it is not authentication. The choice is kept in
   `localStorage`. Changing tenant resets every filter, page and cached query.
5. **Navigation follows the real data.** There is no journal list; journals are reached through the invoice and
   payment timelines (and by id). Search is exact match on source and reference only, and says so. Cursors are opaque
   and bound to tenant, filters and order, so any change restarts at page one.
6. **Refreshing is bounded and honest.** Everything automatic (interval, window focus, network reconnect) is gated by
   one switch: not paused, not idle for 10 minutes, tab visible. Pausing therefore stops all three on the current view;
   navigating elsewhere and the manual Refresh button still fetch. The interval is 10 s, doubling to 60 s after
   consecutive failed refreshes (counted from the last success, not over the query's lifetime, so one success restores
   10 s); a payment still `PENDING_EVALUATION` polls every 2 s for at most 2 minutes. One request per query is in
   flight (TanStack Query dedupes; abort cancels). Only views that can change refresh: the first page of a list, a
   record, the overview and operations. A deeper list page and a journal (immutable) do not, and their freshness label
   says "Not refreshed automatically" with the reason instead of "Live". A timeline refreshes only while one page is
   loaded: an infinite query re-reads every loaded page, which is unbounded, so with more pages loaded automatic
   refresh is off and "Refresh from start" re-reads the first page and drops the rest.
7. **Gateway serving.** The same nginx image builds the UI in a first stage (`node:24.24.0-slim`, `npm ci
   --ignore-scripts`) and serves `dist/` from the second. Same origin, same loopback port, no new port. Static
   locations accept GET and HEAD only. The SPA fallback is a closed list (`/invoices`, `/payments`, `/exceptions`,
   `/ledger`, `/operations` and their sub-paths); everything else, including `/v1/...` typos, `/actuator/...` and
   missing `/assets/...`, keeps the existing JSON 404. The Host, Origin and Sec-Fetch-Site rules apply to every
   location, unchanged. Hashed assets are immutable-cached; the entry document is `no-store`.
8. **Content-Security-Policy.** `default-src 'none'; script-src 'self'; style-src 'self' 'nonce-…'; img-src 'self'
   data:; font-src 'self'; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'`, with
   nosniff, X-Frame-Options DENY, no-referrer and same-origin resource policies. There is no `unsafe-inline` and no
   `unsafe-eval`. The Radix scroll lock injects one `<style>` element; it carries a per-request nonce. nginx writes
   `$request_id` into the page (`sub_filter` on the `csp-nonce` meta tag) and into the header; the app reads it with
   `get-nonce`. The Vite dev proxy is the only place the policy is absent, and it never ships.
9. **Tenant list at runtime.** `/ui-config.json` is generated at container start from `LEDGERFLOW_DEMO_TENANTS`
   (default `demo-a,demo-b`). Ids that do not match the API pattern are dropped, so the file cannot carry markup or
   anything the API would reject.

## Consequences
- The deployment needs no host Node: the image build is the only place Node runs, and it is reproducible from the
  lockfile.
- A tenant outside the configured list can still be typed in, and any local process that can reach the port can read
  any tenant; the console does not change the API's trust model.
- Only Chromium was exercised, on arm64 macOS.
- A long timeline is read page by page and, once more than one page is loaded, is refreshed only on request.
- Evidence payloads are shown, not interpreted.

## Verification
Unit tests (Vitest), TypeScript and lint, a production build, 67 (synchronous) and 68 (distributed) real-browser tests (Playwright with axe) against
disposable synchronous and distributed stacks seeded with an independent oracle, and gateway checks in
`deploy/test/stacktest.py`. Results are in `docs/progress.md` (Stage 3C).

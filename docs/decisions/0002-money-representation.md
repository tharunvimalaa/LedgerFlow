# ADR-0002: Money as signed 64-bit minor units

Date: 2026-12-18 · Status: accepted (Stage 0)

## Decision
All amounts are `long` minor units (cents for USD), wrapped in the immutable
`dev.ledgerflow.domain.money.Money(amountMinor, currency)` record.

- No `double`/`float` anywhere in amount handling, including JSON parsing and SQL mapping.
- Arithmetic uses `Math.addExact` / `subtractExact` / `negateExact`; overflow throws
  `ArithmeticException` and never wraps or truncates.
- Operations between different currencies are rejected. MVP currency is USD only.
- External inputs (invoice and payment amounts) must be strictly positive (`Money.positive`).
  Negative values are allowed internally for differences and balances.
- Storage: PostgreSQL `bigint`. `SUM(bigint)` returns `numeric` in PostgreSQL, so aggregates must
  be read back with an exact range check, never through a floating-point type.

## Why not BigDecimal
The MVP does no division, rates or fees: allocation is `min(outstanding, unapplied)`, which needs no
rounding. `long` is exact for integers, cheaper on the hot path, maps 1:1 to `bigint`, and makes
overflow explicit. Range: signed 64-bit minor units cover about ±9.22 × 10^18 cents, which is about
±9.22 × 10^16 USD (±92 quadrillion USD), far above any synthetic workload.

## Consequences
- JSON consumers in JavaScript lose precision above 2^53 (about $90 trillion in cents). API input
  validation will bound amounts well below that in Stage 1.
  *Superseded by ADR-0009 (1E.1):* amounts are not bounded; the API writes every amount as a
  decimal string and accepts strings or integers, exact across the whole `long` range.
- A future fee, tax or FX feature needs its own ADR on rounding mode and remainder allocation.
- A test for a real currency mismatch must be added when a second `CurrencyCode` exists.

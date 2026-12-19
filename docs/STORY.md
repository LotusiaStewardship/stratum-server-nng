# stratum-server-nng: the human story

> A production Stratum V1 pool server for Lotus that fetches templates from lotusd over NNG, validates shares, and handles PPLNS payouts (source: README.md).

## Purpose

stratum-server-nng accepts miner connections over Stratum V1, distributes mining jobs fetched from a lotusd node, validates submitted shares, and handles the payout lifecycle from PPLNS reward calculation through coinbase-spending transaction signing and broadcast (source: README.md). It is a single-process Rust binary with contexts for node integration, Stratum core, share processing, accounting, payout, and HTTP API (source: README.md; docs/CONTEXT_MAP.md).

## Who it serves

- Miners who connect over Stratum V1, submit shares, and receive pool payouts (source: README.md).
- Pool operators through the authenticated operator REST API and optional public dashboard (source: README.md).
- The Lotusia network, by submitting found blocks and broadcasting payouts through lotusd (source: README.md).

## Non-negotiables

- PPLNS is the only payout scheme; no alternative scheme trait or implementation exists (source: docs/adrs/004-pplns-only-payout.md).
- VarDiff runs per session, not per worker (source: docs/adrs/001-per-session-vardiff.md).
- Dust is tracked as a per-address running balance, not a FIFO ledger (source: docs/adrs/002-dust-balance-based.md).
- Each session's `extranonce1` derives from a session counter (source: docs/adrs/003-extranonce-from-counter.md).
- All database access uses one SQLite connection serialized through a mutex (source: docs/adrs/005-sqlite-single-connection.md).
- Domain fields use the Rust integer types matching the lotusd FlatBuffers schema (source: docs/adrs/006-canonical-type-alignment.md).
- Payout signing resolves the coinbase vout dynamically and guards against empty payouts (source: docs/adrs/006-coinbase-vout-discovery.md; docs/adrs/007-payout-empty-output-guard.md).
- A share is immutable once persisted and is never deleted; orphaned shares remain in the PPLNS window (source: docs/UBIQUITOUS_LANGUAGE.md).
- The `bitcoinsuite` crates are path dependencies into the sibling checkout and are never published to crates.io (source: AGENTS.md).
- The repository carries the MIT license (source: LICENSE).

## Scope

In scope: Stratum V1 protocol handling, VarDiff, share validation, SQLite accounting, PPLNS payout planning and signing, NNG and RPC node integration, and the operator HTTP API (source: README.md; docs/CONTEXT_MAP.md).

Out of scope: the lotusd node itself, wire and client SDKs, and any payout scheme other than PPLNS (source: README.md; docs/adrs/004-pplns-only-payout.md).

## Why, and where its record lives

- `TODO(owner): Record the pool server's onboarding rationale (easing onboarding for people who want to support the network and earn Lotus) in a local ADR; the existing record is not in this repository.`
- Architecture decisions 001 through 007 record the pool's non-obvious choices (source: docs/adrs/001-per-session-vardiff.md; docs/adrs/002-dust-balance-based.md; docs/adrs/003-extranonce-from-counter.md; docs/adrs/004-pplns-only-payout.md; docs/adrs/005-sqlite-single-connection.md; docs/adrs/006-canonical-type-alignment.md; docs/adrs/007-payout-empty-output-guard.md).
- `TODO(owner): Does the PPLNS plus PPS direction apply to this repository, given ADR 004 makes PPLNS the only scheme?`

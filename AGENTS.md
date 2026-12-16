# stratum-server-nng

Last verified: 2026-12-15

Before starting any implementation, read `docs/CONSTITUTION.md` — it governs all development work here, including documentation, testing, standards, and the required workflow. Every implementation plan must include a "Documentation Updates" subsection.

## Commands

- `cargo test` — the verification gate. All tests must pass before marking work complete.
- `cargo build --release` — production build.
- `cargo run --release` — run the server.

The toolchain is pinned to Rust 1.99.0 via `rust-toolchain.toml`; `gcc-13` is a host system package prerequisite, not a mise tool.

## Non-obvious facts

- Recorded archetype override (Steward ruling, 2026-12-15): the `service` archetype, although the classifier reports `cli` because the crate targets a binary; this is a long-running pool server.
- The `bitcoinsuite` crates are path dependencies into a sibling checkout (one-tree rule); they are never published to crates.io.
- The two Rust module cycles recorded in [REPO.md](REPO.md) (accounting repositories chain, http_api routes chain) are record-only — do not restructure them here.
- The `#[ignore]`d regtest payout-signing tests need an external ADR 004 lotusd binary via `LOTUSD_BIN`; they are outside `cargo test` and CI by design.
- Shared domain model: `docs/CONTEXT_MAP.md`, `docs/UBIQUITOUS_LANGUAGE.md`, and per-context contracts under `docs/contexts/`. Follow the AgentiveStack workflow (`spec`, `domain`, `tdd`, `qa`).

## Boundaries

- Always: run `cargo test` before marking work complete; do not modify or delete pre-existing tests to pass.
- Ask first: changes to `Cargo.toml` or `Cargo.lock`, payout signing or accounting paths (live pool code), and CI configuration.
- Never: publish a bitcoinsuite crate, add a crates.io bitcoinsuite dependency, or merge without a passing verify.

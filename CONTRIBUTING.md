# Contributing

## Setup

1. Clone this repository and the bitcoinsuite checkout beside it; the `Cargo.toml` path dependencies resolve into the sibling checkout (the one-tree rule).
2. Install Rust 1.99.0 (pinned in `rust-toolchain.toml`) and a gcc-13 toolchain on Linux.
3. `cargo build` to confirm the dependency tree resolves.

## Branches

Branch from `master`; the Multica runtime creates the card branch as `agent/<agent>/<issue-key>`. Never push to `master`; changes land through reviewed pull requests.

## Commits

Conventional commit titles: `feat(area):`, `fix(area):`, `docs:`, `chore:`. Describe the change in the body; keep unrelated changes in separate commits.

## Tests

Run `cargo test` before opening a pull request; all tests must pass. The regtest payout-signing tests are `#[ignore]`d because they need an external ADR 004 lotusd binary via `LOTUSD_BIN`; the node-backed acceptance run stays local.

## Pull requests

- Push the card branch and open a PR into its target base: the feature branch
  when one exists, otherwise the default branch. The PR title carries the card
  key (`LOTU-12: <summary>`).
- PR CI must be green at the reviewed head; the review gate and the readiness
  check must pass before the owner reviews.
- The owner reviews and merges. Never push the default branch, merge, rebase a
  pushed branch, or force-push.

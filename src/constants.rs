//! Lotus-specific constants for monetary units, dust limits, and fee defaults.
//!
//! Lotus uses a different base unit than Bitcoin:
//!   1 XPI (Lotus) = 1,000,000 satoshis (base unit)
//!   (Bitcoin: 1 BTC = 100,000,000 satoshis)
//!
//! All constants are derived from lotusd's consensus rules (see amount.h).

/// Base unit conversion: satoshis (base unit) per XPI (Lotus).
/// Lotus defines 1 LOTUS = 1,000,000 SATOSHI.
pub const SATS_PER_XPI: i64 = 1_000_000;

/// Float version for runtime conversions involving f64 values.
pub const SATS_PER_XPI_F64: f64 = 1_000_000.0;

/// Minimum non-dust output value for P2PKH outputs.
/// Standard across Bitcoin-derived chains for P2PKH (34 byte script).
pub const DUST_LIMIT: i64 = 546;

/// Default transaction fee rate in satoshis per kilobyte.
/// 1000 sat/kB = 1 sat/vByte (standard relay minimum).
pub const DEFAULT_TX_FEE_PER_KB: i64 = 1000;

/// Default time window for calculating pool hashrate in `/api/v1/stats`
/// 1800 seconds = 30 minutes / 2-minute block time = 15 block window average
pub const DEFAULT_POOL_HASHRATE_WINDOW_SECS: i64 = 1800;

/// Chain fork id committed to in every sighash once replay protection is
/// active (lotusd `src/script/sighashtype.h`: `CHAIN_FORK_ID = 0x4c4f54`,
/// "LOT"). The pool's payout signer must append this value to the sighash
/// type (`SigHashType::with_fork_value`) when the node's median time past
/// has reached the replay-protection activation time, or lotusd rejects
/// the payout transaction.
pub const CHAIN_FORK_ID: u32 = 0x4c_4f_54;

/// Mainnet replay-protection activation time: the second Kings protocol
/// upgrade, 2026-12-21T20:50:00Z (lotusd `src/chainparams.cpp`
/// `consensus.secondKingsActivationTime`). When the node's
/// `getblockchaininfo.mediantime` reaches this timestamp, every signature
/// must commit to [`CHAIN_FORK_ID`].
pub const REPLAY_PROTECTION_ACTIVATION_MAINNET: i64 = 1_797_886_200;

/// Testnet replay-protection activation time: mainnet minus 21 days
/// (lotusd `src/chainparams.cpp`: `testnetActivationOffset = 21 * 24 * 3600`).
pub const REPLAY_PROTECTION_ACTIVATION_TESTNET: i64 =
    REPLAY_PROTECTION_ACTIVATION_MAINNET - 21 * 24 * 3600;

/// Extra leeway past the activation time before the stale-node guard fires.
///
/// If the pool's node still reports a fork-0 chain (`mediantime <
/// activation_time`) while the wall clock is more than this margin past the
/// activation time, the node is stale or misconfigured (e.g. wrong
/// `-replayprotectionactivationtime`). Signing fork 0 then would produce
/// payouts the activated network rejects (or worse, replayable ones), so the
/// batch is skipped instead. 3600 seconds = 1 hour.
pub const REPLAY_PROTECTION_SAFETY_MARGIN: i64 = 3_600;

/// Default replay-protection activation time for the pool's configured
/// network. Mirrors lotusd's chainparams: mainnet activates at
/// [`REPLAY_PROTECTION_ACTIVATION_MAINNET`], testnet 21 days earlier, and
/// regtest uses the mainnet time (lotusd's `CRegTestParams` copies the
/// mainnet activation; regtest runs activate early via the node's
/// `-replayprotectionactivationtime` override). Unknown networks fall back
/// to the mainnet value.
///
/// The pool's own node is the authority on when replay protection is active:
/// the activation time is only compared against the node's `mediantime`.
/// Set `pool.signing.replay_protection_activation_time` in config.toml when
/// the node runs with a custom `-replayprotectionactivationtime`.
pub fn default_replay_protection_activation_time(network: &str) -> i64 {
    match network {
        "testnet" => REPLAY_PROTECTION_ACTIVATION_TESTNET,
        _ => REPLAY_PROTECTION_ACTIVATION_MAINNET,
    }
}

/// Mainnet split-marker activation time: the second Kings protocol upgrade,
/// 2026-12-21T20:50:00Z (lotusd `src/chainparams.cpp`
/// `consensus.splitMarkerActivationTime`). This is a SECOND gate, resolved
/// separately from [`REPLAY_PROTECTION_ACTIVATION_MAINNET`]: when the node's
/// `getblockchaininfo.mediantime` reaches this timestamp, payout
/// transactions must end with the split marker AND every signature preimage
/// must commit to the chain anchor.
pub const SPLIT_MARKER_ACTIVATION_MAINNET: i64 = 1_797_886_200;

/// Testnet split-marker activation time (lotusd `src/chainparams.cpp`:
/// `splitMarkerActivationTime` on testnet). Distinct from the testnet
/// replay-protection time — the two gates activate independently.
pub const SPLIT_MARKER_ACTIVATION_TESTNET: i64 = 1_796_849_400;

/// Default split-marker activation time for the pool's configured network.
/// Mirrors lotusd's chainparams: mainnet activates at
/// [`SPLIT_MARKER_ACTIVATION_MAINNET`], testnet at
/// [`SPLIT_MARKER_ACTIVATION_TESTNET`], and regtest uses the mainnet time
/// (lotusd's `CRegTestParams` copies the mainnet activation; regtest runs
/// activate early via the node's `-splitmarkeractivationtime` override).
/// Unknown networks fall back to the mainnet value.
///
/// The pool's own node is the authority on when the split-marker rules are
/// active: the activation time is only compared against the node's
/// `mediantime`. Set `pool.signing.split_marker_activation_time` in
/// config.toml when the node runs with a custom
/// `-splitmarkeractivationtime`.
pub fn default_split_marker_activation_time(network: &str) -> i64 {
    match network {
        "testnet" => SPLIT_MARKER_ACTIVATION_TESTNET,
        _ => SPLIT_MARKER_ACTIVATION_MAINNET,
    }
}

/// Mainnet chain anchor (ADR 004, rule 2), RPC display hex: the block hash
/// of the mainnet block at lotusd's `consensus.chainAnchorHeight`
/// (1,428,771, lotusd `src/chainparams.cpp`). Every payout signature
/// preimage ends with this block hash in internal byte order while the
/// split-marker rules are active.
pub const CHAIN_ANCHOR_HEX_MAINNET: &str =
    "00000000004111e12901565a58cf742179df60679dba1c47696ba0cff0f6927c";

/// Testnet chain anchor (ADR 004, rule 2), RPC display hex: height 1,428,771
/// does not exist on testnet, so the anchor is testnet's genesis block
/// (lotusd `src/chainparams.cpp`, `chainAnchorHeight = 0` + genesis assert).
pub const CHAIN_ANCHOR_HEX_TESTNET: &str =
    "00000000080a6c9633aae9d24b9acda10d7e6b028e7aa714069798d18ca7bad1";

/// Regtest chain anchor (ADR 004, rule 2), RPC display hex: the regtest
/// genesis block (lotusd `src/chainparams.cpp`, `chainAnchorHeight = 0` +
/// genesis assert) — identical to `getblockhash 0` on any regtest node.
pub const CHAIN_ANCHOR_HEX_REGTEST: &str =
    "106050de32db2a668422cc34aa0f96d739d4189b8e5d6e763deeca527bba9c9f";

/// Default chain anchor hex for the pool's configured network. Mirrors
/// lotusd's chainparams: mainnet anchors at block 1,428,771, testnet and
/// regtest anchor at their genesis blocks. A node on a chain forked from
/// these constants (or running an unusual `-chainanchorheight` override)
/// needs `pool.signing.chain_anchor` set to match — a payout signature
/// committing to the wrong anchor is rejected by every activated node.
pub fn default_chain_anchor_hex(network: &str) -> &'static str {
    match network {
        "testnet" => CHAIN_ANCHOR_HEX_TESTNET,
        "regtest" => CHAIN_ANCHOR_HEX_REGTEST,
        _ => CHAIN_ANCHOR_HEX_MAINNET,
    }
}

pub mod external;
pub mod internal;

use crate::payout::plan::PayoutPlan;
use async_trait::async_trait;

/// Data needed by a Signer to build and submit a payout transaction.
///
/// Combines the payout plan (who gets paid what) with the on-chain coinbase
/// UTXO data needed to construct the spending transaction.
#[derive(Debug, Clone)]
pub struct SignedBatchData {
    /// The payout plan describing miner distributions.
    pub plan: PayoutPlan,
    /// Transaction ID of the coinbase transaction being spent.
    pub coinbase_txid: String,
    /// Output index of the coinbase output (typically 1 in Lotus coinbase tx).
    pub coinbase_vout: u32,
    /// Amount of the coinbase output in satoshis.
    pub coinbase_amount: i64,
    /// Hex-encoded scriptPubKey of the coinbase output.
    pub coinbase_script_pubkey_hex: String,
    /// Chain fork id the payout signature must commit to, resolved from the
    /// node's chain state (see `JsonRpcClient::get_chain_fork_id`): 0 before
    /// the replay-protection activation time, `CHAIN_FORK_ID` (0x4c4f54)
    /// at or past it. The signer passes this to
    /// `SigHashType::with_fork_value` — signatures committing to the wrong
    /// fork value are rejected once replay protection is active.
    pub chain_fork_id: u32,
    /// Chain anchor (ADR 004, rule 2): the validating chain's anchor block
    /// hash in internal byte order, appended to every signature preimage
    /// while the split-marker rules are active. Resolved once from
    /// configuration (`pool.signing.chain_anchor` or the network default,
    /// see `resolve_chain_anchor`) — a payout signed against the wrong
    /// anchor is rejected by every node with the rules active.
    pub chain_anchor: [u8; 32],
    /// Second payout gate (see `resolve_split_marker_activation_time`):
    /// whether the batch's node MTP has reached the split-marker activation
    /// time. When true the signer ends the transaction with the split
    /// marker and commits every signature preimage to `chain_anchor`; when
    /// false the payout is signed marker-less and unanchored (valid while
    /// the split-marker rules are inactive). The fork id gate
    /// (`chain_fork_id`) is resolved independently.
    pub split_marker_active: bool,
}

/// Resolve the split-marker activation time for the pool: an explicit
/// config/env override wins, otherwise the network default (mainnet and
/// regtest at the second Kings upgrade instant, testnet earlier — lotusd
/// chainparams).
pub fn resolve_split_marker_activation_time(network: &str, override_time: Option<i64>) -> i64 {
    override_time.unwrap_or_else(|| {
        crate::constants::default_split_marker_activation_time(network)
    })
}

/// Parse a chain anchor from 64-char RPC display hex into the internal byte
/// order the signature preimage appends.
pub fn parse_chain_anchor_hex(hex: &str) -> anyhow::Result<[u8; 32]> {
    use bitcoinsuite_core::{BitcoinSuiteError, Hashed, Sha256d};
    let parsed = Sha256d::from_hex_be(hex).map_err(|e: BitcoinSuiteError| {
        anyhow::anyhow!(
            "invalid chain anchor hex '{}': {} (expected 64-char block hash hex)",
            hex,
            e
        )
    })?;
    let mut anchor = [0u8; 32];
    anchor.copy_from_slice(parsed.byte_array());
    Ok(anchor)
}

/// Resolve the chain anchor for the pool: an explicit config override wins,
/// otherwise the network default (mainnet anchors at block 1,428,771,
/// testnet and regtest at their genesis blocks — lotusd chainparams).
pub fn resolve_chain_anchor(
    network: &str,
    chain_anchor_hex: Option<&str>,
) -> anyhow::Result<[u8; 32]> {
    let hex = match chain_anchor_hex {
        Some(hex) => hex,
        None => crate::constants::default_chain_anchor_hex(network),
    };
    parse_chain_anchor_hex(hex)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A known block hash parses to the internal byte order the preimage
    /// appends: the reversed display hex.
    #[test]
    fn test_parse_chain_anchor_hex_reverses_display_order() {
        let display = crate::constants::CHAIN_ANCHOR_HEX_REGTEST;
        let anchor = parse_chain_anchor_hex(display).expect("valid anchor hex");
        let mut expected = hex::decode(display).expect("hex decodes");
        expected.reverse();
        assert_eq!(&anchor[..], &expected[..]);
    }

    /// Anchors shorter or longer than 32 bytes are rejected with a clear
    /// error — never sign against a truncated anchor.
    #[test]
    fn test_parse_chain_anchor_hex_rejects_bad_hex() {
        for bad in ["", "00", "zz", &"00".repeat(31)[..], &"ab".repeat(33)] {
            let err = parse_chain_anchor_hex(bad).expect_err("must reject bad hex");
            assert!(
                err.to_string().contains("invalid chain anchor"),
                "error should mention 'invalid chain anchor', got: {err}"
            );
        }
    }

    /// Network defaults mirror lotusd chainparams: mainnet anchors at block
    /// 1,428,771, testnet and regtest at their genesis blocks; an explicit
    /// override wins over the default.
    #[test]
    fn test_resolve_chain_anchor_network_defaults_and_override() {
        assert_eq!(
            resolve_chain_anchor("mainnet", None).expect("mainnet default"),
            parse_chain_anchor_hex(crate::constants::CHAIN_ANCHOR_HEX_MAINNET).unwrap()
        );
        assert_eq!(
            resolve_chain_anchor("testnet", None).expect("testnet default"),
            parse_chain_anchor_hex(crate::constants::CHAIN_ANCHOR_HEX_TESTNET).unwrap()
        );
        assert_eq!(
            resolve_chain_anchor("regtest", None).expect("regtest default"),
            parse_chain_anchor_hex(crate::constants::CHAIN_ANCHOR_HEX_REGTEST).unwrap()
        );
        // Unknown networks fall back to the mainnet anchor (same policy as
        // default_replay_protection_activation_time).
        assert_eq!(
            resolve_chain_anchor("testnet4", None).expect("fallback"),
            parse_chain_anchor_hex(crate::constants::CHAIN_ANCHOR_HEX_MAINNET).unwrap()
        );
        // Explicit override wins.
        let override_anchor = resolve_chain_anchor("regtest", Some(&"11".repeat(32)));
        assert_eq!(
            override_anchor.expect("override"),
            [0x11; 32],
            "explicit chain_anchor config must win over the network default"
        );
    }

    /// Split-marker activation resolution mirrors the fork-id resolution:
    /// network defaults (mainnet and regtest at the second Kings instant,
    /// testnet earlier — lotusd chainparams) with the config override
    /// winning over the default.
    #[test]
    fn test_resolve_split_marker_activation_time_defaults_and_override() {
        use crate::constants::{
            default_split_marker_activation_time, SPLIT_MARKER_ACTIVATION_MAINNET,
            SPLIT_MARKER_ACTIVATION_TESTNET,
        };

        assert_eq!(
            resolve_split_marker_activation_time("mainnet", None),
            SPLIT_MARKER_ACTIVATION_MAINNET
        );
        assert_eq!(
            resolve_split_marker_activation_time("testnet", None),
            SPLIT_MARKER_ACTIVATION_TESTNET,
            "testnet defaults to its own split-marker instant"
        );
        assert_eq!(
            resolve_split_marker_activation_time("regtest", None),
            SPLIT_MARKER_ACTIVATION_MAINNET,
            "regtest uses the mainnet time (regtest runs override via the node flag)"
        );
        // Unknown networks fall back to the mainnet value (same policy as
        // default_replay_protection_activation_time).
        assert_eq!(
            resolve_split_marker_activation_time("testnet4", None),
            SPLIT_MARKER_ACTIVATION_MAINNET
        );
        // The defaults must match the constants module's own resolution.
        for network in ["mainnet", "testnet", "regtest", "signet"] {
            assert_eq!(
                resolve_split_marker_activation_time(network, None),
                default_split_marker_activation_time(network),
            );
        }
        // Explicit override wins over every network default.
        assert_eq!(
            resolve_split_marker_activation_time("mainnet", Some(12345)),
            12345,
            "explicit split_marker_activation_time config must win over the network default"
        );
        assert_eq!(
            resolve_split_marker_activation_time("testnet", Some(0)),
            0,
            "an override of 0 (always active, the regtest acceptance setting) must win"
        );
    }
}

/// Abstraction for signing and submitting payout transactions.
///
/// Implementations handle the mechanics of building a payout transaction
/// from a [`SignedBatchData`], signing it (either in-process or via an
/// external service), and broadcasting it to the Lotus network.
#[async_trait]
pub trait Signer: Send + Sync {
    /// Sign and submit a payout transaction.
    ///
    /// Returns the transaction ID on success, or an error describing what
    /// went wrong (e.g., RPC failure, invalid key, webhook error).
    async fn sign_and_submit(&self, data: &SignedBatchData) -> anyhow::Result<String>;
}

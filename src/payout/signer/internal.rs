use anyhow::Result;
use async_trait::async_trait;
use std::sync::Arc;

use bitcoinsuite_core::{
    ecc::{Ecc, PubKey, SecKey},
    BitcoinCode, BytesMut, Hashed, LotusAddress, OutPoint, P2PKHSignatory, Script, SequenceNo,
    Sha256d, SigHashType, SignData, SignField, TxBuilder, TxBuilderInput, TxBuilderOutput,
    TxInput, TxOutput, UnhashedTx,
};
use bitcoinsuite_ecc_secp256k1::EccSecp256k1;

use super::{SignedBatchData, Signer};
use crate::node_integration::JsonRpcClient;
use crate::payout_info;

/// Signer that builds, signs, and broadcasts payout transactions using an
/// in-process private key.
///
/// The private key is provided as hex (64 chars) or WIF format at
/// construction time. Transaction building uses `bitcoinsuite-core` types
/// under the ADR 004 rules, split across TWO gates resolved per batch
/// (fields on [`SignedBatchData`]):
///
/// - **Fork id gate** (`chain_fork_id`): signatures always commit to the
///   batch's chain fork id (0 before the replay-protection activation,
///   `CHAIN_FORK_ID` at/after it).
/// - **Split-marker gate** (`split_marker_active`): when the batch's node
///   MTP has reached the split-marker activation time, the split marker
///   (rule 1) is appended as the LAST output and the chain anchor (rule 2)
///   is committed to in every signature preimage via
///   `TxBuilder::sign_with_chain_anchor`; before it the payout is signed
///   marker-less and unanchored via `TxBuilder::sign` (both valid pre-gate).
///
/// Broadcasting goes through the configured Lotus JSON-RPC node.
pub struct InternalSigner {
    seckey: SecKey,
    pubkey: PubKey,
    rpc_client: Arc<JsonRpcClient>,
    tx_fee_per_kb: i64,
}

impl InternalSigner {
    /// Create a new internal signer.
    ///
    /// `private_key` — 32-byte hex string (64 chars) or WIF-encoded secret key.
    /// `rpc_client` — shared JSON-RPC client for broadcasting.
    /// `tx_fee_per_kb` — fee rate in sat/kB for payout transactions.
    pub fn new(
        private_key: &str,
        rpc_client: Arc<JsonRpcClient>,
        tx_fee_per_kb: i64,
    ) -> Result<Self> {
        let parsed = SecKey::from_hex_or_wif(private_key)
            .map_err(|e| anyhow::anyhow!("invalid private key: {}", e))?;
        let arr: [u8; 32] = parsed
            .as_slice()
            .try_into()
            .expect("SecKey::from_hex_or_wif always returns 32 bytes");

        let ecc = EccSecp256k1::default();
        let seckey = ecc
            .seckey_from_array(arr)
            .map_err(|e| anyhow::anyhow!("invalid private key: {}", e))?;
        let pubkey = ecc.derive_pubkey(&seckey);
        Ok(Self {
            seckey,
            pubkey,
            rpc_client,
            tx_fee_per_kb,
        })
    }
}

#[async_trait]
impl Signer for InternalSigner {
    async fn sign_and_submit(&self, data: &SignedBatchData) -> Result<String> {
        // Build and sign the payout transaction
        let signed_tx = self.build_signed_payout_tx(data)?;

        // Serialize to hex
        let mut buf = BytesMut::new();
        signed_tx.ser_to(&mut buf);
        let tx_hex = hex::encode(buf.freeze());

        // Broadcast via JSON-RPC and return txid
        let txid = self.rpc_client.send_raw_transaction(&tx_hex).await?;
        payout_info!(
            retry_key = %data.plan.retry_key,
            round_id = data.plan.round_id,
            chain_fork_id = data.chain_fork_id,
            txid = %txid,
            "payout transaction signed and broadcast",
        );
        Ok(txid)
    }
}

impl InternalSigner {
    /// Build and sign the payout transaction without broadcasting.
    ///
    /// Public so operators (and tests) can inspect exactly what would be
    /// broadcast: signatures committed to the batch's chain fork id, plus —
    /// when the batch is past the split-marker gate — the split marker as
    /// the last output and the chain anchor committed in every preimage.
    pub fn build_signed_payout_tx(&self, data: &SignedBatchData) -> Result<UnhashedTx> {
        let ecc = EccSecp256k1::default();
        let tx_builder = self.build_payout_tx(data)?;
        sign_for_batch(tx_builder, &ecc, self.tx_fee_per_kb, crate::constants::DUST_LIMIT, data)
            .map_err(|e| anyhow::anyhow!("transaction signing failed: {}", e))
    }

    /// Build an unsigned payout transaction with signatories attached.
    fn build_payout_tx(&self, data: &SignedBatchData) -> Result<TxBuilder> {
        // Pool fee REQUIRED (build-time guard): a payout transaction is only
        // built when a pool-fee output can be produced — a positive fee
        // amount AND a configured fee address (the Leftover output the
        // transaction fee is deducted from). Zero-fee-configured payouts
        // would leave the builder without a fee sink (the whole fee would
        // then come out of miner payouts) and are refused instead. Mirrors
        // the startup validation in main.rs.
        anyhow::ensure!(
            data.plan.pool_fee_amount > 0 && data.plan.pool_fee_address.is_some(),
            "refusing to build payout tx without a pool fee: pool_fee_amount={} \
             pool_fee_address={} — payouts REQUIRE a pool-fee output; configure \
             [pool.fee] with fee_bps > 0 and fee_address, or disable payouts with \
             pool.pplns.payout_enabled = false",
            data.plan.pool_fee_amount,
            data.plan
                .pool_fee_address
                .as_deref()
                .unwrap_or("<unset>"),
        );

        // Safety guard: refuse to build a tx with zero miner outputs.
        // Without this, a Leftover-only fee output would absorb the entire
        // coinbase value, sending the full block reward to the pool fee address.
        if data.plan.outputs.is_empty() {
            anyhow::bail!(
                "refusing to build payout tx with zero miner outputs (batch has {} payees? pool_fee={})",
                data.plan.outputs.len(),
                data.plan.pool_fee_amount,
            );
        }

        // -- Coinbase input --
        let coinbase_txid = Sha256d::from_hex_be(&data.coinbase_txid)
            .map_err(|e| anyhow::anyhow!("invalid coinbase txid: {}", e))?;

        let coinbase_script_bytes = hex::decode(&data.coinbase_script_pubkey_hex)
            .map_err(|e| anyhow::anyhow!("invalid coinbase script hex: {}", e))?;
        let coinbase_script = Script::from_slice(&coinbase_script_bytes);

        let signatory = P2PKHSignatory {
            seckey: self.seckey.clone(),
            pubkey: self.pubkey.clone(),
            // Commit to the replay-protection chain fork id resolved for this
            // batch: fork value 0 before activation, CHAIN_FORK_ID at/after.
            // lotusd rejects payouts whose sighash carries the wrong fork value.
            // Past the split-marker gate the chain anchor is committed
            // additionally by `sign_with_chain_anchor`, which appends the
            // anchor block hash to every preimage (rule 2).
            sig_hash_type: SigHashType::ALL_BIP143.with_fork_value(data.chain_fork_id),
        };

        let tx_input = TxInput {
            prev_out: OutPoint {
                txid: coinbase_txid,
                out_idx: data.coinbase_vout,
            },
            script: Script::default(),
            sequence: SequenceNo::finalized(),
            sign_data: Some(SignData::new(vec![
                SignField::Value(data.coinbase_amount),
                SignField::OutputScript(coinbase_script),
            ])),
        };

        let mut builder = TxBuilder {
            version: 2,
            inputs: vec![TxBuilderInput::new(tx_input, Box::new(signatory))],
            outputs: Vec::new(),
            lock_time: 0,
        };

        // -- Miner payout outputs --
        for output in &data.plan.outputs {
            let addr_script = address_to_script(&output.payout_address)?;
            builder.outputs.push(TxBuilderOutput::Fixed(TxOutput {
                value: output.amount,
                script: addr_script,
            }));
        }

        // -- Pool fee output (if configured) — use Leftover so TxBuilder
        // deducts the transaction fee from the pool's share.
        if let Some(ref fee_address) = data.plan.pool_fee_address {
            if data.plan.pool_fee_amount > 0 {
                let fee_script = address_to_script(fee_address)?;
                builder.outputs.push(TxBuilderOutput::Leftover(fee_script));
            }
        }

        // -- Split marker (ADR 004, rule 1): appended as the LAST output,
        // after every payout and fee output — but ONLY once the batch is
        // past the split-marker gate (`split_marker_active`). Pre-gate the
        // rules are inactive: lotusd accepts marker-less, unanchored payout
        // transactions, and appending a marker early is pointless shape the
        // node ignores. lotusd refuses any non-coinbase transaction that
        // does not end with the marker (`bad-txns-split-marker-missing`)
        // once the rules are active, and refuses a marker anywhere but last
        // or with any value but -2 (`bad-txns-split-marker`). The marker
        // carries -2 satoshis and is excluded from every value and fee sum
        // by the 0.3.0 builder (matching lotusd's GetValueOut), so it costs
        // the payouts nothing: miner outputs keep exactly their plan amounts
        // and the pool fee output absorbs the whole transaction fee.
        if data.split_marker_active {
            builder.outputs.push(TxBuilderOutput::split_marker());
        }

        Ok(builder)
    }
}

/// Thin private wrapper over the bitcoinsuite-core signing entry points so
/// an upstream API rename is a one-line swap: the split-marker gate picks
/// the anchored path (`sign_with_chain_anchor` — marker + anchor
/// commitments) or the pre-gate path (`sign` — pre-anchor semantics, no
/// marker required by the builder, no anchor committed).
fn sign_for_batch(
    builder: TxBuilder,
    ecc: &dyn Ecc,
    fee_per_kb: i64,
    dust_limit: i64,
    data: &SignedBatchData,
) -> std::result::Result<UnhashedTx, bitcoinsuite_core::BitcoinSuiteError> {
    if data.split_marker_active {
        builder.sign_with_chain_anchor(ecc, fee_per_kb, dust_limit, data.chain_anchor)
    } else {
        builder.sign(ecc, fee_per_kb, dust_limit)
    }
}

/// Convert a Lotus address string to its locking Script.
fn address_to_script(address: &str) -> Result<Script> {
    let lotus_addr: LotusAddress = address
        .parse()
        .map_err(|e| anyhow::anyhow!("invalid payout address '{}': {}", address, e))?;
    Ok(lotus_addr.script().clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node_integration::JsonRpcClient;
    use crate::payout::plan::PayoutPlan;
    use serde_json::json;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    /// Helper: spawn a mock JSON-RPC server that returns a canned response.
    /// Returns the URL and a shared buffer capturing the request body.
    async fn spawn_mock_rpc(
        response: serde_json::Value,
    ) -> (String, Arc<std::sync::Mutex<Option<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let url = format!("http://{}", addr);

        let captured = Arc::new(std::sync::Mutex::new(None::<String>));
        let captured_clone = captured.clone();

        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 8192];
            let n = stream.read(&mut buf).await.unwrap();
            let request = String::from_utf8_lossy(&buf[..n]).to_string();
            *captured_clone.lock().unwrap() = Some(request);

            let response_body = serde_json::to_string(&response).unwrap();
            let http_response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                response_body.len(),
                response_body,
            );
            stream.write_all(http_response.as_bytes()).await.unwrap();
            stream.flush().await.unwrap();
        });

        (url, captured)
    }

    /// Generate a valid Lotus address from a dummy pubkey hash.
    fn lotus_addr_from_hash(index: u8) -> String {
        use bitcoinsuite_core::ShaRmd160;
        let hash = ShaRmd160::new([index; 20]);
        let script = Script::p2pkh(&hash);
        let addr = LotusAddress::from_script("lotus", bitcoinsuite_core::Net::Mainnet, &script)
            .expect("valid P2PKH test address");
        addr.as_str().to_string()
    }

    /// Create a minimal SignedBatchData for testing.
    fn test_signed_batch_data() -> SignedBatchData {
        let miner1 = lotus_addr_from_hash(1);
        let miner2 = lotus_addr_from_hash(2);
        let fee_addr = lotus_addr_from_hash(0xaa);

        SignedBatchData {
            plan: PayoutPlan {
                round_id: 1,
                block_height: 1000,
                block_hash: "0000000000000000000000000000000000000000000000000000000000000000"
                    .to_string(),
                network_difficulty: 100.0,
                total_work_units: 5000.0,
                gross_reward: 50000,
                pool_fee_amount: 500,
                pool_fee_address: Some(fee_addr),
                outputs: vec![
                    crate::payout::plan::PayoutOutput {
                        payout_address: miner1,
                        worker_id: 1,
                        amount: 30000,
                        dust_carried_forward: 0,
                    },
                    crate::payout::plan::PayoutOutput {
                        payout_address: miner2,
                        worker_id: 2,
                        amount: 19500,
                        dust_carried_forward: 0,
                    },
                ],
                dust_carried_forward_total: 0,
                retry_key: "test:2".to_string(),
            },
            coinbase_txid: "0000000000000000000000000000000000000000000000000000000000000001"
                .to_string(),
            coinbase_vout: 0,
            coinbase_amount: 50000,
            coinbase_script_pubkey_hex: "76a914000000000000000000000000000000000000000088ac"
                .to_string(),
            chain_fork_id: crate::constants::CHAIN_FORK_ID,
            chain_anchor: [0x42u8; 32],
            split_marker_active: true,
        }
    }

    /// Thin wrapper over the SDK's anchored-preimage entry point (renamed
    /// upstream to `sighash_preimage_chain_anchor` — DEV-462 coordination).
    fn anchored_preimage(
        tx: &mut bitcoinsuite_core::UnsignedTx,
        sig_hash_type: SigHashType,
        chain_anchor: [u8; 32],
    ) -> bitcoinsuite_core::SighashPreimage {
        tx.input_at(0)
            .sighash_preimage_chain_anchor(sig_hash_type, None, chain_anchor)
            .expect("anchored BIP143 preimage should build")
    }

    /// InternalSigner builds a signed transaction and broadcasts it via RPC.
    /// The mock RPC server captures the request so we can verify the tx hex.
    #[tokio::test]
    async fn test_internal_signer_signs_and_broadcasts() {
        let expected_txid = "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2";
        let (url, captured) = spawn_mock_rpc(json!({
            "result": expected_txid,
            "error": null,
            "id": 1
        }))
        .await;

        let rpc_client = Arc::new(JsonRpcClient::new(&url, "lotus", "lotus"));

        let signer = InternalSigner::new(
            "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
            rpc_client,
            1000,
        )
        .expect("InternalSigner construction should succeed");

        let data = test_signed_batch_data();
        let txid = signer
            .sign_and_submit(&data)
            .await
            .expect("sign_and_submit should succeed");

        assert_eq!(txid, expected_txid, "should return txid from RPC response");

        // Verify the mock RPC received a sendrawtransaction call with valid hex
        let captured_body = captured
            .lock()
            .unwrap()
            .take()
            .expect("mock RPC should have received a request");
        assert!(
            captured_body.contains("sendrawtransaction"),
            "RPC call should be sendrawtransaction"
        );
        assert!(captured_body.contains("params"), "should have params");

        // Verify the sent hex is a valid serialized transaction by checking
        // it starts with the version field (02000000 for version 2)
        let captured_json: serde_json::Value =
            serde_json::from_str(extract_json_body(&captured_body).unwrap_or("{}"))
                .unwrap_or_default();
        let params = captured_json["params"]
            .as_array()
            .expect("params should be an array");
        let tx_hex = params[0].as_str().expect("first param should be tx hex");
        assert!(!tx_hex.is_empty(), "tx hex should not be empty");
        // Version 2 serialized in little-endian = "02000000"
        assert!(
            tx_hex.starts_with("02000000"),
            "tx hex should start with version=2 (02000000), got: {}...",
            &tx_hex[..std::cmp::min(16, tx_hex.len())]
        );
        // The hex should be a reasonable length for a tx with 1 input + 3 outputs
        assert!(
            tx_hex.len() > 200,
            "tx hex should be substantial (got {} chars)",
            tx_hex.len()
        );
    }

    /// InternalSigner can be constructed with a WIF-format private key.
    /// The full sign_and_submit pipeline works identically to hex keys.
    #[tokio::test]
    async fn test_internal_signer_with_wif_key() {
        let expected_txid = "b1b2b3b4b5b6b7b8b9c0c1c2c3c4c5c6c7c8c9d0d1d2d3d4d5d6d7d8d9e0e1e2";
        let (url, captured) = spawn_mock_rpc(json!({
            "result": expected_txid,
            "error": null,
            "id": 1
        }))
        .await;

        let rpc_client = Arc::new(JsonRpcClient::new(&url, "lotus", "lotus"));

        // Testnet WIF private key (from bitcoinsuite-core test fixture)
        let wif_key = "cPymiBZp9Ak8aVAmrnh8TL8E4yoibD61KE7weuhXNbaMsJt2murF";
        let signer = InternalSigner::new(wif_key, rpc_client, 1000)
            .expect("InternalSigner construction should succeed with WIF key");

        let data = test_signed_batch_data();
        let txid = signer
            .sign_and_submit(&data)
            .await
            .expect("sign_and_submit should succeed with WIF-derived key");

        assert_eq!(txid, expected_txid, "should return txid from RPC response");

        // Verify the mock RPC received a sendrawtransaction call
        let captured_body = captured
            .lock()
            .unwrap()
            .take()
            .expect("mock RPC should have received a request");
        assert!(
            captured_body.contains("sendrawtransaction"),
            "RPC call should be sendrawtransaction"
        );
        assert!(captured_body.contains("params"), "should have params");

        // Verify the tx hex is valid
        let captured_json: serde_json::Value =
            serde_json::from_str(extract_json_body(&captured_body).unwrap_or("{}"))
                .unwrap_or_default();
        let params = captured_json["params"]
            .as_array()
            .expect("params should be an array");
        let tx_hex = params[0].as_str().expect("first param should be tx hex");
        assert!(
            tx_hex.starts_with("02000000"),
            "tx hex should start with version=2 (02000000), got: {}...",
            &tx_hex[..std::cmp::min(16, tx_hex.len())]
        );
        assert!(
            tx_hex.len() > 200,
            "tx hex should be substantial (got {} chars)",
            tx_hex.len()
        );
    }

    /// InternalSigner rejects a payout plan with zero miner outputs — prevents
    /// accidentally sending the entire block reward to the pool fee address.
    #[tokio::test]
    async fn test_internal_signer_rejects_empty_outputs() {
        let expected_txid = "deadbeef00000000000000000000000000000000000000000000000000000000";
        let (url, _captured) = spawn_mock_rpc(json!({
            "result": expected_txid,
            "error": null,
            "id": 1
        }))
        .await;

        let rpc_client = Arc::new(JsonRpcClient::new(&url, "lotus", "lotus"));
        let signer = InternalSigner::new(
            "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
            rpc_client,
            1000,
        )
        .expect("InternalSigner construction should succeed");

        let mut data = test_signed_batch_data();
        data.plan.outputs = vec![];
        let err = signer.sign_and_submit(&data).await.unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("zero miner outputs"),
            "error should mention 'zero miner outputs', got: {}",
            msg,
        );
    }

    /// InternalSigner rejects invalid private key material with a clear error.
    #[tokio::test]
    async fn test_internal_signer_rejects_invalid_key() {
        let (url, _captured) = spawn_mock_rpc(json!(null)).await;
        let rpc_client = Arc::new(JsonRpcClient::new(&url, "lotus", "lotus"));

        let result = InternalSigner::new("not-a-valid-key", rpc_client, 1000);
        match result {
            Ok(_) => panic!("InternalSigner should reject garbage input"),
            Err(err) => {
                let msg = err.to_string();
                assert!(
                    msg.contains("invalid private key"),
                    "error should mention 'invalid private key', got: {}",
                    msg
                );
            }
        }
    }

    /// Helper: extract JSON body from an HTTP request string.
    fn extract_json_body(http_request: &str) -> Option<&str> {
        let parts: Vec<&str> = http_request.split("\r\n\r\n").collect();
        parts.get(1).copied()
    }

    /// The emitted payout transaction must commit to the batch's chain fork
    /// id AND the batch's chain anchor (ADR 004 rules 2 and 3): parse the tx
    /// hex sent to the mock RPC, recompute the ADR 004 BIP143 sighash
    /// preimage with bitcoinsuite-core, and verify the schnorr signature
    /// over the fork-value + anchor sighash with the real secp256k1.
    /// Additionally asserts the sighash-type byte stays 0x41, the preimage
    /// ends with the little-endian (fork_value << 8 | 0x41) encoding followed
    /// by the 32-byte anchor in internal byte order.
    #[tokio::test]
    async fn test_internal_signer_commits_to_chain_fork_id() {
        use bitcoinsuite_core::{Sha256d, UnhashedTx, UnsignedTx};

        let expected_txid = "c1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2";
        let (url, captured) = spawn_mock_rpc(json!({
            "result": expected_txid,
            "error": null,
            "id": 1
        }))
        .await;

        let rpc_client = Arc::new(JsonRpcClient::new(&url, "lotus", "lotus"));
        let signer = InternalSigner::new(
            "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
            rpc_client,
            1000,
        )
        .expect("InternalSigner construction should succeed");

        let data = test_signed_batch_data();
        signer
            .sign_and_submit(&data)
            .await
            .expect("sign_and_submit should succeed");

        // Extract the raw tx hex the signer sent to sendrawtransaction
        let captured_body = captured
            .lock()
            .unwrap()
            .take()
            .expect("mock RPC should have received a request");
        let captured_json: serde_json::Value =
            serde_json::from_str(extract_json_body(&captured_body).unwrap_or("{}"))
                .unwrap_or_default();
        let tx_hex = captured_json["params"][0]
            .as_str()
            .expect("first param should be tx hex");

        // Parse the broadcast transaction back into an UnhashedTx
        let tx_bytes = hex::decode(tx_hex).expect("tx hex should decode");
        let mut raw = bitcoinsuite_core::Bytes::from(tx_bytes);
        let mut parsed_tx =
            UnhashedTx::deser(&mut raw).expect("broadcast hex should parse as a tx");

        // Reattach the ephemeral sign_data (not serialized in raw txs) the
        // signer used: coinbase value + coinbase output script.
        let coinbase_script = Script::from_slice(
            &hex::decode(&data.coinbase_script_pubkey_hex).expect("coinbase script hex"),
        );
        assert_eq!(
            parsed_tx.inputs.len(),
            1,
            "payout tx spends exactly one coinbase input"
        );
        parsed_tx.inputs[0].sign_data = Some(SignData::new(vec![
            SignField::Value(data.coinbase_amount),
            SignField::OutputScript(coinbase_script),
        ]));

        // Recompute the sighash the way an ADR 004 node would: BIP143
        // preimage at the batch's fork value with the chain anchor appended.
        let sig_hash_type = SigHashType::ALL_BIP143.with_fork_value(data.chain_fork_id);
        let mut verify_tx = UnsignedTx::new(parsed_tx.clone());
        let preimage = anchored_preimage(&mut verify_tx, sig_hash_type, data.chain_anchor);
        let sighash_fork_id = Sha256d::digest(preimage.bytes.clone());

        // Extract (pubkey, signature) from the broadcast scriptSig
        let (pubkey_bytes, sig) = parsed_tx.inputs[0]
            .script
            .parse_p2pkh_spend()
            .expect("input script should be a P2PKH spend");

        // Sighash type byte: low byte 0x41 (ALL | BIP143), fork value carried
        // in the upper 24 bits is NOT part of the appended byte.
        assert_eq!(sig.len(), 65, "signature should be 64 bytes + type byte");
        assert_eq!(
            sig[64], 0x41,
            "appended sighash byte must be 0x41 (lotusd applies CHAIN_FORK_ID internally)"
        );

        // Preimage tail: the 4-byte little-endian (fork_value << 8 | 0x41)
        // sighash type, followed by the 32-byte chain anchor (internal byte
        // order) — the ADR 004 rule 2 commitment.
        let expected_tail_bytes = sig_hash_type.to_u32(); // 0x414c4f54 for CHAIN_FORK_ID
        let mut tail = bitcoinsuite_core::BytesMut::new();
        expected_tail_bytes.ser_to(&mut tail);
        assert_eq!(
            &preimage.bytes[preimage.bytes.len() - 36..preimage.bytes.len() - 32],
            tail.as_slice(),
            "preimage tail must end ...LE sighash type incl. fork value, then anchor"
        );
        assert_eq!(
            expected_tail_bytes, 0x4c4f_5441,
            "sanity: (CHAIN_FORK_ID << 8) | 0x41"
        );
        assert_eq!(
            &preimage.bytes[preimage.bytes.len() - 32..],
            &data.chain_anchor[..],
            "preimage must end with the 32-byte chain anchor (rule 2)"
        );

        // The signature verifies over the fork-value + anchor sighash (real
        // secp256k1)
        let ecc = EccSecp256k1::default();
        let signer_seckey = ecc
            .seckey_from_array([
                0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d,
                0x0e, 0x0f, 0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b,
                0x1c, 0x1d, 0x1e, 0x1f,
            ])
            .expect("test seckey should be valid");
        let signer_pubkey = ecc.derive_pubkey(&signer_seckey);
        assert_eq!(
            pubkey_bytes.as_ref(),
            signer_pubkey.as_slice(),
            "scriptSig pubkey must be the signer's pubkey"
        );
        let sig_core: bitcoinsuite_core::Bytes = sig[..64].to_vec().into();
        ecc.schnorr_verify(
            &signer_pubkey,
            sighash_fork_id.byte_array().clone(),
            &sig_core,
        )
        .expect("signature must verify over the fork-value + anchor sighash");

        // Negative control 1: the same signature must NOT verify over the
        // ADR 003 sighash (no anchor) — proof the anchor is actually
        // committed.
        let mut verify_tx_no_anchor = UnsignedTx::new(parsed_tx.clone());
        let preimage_no_anchor = verify_tx_no_anchor
            .input_at(0)
            .sighash_preimage(sig_hash_type, None)
            .expect("ADR 003 preimage should build");
        let sighash_no_anchor = Sha256d::digest(preimage_no_anchor.bytes);
        match ecc.schnorr_verify(
            &signer_pubkey,
            sighash_no_anchor.byte_array().clone(),
            &sig_core,
        ) {
            Err(bitcoinsuite_core::ecc::VerifySignatureError::IncorrectSignature) => {}
            result => panic!("anchor-less sighash unexpectedly verified: {result:?}"),
        }

        // Negative control 2: the same signature must NOT verify over the
        // fork-0 sighash (still anchored) — proof the fork value is
        // actually committed.
        let mut verify_tx_fork0 = UnsignedTx::new(parsed_tx);
        let preimage_fork0 =
            anchored_preimage(&mut verify_tx_fork0, SigHashType::ALL_BIP143, data.chain_anchor);
        let sighash_fork0 = Sha256d::digest(preimage_fork0.bytes);
        match ecc.schnorr_verify(
            &signer_pubkey,
            sighash_fork0.byte_array().clone(),
            &sig_core,
        ) {
            Err(bitcoinsuite_core::ecc::VerifySignatureError::IncorrectSignature) => {}
            result => panic!("fork-0 sighash unexpectedly verified: {result:?}"),
        }
    }

    /// Pool fee REQUIRED (build-time guard, B7): a payout with a
    /// zero-fee configuration (pool_fee_amount == 0, no fee address) is
    /// refused with a clear error naming the requirement — the builder
    /// never emits a payout transaction without a pool-fee output.
    #[tokio::test]
    async fn test_internal_signer_refuses_zero_pool_fee() {
        let rpc_client = Arc::new(JsonRpcClient::new("http://127.0.0.1:1", "lotus", "lotus"));
        let signer = InternalSigner::new(
            "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
            rpc_client,
            1000,
        )
        .expect("InternalSigner construction should succeed");

        // Zero pool fee: nothing configured — no fee amount, no address.
        let mut data = test_signed_batch_data();
        data.plan.pool_fee_amount = 0;
        data.plan.pool_fee_address = None;

        let err = signer
            .build_signed_payout_tx(&data)
            .expect_err("zero-fee payout must be refused");
        let msg = err.to_string();
        assert!(
            msg.contains("refusing to build payout tx without a pool fee"),
            "error must name the pool-fee requirement, got: {msg}"
        );
        assert!(
            msg.contains("pool_fee_amount=0"),
            "error must carry the zero fee amount, got: {msg}"
        );
        assert!(
            msg.contains("fee_address") && msg.contains("[pool.fee]"),
            "error must point at the pool.fee configuration, got: {msg}"
        );
    }

    /// Pool fee REQUIRED (build-time guard, B7): a fee amount without a fee
    /// address is equally refused — without the address there is no
    /// Leftover output to collect the fee or absorb the transaction fee.
    #[tokio::test]
    async fn test_internal_signer_refuses_fee_amount_without_address() {
        let rpc_client = Arc::new(JsonRpcClient::new("http://127.0.0.1:1", "lotus", "lotus"));
        let signer = InternalSigner::new(
            "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
            rpc_client,
            1000,
        )
        .expect("InternalSigner construction should succeed");

        let mut data = test_signed_batch_data();
        data.plan.pool_fee_amount = 500;
        data.plan.pool_fee_address = None;

        let err = signer
            .build_signed_payout_tx(&data)
            .expect_err("fee-amount-but-no-address payout must be refused");
        let msg = err.to_string();
        assert!(
            msg.contains("refusing to build payout tx without a pool fee"),
            "error must name the pool-fee requirement, got: {msg}"
        );
        assert!(
            msg.contains("<unset>"),
            "error must show the missing address, got: {msg}"
        );
    }

    /// Pool fee REQUIRED (build-time guard, B7): a fee address configured
    /// but a zero fee amount (e.g. fee_bps so small the integer fee math
    /// rounds to 0 for this reward) is refused too — no collectable fee, no
    /// payout transaction.
    #[tokio::test]
    async fn test_internal_signer_refuses_zero_fee_amount_with_address() {
        let rpc_client = Arc::new(JsonRpcClient::new("http://127.0.0.1:1", "lotus", "lotus"));
        let signer = InternalSigner::new(
            "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
            rpc_client,
            1000,
        )
        .expect("InternalSigner construction should succeed");

        let mut data = test_signed_batch_data();
        data.plan.pool_fee_amount = 0;
        data.plan.pool_fee_address = Some(lotus_addr_from_hash(0xbb));

        let err = signer
            .build_signed_payout_tx(&data)
            .expect_err("zero fee amount payout must be refused");
        assert!(
            err.to_string()
                .contains("refusing to build payout tx without a pool fee"),
            "error must name the pool-fee requirement, got: {err}"
        );
    }

    /// Pre-gate payout shape (split-marker gate INACTIVE): the transaction
    /// is exactly `[payouts..., fee]` — NO split marker — and signatures are
    /// committed to the fork id WITHOUT the chain anchor (ADR 003
    /// semantics). Both are valid while the split-marker rules are inactive.
    #[tokio::test]
    async fn test_internal_signer_pre_gate_payout_shape_markerless_unanchored() {
        use bitcoinsuite_core::{is_split_marker_output, Sha256d, UnsignedTx};

        let rpc_client = Arc::new(JsonRpcClient::new("http://127.0.0.1:1", "lotus", "lotus"));
        let signer = InternalSigner::new(
            "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
            rpc_client,
            1000,
        )
        .expect("InternalSigner construction should succeed");

        // Fixture with fee headroom: 100000 input = 60000 + 38000 miners +
        // 2000 pool fee.
        let mut data = test_signed_batch_data();
        data.split_marker_active = false;
        data.coinbase_amount = 100_000;
        data.plan.gross_reward = 100_000;
        data.plan.pool_fee_amount = 2_000;
        data.plan.outputs[0].amount = 60_000;
        data.plan.outputs[1].amount = 38_000;

        let tx = signer
            .build_signed_payout_tx(&data)
            .expect("pre-gate payout tx should build and sign");

        // Shape: 2 miner outputs + fee output, NO split marker anywhere.
        assert_eq!(
            tx.outputs.len(),
            3,
            "pre-gate tx must be exactly [payout, payout, fee] with no marker"
        );
        assert!(
            !tx.outputs.iter().any(is_split_marker_output),
            "pre-gate tx must not carry a split marker output"
        );

        // Exact arithmetic: outputs sum to the coinbase input minus the tx
        // fee the Leftover absorbs; miner outputs keep their plan amounts.
        assert_eq!(tx.outputs[0].value, 60_000);
        assert_eq!(tx.outputs[1].value, 38_000);

        // The signature commits to the fork id WITHOUT the chain anchor:
        // recompute both preimages over the signed tx and verify the
        // signature only against the anchor-less (pre-gate) one.
        let mut parsed_tx = tx;
        parsed_tx.inputs[0].sign_data = Some(SignData::new(vec![
            SignField::Value(data.coinbase_amount),
            SignField::OutputScript(Script::from_slice(
                &hex::decode(&data.coinbase_script_pubkey_hex).unwrap(),
            )),
        ]));
        let (pubkey_bytes, sig) = parsed_tx.inputs[0]
            .script
            .parse_p2pkh_spend()
            .expect("input script should be a P2PKH spend");
        let sig_hash_type = SigHashType::ALL_BIP143.with_fork_value(data.chain_fork_id);
        let ecc = EccSecp256k1::default();
        let signer_pubkey = ecc.derive_pubkey(&signer.seckey);
        assert_eq!(pubkey_bytes.as_ref(), signer_pubkey.as_slice());

        let sig_core: bitcoinsuite_core::Bytes = sig[..64].to_vec().into();

        // Pre-gate sighash: ADR 003 preimage (fork value, NO anchor).
        let mut verify_pre_gate = UnsignedTx::new(parsed_tx.clone());
        let preimage_pre_gate = verify_pre_gate
            .input_at(0)
            .sighash_preimage(sig_hash_type, None)
            .expect("pre-gate BIP143 preimage should build");
        assert_ne!(
            &preimage_pre_gate.bytes[preimage_pre_gate.bytes.len() - 32..],
            &data.chain_anchor[..],
            "pre-gate preimage must NOT end with the chain anchor"
        );
        let sighash_pre_gate = Sha256d::digest(preimage_pre_gate.bytes);
        ecc.schnorr_verify(
            &signer_pubkey,
            sighash_pre_gate.byte_array().clone(),
            &sig_core,
        )
        .expect("pre-gate signature must verify over the anchor-less sighash");

        // Negative control: the same signature must NOT verify over the
        // anchored (post-gate) preimage — proof no anchor is committed.
        let mut verify_anchored = UnsignedTx::new(parsed_tx);
        let preimage_anchored =
            anchored_preimage(&mut verify_anchored, sig_hash_type, data.chain_anchor);
        let sighash_anchored = Sha256d::digest(preimage_anchored.bytes);
        match ecc.schnorr_verify(
            &signer_pubkey,
            sighash_anchored.byte_array().clone(),
            &sig_core,
        ) {
            Err(bitcoinsuite_core::ecc::VerifySignatureError::IncorrectSignature) => {}
            result => panic!("anchored sighash unexpectedly verified pre-gate: {result:?}"),
        }
    }

    /// The payout transaction must END with the split marker (ADR 004,
    /// rule 1), and the marker must cost the payouts nothing: miner outputs
    /// carry exactly their plan amounts, the pool fee output absorbs the
    /// transaction fee, and the marker's -2 satoshis are excluded from the
    /// value sums by the builder.
    #[tokio::test]
    async fn test_internal_signer_appends_split_marker_last() {
        use bitcoinsuite_core::{is_split_marker_output, SPLIT_MARKER_VALUE};

        let expected_txid = "d1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2";
        let (url, captured) = spawn_mock_rpc(json!({
            "result": expected_txid,
            "error": null,
            "id": 1
        }))
        .await;

        let rpc_client = Arc::new(JsonRpcClient::new(&url, "lotus", "lotus"));
        let signer = InternalSigner::new(
            "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
            rpc_client,
            1000,
        )
        .expect("InternalSigner construction should succeed");

        // Fixture with enough headroom above the dust limit that the pool
        // fee output (Leftover) survives the builder's fee math:
        // 100000 input = 60000 + 38000 miner payouts + 2000 pool fee.
        let mut data = test_signed_batch_data();
        data.coinbase_amount = 100_000;
        data.plan.gross_reward = 100_000;
        data.plan.pool_fee_amount = 2_000;
        data.plan.outputs[0].amount = 60_000;
        data.plan.outputs[1].amount = 38_000;
        signer
            .sign_and_submit(&data)
            .await
            .expect("sign_and_submit should succeed");

        let captured_body = captured
            .lock()
            .unwrap()
            .take()
            .expect("mock RPC should have received a request");
        let captured_json: serde_json::Value =
            serde_json::from_str(extract_json_body(&captured_body).unwrap_or("{}"))
                .unwrap_or_default();
        let tx_hex = captured_json["params"][0]
            .as_str()
            .expect("first param should be tx hex");

        let tx_bytes = hex::decode(tx_hex).expect("tx hex should decode");
        let tx_size_bytes = tx_bytes.len();
        let mut raw = bitcoinsuite_core::Bytes::from(tx_bytes);
        let tx = UnhashedTx::deser(&mut raw).expect("broadcast hex should parse as a tx");

        // Shape: 2 miner outputs + pool fee output (Leftover) + marker.
        assert_eq!(
            tx.outputs.len(),
            4,
            "tx must have exactly 2 miner outputs + fee output + marker"
        );

        // Miner outputs first, in plan order, at exactly their plan amounts —
        // the marker never eats into the payouts.
        assert_eq!(tx.outputs[0].value, data.plan.outputs[0].amount);
        assert_eq!(tx.outputs[1].value, data.plan.outputs[1].amount);

        // The split marker is the LAST output: fixed -2 satoshis, marker
        // script, and nowhere else in the tx.
        let last = tx.outputs.last().expect("tx has outputs");
        assert!(is_split_marker_output(last), "last output must be the split marker");
        assert_eq!(last.value, SPLIT_MARKER_VALUE, "marker carries -2 satoshis");
        assert!(
            !tx.outputs[..tx.outputs.len() - 1]
                .iter()
                .any(is_split_marker_output),
            "marker must appear only as the last output"
        );

        // The marker costs the payouts nothing: the non-marker outputs sum
        // to the coinbase input minus exactly the transaction fee the pool
        // absorbs (fee output is Leftover at index 2). At 1000 sat/kB the
        // builder's fee equals the serialized size in bytes, so the fee
        // output carries plan_fee - tx_fee.
        let non_marker_sum: i64 = tx.outputs[..tx.outputs.len() - 1]
            .iter()
            .map(|o| o.value)
            .sum();
        let fee = data.coinbase_amount - non_marker_sum;
        assert!(
            fee > 0 && fee < data.plan.pool_fee_amount,
            "pool fee output must absorb the transaction fee, got fee {fee}"
        );
        assert_eq!(
            fee as usize,
            tx_size_bytes,
            "fee must equal tx size in bytes at 1000 sat/kB (marker excluded from sums)"
        );
        assert_eq!(
            tx.outputs[2].value,
            data.plan.pool_fee_amount - fee,
            "fee (leftover) output carries the pool fee after the tx fee"
        );
    }
}

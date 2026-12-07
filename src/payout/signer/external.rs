use super::{SignedBatchData, Signer};
use anyhow::Result;
use async_trait::async_trait;
use bitcoinsuite_core::{Hashed, Sha256d};

/// Signer that delegates payout transaction signing to an external webhook.
///
/// Posts the payout plan as JSON to a configured URL and returns the txid
/// from the response. The external service is responsible for building,
/// signing, and broadcasting the transaction. The payload carries everything
/// needed to produce a transaction the activated network accepts:
///
/// ## Webhook request contract
///
/// ```json
/// {
///   "retry_key": "…",                 // batch idempotency key
///   "block_hash": "…", "block_height": 123,
///   "gross_reward": 50000,
///   "pool_fee_amount": 500, "pool_fee_address": "lotus_…" | null,
///   "coinbase_txid": "…", "coinbase_vout": 1, "coinbase_amount": 50000,
///   "coinbase_script_pubkey_hex": "76a9…88ac",
///   "chain_fork_id": 5001044,         // 0 before replay-protection activation,
///                                     // 0x4c4f54 at/after
///   "chain_anchor_hex": "000000…27c", // ADR 004 rule 2: anchor block hash,
///                                     // RPC display hex — append its internal
///                                     // byte order to EVERY sighash preimage
///                                     // while chain_anchor_required is true
///   "chain_anchor_required": true,    // false pre-gate: sign WITHOUT the anchor
///   "outputs": [ { "payout_address": "lotus_…", "worker_id": 1,
///                  "amount": 30000, "dust_carried_forward": 0 }, … ],
///   "split_marker": {                 // ADR 004 rule 1
///     "required": true,               // false pre-gate: NO marker output
///     "position": "last",             // the marker is the LAST output,
///                                     // after every payout and fee output
///     "value_sat": -2,                // fixed; excluded from all value and
///                                     // fee sums (never a coin)
///     "script_hex": "76a9143cef0aa1e78a891f8aa34e08831605e085fbc67488ac",
///     "payload_hex": "3cef0aa1e78a891f8aa34e08831605e085fbc674"
///   }
/// }
/// ```
///
/// The payout gates are resolved per batch by the pool and carried in the
/// payload: `split_marker.required` / `chain_anchor_required` are true only
/// once the batch's node MTP has reached the split-marker activation time
/// (`pool.signing.split_marker_activation_time`). Pre-gate the produced
/// transaction must be marker-less and unanchored (both valid while the
/// rules are inactive); post-gate it must end with the marker and commit
/// every preimage to the anchor. The two signals always match — both flip
/// at the same gate.
///
/// ## What the external signer must produce
///
/// A transaction that spends `coinbase_txid:coinbase_vout` paying each
/// `outputs` entry its exact `amount` (in the given order; the pool fee, if
/// configured, absorbs the transaction fee), ending with the split marker as
/// described by `split_marker`. Signatures must use `SIGHASH_ALL | BIP143`
/// with the fork value from `chain_fork_id` (`SigHashType::with_fork_value`)
/// and — while `chain_anchor_required` is true — commit to the chain anchor
/// from `chain_anchor_hex` (ADR 004 rule 2: the anchor's 32 internal-order
/// bytes are appended to every sighash preimage; `NONE`/`SIGHASH_SINGLE` are
/// refused, rule 3). A post-gate transaction missing the marker is rejected
/// by the network with `bad-txns-split-marker-missing`; a signature
/// committing to the wrong fork value or anchor fails script validation.
///
/// The response must be JSON `{"txid": "…"}`.
///
/// This is a scaffold — full retry/poll logic will be added later.
pub struct ExternalSigner {
    /// Webhook URL to POST payout plans to.
    webhook_url: String,
    /// Shared HTTP client.
    client: reqwest::Client,
}

/// The `split_marker` contract object sent in every webhook payload (ADR 004,
/// rule 1). `required` mirrors the batch's split-marker gate state: true
/// post-gate (the produced transaction MUST end with the marker), false
/// pre-gate (the transaction must NOT carry one). Field names are part of
/// the public contract — do not rename.
fn split_marker_contract(required: bool) -> serde_json::Value {
    use bitcoinsuite_core::{SPLIT_MARKER_PAYLOAD_HEX, SPLIT_MARKER_SCRIPT_HEX, SPLIT_MARKER_VALUE};
    serde_json::json!({
        "required": required,
        "position": "last",
        "value_sat": SPLIT_MARKER_VALUE,
        "script_hex": SPLIT_MARKER_SCRIPT_HEX,
        "payload_hex": SPLIT_MARKER_PAYLOAD_HEX,
    })
}

impl ExternalSigner {
    /// Create a new external signer pointing at the given webhook URL.
    pub fn new(webhook_url: String) -> Self {
        Self {
            webhook_url,
            client: reqwest::Client::new(),
        }
    }
}

#[async_trait]
impl Signer for ExternalSigner {
    async fn sign_and_submit(&self, data: &SignedBatchData) -> Result<String> {
        // Build the JSON payload — everything the external service needs
        // to construct, sign, and broadcast the payout transaction.
        let outputs: Vec<serde_json::Value> = data
            .plan
            .outputs
            .iter()
            .map(|o| {
                serde_json::json!({
                    "payout_address": o.payout_address,
                    "worker_id": o.worker_id,
                    "amount": o.amount,
                    "dust_carried_forward": o.dust_carried_forward,
                })
            })
            .collect();

        // The chain anchor in RPC display hex (internal byte order is what
        // the preimage appends; display hex is what the operator's signer
        // stores and parses alongside its network constants).
        let chain_anchor_hex = Sha256d::from_slice(&data.chain_anchor)
            .map_err(|e| anyhow::anyhow!("invalid chain anchor bytes: {}", e))?
            .to_hex_be();

        let payload = serde_json::json!({
            "retry_key": data.plan.retry_key,
            "block_hash": data.plan.block_hash,
            "block_height": data.plan.block_height,
            "gross_reward": data.plan.gross_reward,
            "pool_fee_amount": data.plan.pool_fee_amount,
            "pool_fee_address": data.plan.pool_fee_address,
            "coinbase_txid": data.coinbase_txid,
            "coinbase_vout": data.coinbase_vout,
            "coinbase_amount": data.coinbase_amount,
            "coinbase_script_pubkey_hex": data.coinbase_script_pubkey_hex,
            "chain_fork_id": data.chain_fork_id,
            "chain_anchor_hex": chain_anchor_hex,
            "chain_anchor_required": data.split_marker_active,
            "split_marker": split_marker_contract(data.split_marker_active),
            "outputs": outputs,
        });

        let response = self
            .client
            .post(&self.webhook_url)
            .json(&payload)
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("external signer HTTP request failed: {}", e))?;

        let status = response.status();
        if !status.is_success() {
            anyhow::bail!("external signer returned HTTP {}", status.as_u16());
        }

        let body: serde_json::Value = response
            .json()
            .await
            .map_err(|e| anyhow::anyhow!("external signer returned invalid JSON: {}", e))?;

        let txid = body
            .get("txid")
            .and_then(|v| v.as_str())
            .ok_or_else(|| anyhow::anyhow!("external signer response missing 'txid' field"))?;

        Ok(txid.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::payout::plan::{PayoutOutput, PayoutPlan};
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    /// Helper: spawn a mock webhook server that returns a canned response.
    /// Returns the URL and a shared buffer capturing the POST body.
    async fn spawn_mock_webhook(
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

    /// Helper: generate a valid Lotus address from a dummy pubkey hash.
    fn lotus_addr_from_hash(index: u8) -> String {
        use bitcoinsuite_core::{LotusAddress, Net, Script, ShaRmd160};
        let hash = ShaRmd160::new([index; 20]);
        let script = Script::p2pkh(&hash);
        let addr = LotusAddress::from_script("lotus", Net::Mainnet, &script)
            .expect("valid P2PKH test address");
        addr.as_str().to_string()
    }

    /// Helper: extract JSON body from an HTTP request string.
    fn extract_json_body(http_request: &str) -> Option<&str> {
        let parts: Vec<&str> = http_request.split("\r\n\r\n").collect();
        parts.get(1).copied()
    }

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
                    PayoutOutput {
                        payout_address: miner1,
                        worker_id: 1,
                        amount: 30000,
                        dust_carried_forward: 0,
                    },
                    PayoutOutput {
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
            chain_anchor: [0x77u8; 32],
            split_marker_active: true,
        }
    }

    /// ExternalSigner POSTs payout plan to webhook and returns txid from response.
    #[tokio::test]
    async fn test_external_signer_posts_to_webhook() {
        let expected_txid = "ext-txid-12345";
        let (url, captured) = spawn_mock_webhook(serde_json::json!({
            "txid": expected_txid,
        }))
        .await;

        let signer = ExternalSigner::new(url);
        let data = test_signed_batch_data();
        let txid = signer
            .sign_and_submit(&data)
            .await
            .expect("external sign_and_submit should succeed");

        assert_eq!(txid, expected_txid);

        // Verify the POST body contains the payout plan data
        let body = captured
            .lock()
            .unwrap()
            .take()
            .expect("mock webhook should have received a request");
        assert!(body.contains("POST"), "should be a POST request");
        assert!(body.contains("retry_key"), "body should contain retry_key");
        assert!(
            body.contains("\"test:2\""),
            "body should contain the batch's retry_key value"
        );
        assert!(
            body.contains("coinbase_txid"),
            "body should contain coinbase_txid"
        );
        assert!(
            body.contains("\"chain_fork_id\":5001044"),
            "body should carry the resolved chain fork id (0x4c4f54 = 5001044), got: {}",
            body
        );

        // The contract must tell the operator's signer exactly what the
        // activated network requires: the chain anchor and the split marker.
        let body_json: serde_json::Value =
            serde_json::from_str(extract_json_body(&body).expect("POST body has JSON")).unwrap();

        let anchor_hex = body_json["chain_anchor_hex"]
            .as_str()
            .expect("chain_anchor_hex must be a string");
        assert_eq!(
            anchor_hex,
            bitcoinsuite_core::Sha256d::from_slice(&[0x77u8; 32])
                .unwrap()
                .to_hex_be(),
            "chain_anchor_hex must be the batch's anchor in RPC display hex"
        );

        let marker = &body_json["split_marker"];
        assert_eq!(
            marker["required"].as_bool(),
            Some(true),
            "post-gate batch must require the marker"
        );
        assert_eq!(
            body_json["chain_anchor_required"].as_bool(),
            Some(true),
            "post-gate batch must require the chain anchor commitment"
        );
        assert_eq!(
            marker["position"].as_str(),
            Some("last"),
            "contract must state the marker is the LAST output"
        );
        assert_eq!(
            marker["value_sat"].as_i64(),
            Some(-2),
            "contract must state the marker value (-2 satoshis)"
        );
        assert_eq!(
            marker["script_hex"].as_str(),
            Some(bitcoinsuite_core::SPLIT_MARKER_SCRIPT_HEX),
            "contract must carry the marker script hex"
        );
        assert_eq!(
            marker["payload_hex"].as_str(),
            Some(bitcoinsuite_core::SPLIT_MARKER_PAYLOAD_HEX),
            "contract must carry the marker payload hex"
        );

        assert!(
            body.contains("outputs"),
            "body should contain outputs array"
        );
        assert!(
            body.contains("30000"),
            "body should contain miner payout amounts"
        );
    }

    /// Pre-gate batch (split-marker gate INACTIVE): the contract must tell
    /// the operator's signer this batch needs NO marker and NO anchor
    /// commitment — required flags flip together at the gate.
    #[tokio::test]
    async fn test_external_signer_pre_gate_contract_flags_false() {
        let (url, captured) = spawn_mock_webhook(serde_json::json!({
            "txid": "pre-gate-txid",
        }))
        .await;

        let signer = ExternalSigner::new(url);
        let mut data = test_signed_batch_data();
        data.split_marker_active = false;
        signer
            .sign_and_submit(&data)
            .await
            .expect("external sign_and_submit should succeed");

        let body = captured
            .lock()
            .unwrap()
            .take()
            .expect("mock webhook should have received a request");
        let body_json: serde_json::Value =
            serde_json::from_str(extract_json_body(&body).expect("POST body has JSON")).unwrap();

        assert_eq!(
            body_json["split_marker"]["required"].as_bool(),
            Some(false),
            "pre-gate batch must NOT require the split marker"
        );
        assert_eq!(
            body_json["chain_anchor_required"].as_bool(),
            Some(false),
            "pre-gate batch must NOT require the chain anchor commitment"
        );
    }

    /// ExternalSigner returns an error when the webhook returns non-200.
    #[tokio::test]
    async fn test_external_signer_handles_http_error() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let url = format!("http://{}", addr);

        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            stream.read(&mut buf).await.unwrap();
            let http_response = "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\n\r\n";
            stream.write_all(http_response.as_bytes()).await.unwrap();
            stream.flush().await.unwrap();
        });

        let signer = ExternalSigner::new(url);
        let data = test_signed_batch_data();
        let err = signer.sign_and_submit(&data).await.unwrap_err();
        assert!(
            err.to_string().contains("500"),
            "error should mention HTTP 500, got: {}",
            err
        );
    }

    /// ExternalSigner returns an error when the response is missing 'txid'.
    #[tokio::test]
    async fn test_external_signer_handles_missing_txid() {
        let (url, _captured) = spawn_mock_webhook(serde_json::json!({
            "status": "accepted",
        }))
        .await;

        let signer = ExternalSigner::new(url);
        let data = test_signed_batch_data();
        let err = signer.sign_and_submit(&data).await.unwrap_err();
        assert!(
            err.to_string().contains("txid"),
            "error should mention missing txid, got: {}",
            err
        );
    }
}

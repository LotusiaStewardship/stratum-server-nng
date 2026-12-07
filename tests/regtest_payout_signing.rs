//! DEV-343 + DEV-462 regtest acceptance: the pool's `InternalSigner` must
//! sign payout transactions that a node with the ADR 004 rules active
//! accepts, and must refuse to emit transactions those rules reject.
//!
//! Drives the production `InternalSigner` + `JsonRpcClient` against a real
//! regtest lotusd run with `-replayprotectionactivationtime=0` (replay
//! protection active from genesis) and `-splitmarkeractivationtime=0` (split
//! marker + chain anchor rules active from genesis):
//!
//! 1. Mine 101 blocks to a P2PKH address derived from a known secret key.
//! 2. Resolve `chain_fork_id` through the pool's
//!    `JsonRpcClient::get_chain_fork_id` (must return `CHAIN_FORK_ID`) and
//!    the chain anchor (ADR 004 rule 2): the node's `getblockhash 0` must
//!    equal the pool's regtest network default (`default_chain_anchor_hex`).
//! 3. A payout WITHOUT the split marker (still fork-id + anchor signed) must
//!    be rejected `bad-txns-split-marker-missing`.
//! 4. Build a `SignedBatchData` spending block 1's mature coinbase and sign
//!    it via `InternalSigner::sign_and_submit`: the tx must be accepted into
//!    the mempool, its LAST output must be the split marker, its payout
//!    output must carry exactly the plan amount, and its signature must
//!    verify over the ADR 004 preimage (fork value + chain anchor).
//! 5. Mine the payout tx into a block — accepted on-chain.
//! 6. Repeat with block 2's coinbase at fork value 0 (marker present,
//!    anchor correct) — `sendrawtransaction` must reject it with a
//!    signature error.
//!
//! A second test (`regtest_split_marker_gate_both_sides`) runs the pool
//! across the split-marker GATE itself, mining across the activation the way
//! lotusd's `abc-mempool-coherence-on-activations` does: the node starts
//! with `-splitmarkeractivationtime` in the (mock-time) future, the pool
//! signs a marker-less + unanchored payout pre-gate (accepted), then the
//! mocktime is advanced past the instant and more blocks are mined until the
//! node's MTP crosses the gate, and the pool signs a marker + anchor payout
//! post-gate (accepted, mined on-chain).
//!
//! Every payout carries a pool-fee output (B7): the pool refuses to build a
//! payout without one, so the acceptance fixtures must too — the payout
//! output carries `coinbase - FEE_SATS` and a Leftover fee output collects
//! `FEE_SATS` minus the transaction fee.
//!
//! This test is `#[ignore]`d so the default `cargo test` never needs a node.
//! The crate builds against the pre-release bitcoinsuite-core 0.3.0 (see
//! the `[patch.crates-io]` override in Cargo.toml), which needs Rust >= 1.87
//! (`u64::is_multiple_of`) — run with the 1.99.0 toolchain:
//!
//! ```sh
//! RUSTUP_TOOLCHAIN=1.99.0 cargo test -j 1 \
//!     --test regtest_payout_signing -- --ignored --nocapture
//! ```
//!
//! Env overrides:
//! - `LOTUSD_BIN`: lotusd binary (default: the DEV-456 ADR 004 build
//!   `/home/matthew/Documents/Code/lotusia/lotusd-dev-456/build-gcc14/src/lotusd`)
//! - `DEV343_RPC_PORT`: RPC port base (default: 38400 + pid % 2000)

use bitcoinsuite_core::{
    ecc::{Ecc, PubKey, SecKey},
    is_split_marker_output, BitcoinCode, BytesMut, Hashed, Script, Sha256d, ShaRmd160, SigHashType,
    SignData, SignField, SPLIT_MARKER_VALUE, UnhashedTx, UnsignedTx,
};
use bitcoinsuite_ecc_secp256k1::EccSecp256k1;
use serde_json::{json, Value};
use std::{
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
use stratum_server_nng::constants::{default_chain_anchor_hex, CHAIN_FORK_ID as POOL_CHAIN_FORK_ID};
use stratum_server_nng::node_integration::JsonRpcClient;
use stratum_server_nng::payout::plan::{PayoutOutput, PayoutPlan};
use stratum_server_nng::payout::signer::internal::InternalSigner;
use stratum_server_nng::payout::signer::{
    parse_chain_anchor_hex, resolve_chain_anchor, SignedBatchData, Signer,
};

const RPC_USER: &str = "dev343";
const RPC_PASSWORD: &str = "dev343-regtest-password";
/// Known secret key the pool signer uses: scalar 1.
const SECKEY_HEX: &str = "0101010101010101010101010101010101010101010101010101010101010101";
/// Pool fee collected on every acceptance payout (B7: payouts REQUIRE a
/// pool-fee output). Large enough that the Leftover fee output survives the
/// builder's fee math (tx fee at 1000 sat/kB is the tx size in bytes, well
/// under this amount).
const FEE_SATS: i64 = 2_000;
/// The ADR 004 lotusd build (split marker + chain anchor rules).
const DEFAULT_LOTUSD_BIN: &str =
    "/home/matthew/Documents/Code/lotusia/lotusd-dev-456/build-gcc14/src/lotusd";

/// Thin wrapper over the bitcoinsuite-core anchored signing entry point
/// (renamed upstream to `sign_with_chain_anchor` — DEV-462 coordination).
fn sign_anchored(
    builder: bitcoinsuite_core::TxBuilder,
    ecc: &dyn bitcoinsuite_core::ecc::Ecc,
    fee_per_kb: i64,
    dust_limit: i64,
    chain_anchor: [u8; 32],
) -> bitcoinsuite_core::UnhashedTx {
    builder
        .sign_with_chain_anchor(ecc, fee_per_kb, dust_limit, chain_anchor)
        .expect("anchored tx should sign")
}

/// Thin wrapper over the bitcoinsuite-core anchored-preimage entry point
/// (renamed upstream to `sighash_preimage_chain_anchor` — DEV-462
/// coordination).
fn anchored_preimage(
    tx: &mut bitcoinsuite_core::UnsignedTx,
    sig_hash_type: SigHashType,
    chain_anchor: [u8; 32],
) -> bitcoinsuite_core::SighashPreimage {
    tx.input_at(0)
        .sighash_preimage_chain_anchor(sig_hash_type, None, chain_anchor)
        .expect("anchored BIP143 preimage should build")
}

/// Locate the lotusd binary: `LOTUSD_BIN`, then the DEV-456 ADR 004 build,
/// then the sibling checkout (tests run with cwd = crate root).
fn lotusd_bin() -> String {
    if let Ok(path) = std::env::var("LOTUSD_BIN") {
        return path;
    }
    for candidate in [
        DEFAULT_LOTUSD_BIN,
        "../lotusd/build-gcc14/src/lotusd",
        "../lotusd/build-clang/src/lotusd",
        "../../lotusd/build-clang/src/lotusd",
    ] {
        if std::path::Path::new(candidate).exists() {
            return candidate.to_string();
        }
    }
    panic!("lotusd not found; set LOTUSD_BIN or build the sibling ../lotusd checkout");
}

/// Kills the node and removes the temp datadir even when assertions fail.
struct NodeGuard {
    child: Child,
    datadir: PathBuf,
}

impl Drop for NodeGuard {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.datadir);
    }
}

/// Encode an XAddress in lotusd v12's native format: base58 over
/// `[type byte 0] ++ payload ++ checksum`, payload = full scriptPubKey,
/// checksum = SHA256("lotus" ++ net_char ++ type ++ payload)[..4].
///
/// This exists ONLY to fund the regtest node: lotusd v12.0.2's
/// `XAddress::Parse` expects the full scriptPubKey as the P2PKH payload.
/// The pool-side `LotusAddress` helper encodes the bare 20-byte hash160
/// (the library's legacy format; lotusd and xpi-ts use the full script) and
/// is used for the payout plan output below, where only the library parses
/// the string and the node sees just the output script.
/// The encoding gap is tracked separately (DEV-355) and NOT fixed here.
fn lotusd_native_p2pkh_address(script: &Script) -> String {
    use bitcoinsuite_core::Sha256;
    let payload = script.bytecode();
    let mut checksum_preimage = Vec::new();
    checksum_preimage.extend_from_slice(b"lotus");
    checksum_preimage.push(b'R');
    checksum_preimage.push(0); // AddressType SCRIPT_PUB_KEY
    checksum_preimage.extend_from_slice(payload.as_ref());
    let check = Sha256::digest(checksum_preimage.into());

    let mut data = Vec::new();
    data.push(0); // AddressType SCRIPT_PUB_KEY
    data.extend_from_slice(payload.as_ref());
    data.extend_from_slice(&check.as_slice()[..4]);
    format!("lotusR{}", base58_encode(&data))
}

fn base58_encode(input: &[u8]) -> String {
    const ALPHABET: &[u8; 58] = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
    let zeros = input.iter().take_while(|&&byte| byte == 0).count();
    let mut digits: Vec<u8> = Vec::with_capacity(input.len() * 138 / 100 + 1);
    for &byte in &input[zeros..] {
        let mut carry = byte as u32;
        for digit in digits.iter_mut() {
            let value = (*digit as u32) * 256 + carry;
            *digit = (value % 58) as u8;
            carry = value / 58;
        }
        while carry > 0 {
            digits.push((carry % 58) as u8);
            carry /= 58;
        }
    }
    let mut out = String::with_capacity(zeros + digits.len());
    for _ in 0..zeros {
        out.push('1');
    }
    for digit in digits.iter().rev() {
        out.push(ALPHABET[*digit as usize] as char);
    }
    out
}

/// One-off JSON-RPC call via reqwest (for methods the pool's
/// `JsonRpcClient` does not expose, e.g. `generatetoaddress`).
async fn raw_rpc(
    client: &reqwest::Client,
    url: &str,
    method: &str,
    params: Value,
) -> Result<Value, String> {
    let body = json!({
        "jsonrpc": "2.0",
        "id": "dev343",
        "method": method,
        "params": params,
    });
    let response = client
        .post(url)
        .basic_auth(RPC_USER, Some(RPC_PASSWORD))
        .json(&body)
        .send()
        .await
        .map_err(|e| format!("RPC {method}: HTTP failed: {e}"))?;
    let value: Value = response
        .json()
        .await
        .map_err(|e| format!("RPC {method}: bad json: {e}"))?;
    if let Some(error) = value.get("error") {
        if !error.is_null() {
            return Err(format!("RPC {method} error: {error}"));
        }
    }
    value
        .get("result")
        .cloned()
        .ok_or_else(|| format!("RPC {method}: missing result"))
}

/// Extract the first spendable (non-OP_RETURN, value > 0) coinbase output:
/// the same shape `accounting::process_pending_payouts` consumes.
fn spendable_coinbase_vout(raw_tx: &Value) -> (u32, i64, String) {
    let vouts = raw_tx["vout"]
        .as_array()
        .expect("coinbase has a vout array");
    vouts
        .iter()
        .enumerate()
        .find(|(_idx, vout)| {
            vout["scriptPubKey"]["type"].as_str() != Some("nulldata")
                && vout["value"].as_f64().unwrap_or(0.0) > 0.0
        })
        .map(|(idx, vout)| {
            (
                idx as u32,
                // lotusd RPC `value` is in LOTUS units (6 decimals):
                // sats = value * 1_000_000.
                (vout["value"].as_f64().unwrap() * 1e6).round() as i64,
                vout["scriptPubKey"]["hex"].as_str().unwrap().to_string(),
            )
        })
        .expect("coinbase has a spendable vout")
}

/// Build a `SignedBatchData` spending `coinbase` back to the pool address
/// (`coinbase_amount - FEE_SATS` sats) with the given chain fork id, chain
/// anchor, and split-marker gate state. Carries a pool-fee output (B7):
/// `pool_fee_amount = FEE_SATS` to the pool address — the payout output
/// keeps exactly its plan amount and the fee (Leftover) output absorbs the
/// transaction fee.
fn batch_data(
    coinbase_txid: String,
    coinbase_vout: u32,
    coinbase_amount: i64,
    coinbase_script_pubkey_hex: String,
    payout_address: String,
    chain_fork_id: u32,
    chain_anchor: [u8; 32],
    split_marker_active: bool,
) -> SignedBatchData {
    SignedBatchData {
        plan: PayoutPlan {
            round_id: 1,
            block_height: 100,
            block_hash: "regtest-acceptance".to_string(),
            network_difficulty: 1.0,
            total_work_units: 0.0,
            gross_reward: coinbase_amount,
            pool_fee_amount: FEE_SATS,
            pool_fee_address: Some(payout_address.clone()),
            outputs: vec![PayoutOutput {
                payout_address,
                worker_id: 1,
                amount: coinbase_amount - FEE_SATS,
                dust_carried_forward: 0,
            }],
            dust_carried_forward_total: 0,
            retry_key: format!("regtest-acceptance:{chain_fork_id}"),
        },
        coinbase_txid,
        coinbase_vout,
        coinbase_amount,
        coinbase_script_pubkey_hex,
        chain_fork_id,
        chain_anchor,
        split_marker_active,
    }
}

/// Build and sign a spend of one P2PKH coinbase output with the SAME
/// fork-id + anchor commitments the production signer uses, but WITHOUT the
/// split marker: the negative control proving the node's
/// `bad-txns-split-marker-missing` rejection is about the missing marker
/// (the signature itself is valid).
fn build_unmarked_spend(
    coinbase_txid: String,
    coinbase_vout: u32,
    coinbase_amount: i64,
    coinbase_script: &Script,
    seckey: &SecKey,
    pubkey: &PubKey,
    chain_fork_id: u32,
    chain_anchor: [u8; 32],
    payout_script: &Script,
) -> UnhashedTx {
    use bitcoinsuite_core::{OutPoint, P2PKHSignatory, SequenceNo, TxBuilder, TxBuilderInput, TxBuilderOutput, TxInput, TxOutput};

    let ecc = EccSecp256k1::default();
    let sig_hash_type = SigHashType::ALL_BIP143.with_fork_value(chain_fork_id);
    let tx_builder = TxBuilder {
        version: 2,
        inputs: vec![TxBuilderInput::new(
            TxInput {
                prev_out: OutPoint {
                    txid: Sha256d::from_hex_be(&coinbase_txid).expect("valid coinbase txid"),
                    out_idx: coinbase_vout,
                },
                script: Script::default(),
                sequence: SequenceNo::finalized(),
                sign_data: Some(SignData::new(vec![
                    SignField::Value(coinbase_amount),
                    SignField::OutputScript(coinbase_script.clone()),
                ])),
            },
            Box::new(P2PKHSignatory {
                seckey: seckey.clone(),
                pubkey: pubkey.clone(),
                sig_hash_type,
            }),
        )],
        outputs: vec![TxBuilderOutput::Fixed(TxOutput {
            value: coinbase_amount - FEE_SATS,
            script: payout_script.clone(),
        })],
        lock_time: 0,
    };
    sign_anchored(tx_builder, &ecc, FEE_SATS, 546, chain_anchor)
}

#[tokio::test]
#[ignore]
async fn regtest_payout_signing_acceptance() -> Result<(), Box<dyn std::error::Error>> {
    let lotusd_bin = lotusd_bin();
    let mut rpc_port: u16 = std::env::var("DEV343_RPC_PORT")
        .ok()
        .and_then(|port| port.parse().ok())
        .unwrap_or(38400 + (std::process::id() % 2000) as u16);
    // Skip ports already taken by unrelated local services: if something
    // answers on the candidate port, walk upward until it is free.
    while std::net::TcpStream::connect_timeout(
        &std::net::SocketAddr::from(([127, 0, 0, 1], rpc_port)),
        Duration::from_millis(250),
    )
    .is_ok()
    {
        rpc_port = rpc_port.wrapping_add(1);
    }
    let p2p_port = rpc_port + 1;
    let rpc_url = format!("http://127.0.0.1:{rpc_port}");
    let datadir = std::env::temp_dir().join(format!("dev343-regtest-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&datadir);
    std::fs::create_dir_all(&datadir)?;

    let child = Command::new(&lotusd_bin)
        .args([
            "-regtest",
            &format!("-datadir={}", datadir.display()),
            // Replay protection active from genesis: every sighash must
            // commit to CHAIN_FORK_ID.
            "-replayprotectionactivationtime=0",
            // Split marker + chain anchor rules active from genesis: every
            // non-coinbase tx must END with the marker and every signature
            // preimage must end with the chain anchor.
            "-splitmarkeractivationtime=0",
            "-server",
            &format!("-rpcuser={RPC_USER}"),
            &format!("-rpcpassword={RPC_PASSWORD}"),
            &format!("-rpcport={rpc_port}"),
            &format!("-port={p2p_port}"),
            "-nolisten",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    let _node = NodeGuard {
        child,
        datadir: datadir.clone(),
    };

    // Production RPC client — the same one process_pending_payouts uses.
    let rpc = JsonRpcClient::new(&rpc_url, RPC_USER, RPC_PASSWORD);
    let http = reqwest::Client::new();

    // Wait for the RPC interface
    let start = Instant::now();
    loop {
        match rpc.getblockcount().await {
            Ok(height) => {
                println!(
                    "node up ({}s): blockcount {}",
                    start.elapsed().as_secs(),
                    height
                );
                break;
            }
            Err(_) if start.elapsed() < Duration::from_secs(120) => {
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Err(err) => panic!("node RPC did not come up within 120s: {err}"),
        }
    }

    // P2PKH identity from a known secret key: the pool signer signs with it,
    // and the node mines coinbases to its script.
    let ecc = EccSecp256k1::default();
    let seckey: SecKey = ecc
        .seckey_from_array([1u8; 32])
        .map_err(|e| format!("seckey: {e}"))?;
    let pubkey = ecc.derive_pubkey(&seckey);
    let pubkey_hash = ShaRmd160::digest(pubkey.array().into());
    let p2pkh_script = Script::p2pkh(&pubkey_hash);

    // Funding address (lotusd-native XAddress encoding — see doc above)
    let funding_address = lotusd_native_p2pkh_address(&p2pkh_script);
    let validated = raw_rpc(&http, &rpc_url, "validateaddress", json!([funding_address])).await?;
    assert_eq!(
        validated["isvalid"].as_bool(),
        Some(true),
        "node rejected funding address: {validated}"
    );

    // The pool helper must derive the SAME output script for its own
    // encoding of the address (the node only ever sees the script).
    let pool_address = bitcoinsuite_core::LotusAddress::from_hash(
        "lotus",
        bitcoinsuite_core::Net::Regtest,
        pubkey_hash,
    );
    assert_eq!(
        pool_address.script().bytecode().hex(),
        p2pkh_script.bytecode().hex(),
        "pool LotusAddress helper must derive the funded P2PKH script"
    );
    println!("funded address (lotusd-native): {funding_address}");
    println!("payout address (pool helper)   : {}", pool_address.as_str());

    // Mine 101 blocks: block 1's coinbase reaches maturity (100 confs);
    // block 2's coinbase is also exactly spendable at 100 confs.
    let generated = raw_rpc(
        &http,
        &rpc_url,
        "generatetoaddress",
        json!([101, funding_address]),
    )
    .await?;
    assert_eq!(generated.as_array().map(Vec::len), Some(101));

    // Resolve the chain fork id through the production resolver: the node
    // runs with activation=0, so mediantime >= 0 must yield CHAIN_FORK_ID.
    let resolved = rpc.get_chain_fork_id(0).await?;
    assert_eq!(
        resolved, POOL_CHAIN_FORK_ID,
        "get_chain_fork_id must resolve CHAIN_FORK_ID against the active node"
    );

    // Resolve the chain anchor (ADR 004, rule 2) through the production
    // resolver: the pool's regtest network default must equal the node's
    // `getblockhash 0` (regtest anchors at its genesis block).
    let genesis_hash = rpc
        .getblockhash(0)
        .await?
        .expect("genesis block exists");
    assert_eq!(
        default_chain_anchor_hex("regtest"),
        genesis_hash,
        "pool regtest chain-anchor default must equal the node's getblockhash 0"
    );
    let chain_anchor = resolve_chain_anchor("regtest", None)?;
    let chain_anchor_from_node = parse_chain_anchor_hex(&genesis_hash)?;
    assert_eq!(
        chain_anchor, chain_anchor_from_node,
        "resolve_chain_anchor(regtest) must match the node's anchor block hash"
    );
    println!(
        "chain anchor (regtest genesis, internal byte order): {}",
        hex::encode(chain_anchor)
    );

    // Fetch both coinbases: block 1 for the marker cases, block 2 for the
    // fork-0 rejection — separate outpoints so the fork-0 rejection is a
    // genuine signature failure, not a conflict.
    // Coinbases are read from `getblock <hash> 2` (verbosity 2 embeds full
    // tx JSON): this node build has no -txindex, so `getrawtransaction`
    // by txid only resolves mempool transactions.
    let mut coinbases = Vec::new();
    for height in [1, 2] {
        let block_hash = rpc
            .getblockhash(height)
            .await?
            .expect("block exists after mining");
        let block = rpc.get_block(&block_hash).await?;
        let coinbase = &block["tx"][0];
        let coinbase_txid = coinbase["txid"]
            .as_str()
            .expect("coinbase txid")
            .to_string();
        let (vout, amount_sat, script_hex) = spendable_coinbase_vout(coinbase);
        assert_eq!(
            script_hex,
            p2pkh_script.bytecode().hex(),
            "coinbase vout must pay to our P2PKH script"
        );
        println!("block {height} coinbase outpoint: {coinbase_txid}:{vout} ({amount_sat} sats)");
        coinbases.push((coinbase_txid, vout, amount_sat, script_hex));
    }

    // Build the production signer over the known key
    let signer = InternalSigner::new(SECKEY_HEX, std::sync::Arc::new(rpc), FEE_SATS)?;

    // 1) A payout WITHOUT the split marker (fork id + anchor signed) must be
    //    rejected `bad-txns-split-marker-missing`. Submitted first, while the
    //    outpoint is still unspent, so the rejection is about the marker.
    let (txid1, vout1, amount1, script1) = coinbases.remove(0);
    let coinbase_script1 = Script::from_slice(&hex::decode(&script1)?);
    let unmarked = build_unmarked_spend(
        txid1.clone(),
        vout1,
        amount1,
        &coinbase_script1,
        &seckey,
        &pubkey,
        POOL_CHAIN_FORK_ID,
        chain_anchor,
        &pool_address.script(),
    );
    let mut unmarked_hex_buf = BytesMut::new();
    unmarked.ser_to(&mut unmarked_hex_buf);
    let missing_marker_error = match raw_rpc(
        &http,
        &rpc_url,
        "sendrawtransaction",
        json!([hex::encode(unmarked_hex_buf.freeze())]),
    )
    .await
    {
        Ok(txid) => panic!("unmarked payout unexpectedly accepted: {txid}"),
        Err(err) => err,
    };
    println!("missing-marker rejection: {missing_marker_error}");
    assert!(
        missing_marker_error.contains("bad-txns-split-marker-missing"),
        "unmarked payout must be rejected bad-txns-split-marker-missing, got: {missing_marker_error}"
    );

    // 2) The production InternalSigner payout (marker last, fork id + anchor
    //    signed) must be accepted into the mempool.
    let data_fork_id = batch_data(
        txid1.clone(),
        vout1,
        amount1,
        script1.clone(),
        pool_address.as_str().to_string(),
        POOL_CHAIN_FORK_ID,
        chain_anchor,
        true,
    );
    let accepted_txid = signer
        .sign_and_submit(&data_fork_id)
        .await
        .expect("marked + anchored payout must be accepted");
    println!("accepted txid (marker + CHAIN_FORK_ID + anchor): {accepted_txid}");

    let mempool = raw_rpc(&http, &rpc_url, "getrawmempool", json!([])).await?;
    assert!(
        mempool
            .as_array()
            .expect("mempool array")
            .iter()
            .any(|entry| entry.as_str() == Some(accepted_txid.as_str())),
        "accepted txid not in mempool: {mempool}"
    );

    // 3) Inspect the accepted transaction: the LAST output is the split
    //    marker, the payout output carries exactly the plan amount, and the
    //    signature verifies over the ADR 004 preimage (fork value + chain
    //    anchor). Fetch the raw hex now, while the tx is in the mempool
    //    (this node has no -txindex).
    let payout_tx_hex = raw_rpc(
        &http,
        &rpc_url,
        "getrawtransaction",
        json!([accepted_txid]),
    )
    .await?
    .as_str()
    .expect("raw tx hex")
    .to_string();
    let tx_bytes = hex::decode(&payout_tx_hex)?;
    let mut raw_tx = bitcoinsuite_core::Bytes::from(tx_bytes);
    let mut parsed_tx = UnhashedTx::deser(&mut raw_tx).expect("payout hex should parse as a tx");

    assert_eq!(
        parsed_tx.outputs.len(),
        3,
        "payout tx must have exactly [payout, pool fee, marker] (B7: pool fee output required)"
    );
    let last_output = parsed_tx.outputs.last().expect("tx has outputs");
    assert!(
        is_split_marker_output(last_output),
        "payout tx's LAST output must be the split marker"
    );
    assert_eq!(
        last_output.value, SPLIT_MARKER_VALUE,
        "split marker must carry exactly -2 satoshis"
    );
    let payout_amount = amount1 - FEE_SATS;
    assert_eq!(
        parsed_tx.outputs[0].value, payout_amount,
        "payout output must carry exactly the plan amount (marker excluded from accounting)"
    );
    assert_eq!(
        parsed_tx.outputs[0].script.bytecode().hex(),
        p2pkh_script.bytecode().hex(),
        "payout output must pay the plan address"
    );
    assert_eq!(
        parsed_tx.outputs[1].script.bytecode().hex(),
        p2pkh_script.bytecode().hex(),
        "pool fee output must pay the fee address"
    );
    assert!(
        parsed_tx.outputs[1].value > 0,
        "pool fee (Leftover) output must survive the builder's fee math with FEE_SATS headroom"
    );

    // Signature verification: reattach the ephemeral sign_data (not
    // serialized in raw txs), recompute the ADR 004 preimage the way an
    // activated node does, and verify the schnorr signature with the real
    // secp256k1.
    parsed_tx.inputs[0].sign_data = Some(SignData::new(vec![
        SignField::Value(amount1),
        SignField::OutputScript(coinbase_script1.clone()),
    ]));
    let sig_hash_type = SigHashType::ALL_BIP143.with_fork_value(POOL_CHAIN_FORK_ID);
    let mut verify_tx = UnsignedTx::new(parsed_tx.clone());
    let preimage = anchored_preimage(&mut verify_tx, sig_hash_type, chain_anchor);
    assert_eq!(
        &preimage.bytes[preimage.bytes.len() - 32..],
        &chain_anchor[..],
        "preimage must end with the chain anchor (rule 2)"
    );
    let sighash = bitcoinsuite_core::Sha256d::digest(preimage.bytes);

    let (pubkey_bytes, sig) = parsed_tx.inputs[0]
        .script
        .parse_p2pkh_spend()
        .expect("input script should be a P2PKH spend");
    assert_eq!(
        pubkey_bytes.as_ref(),
        pubkey.as_slice(),
        "scriptSig pubkey must be the pool signer's pubkey"
    );
    assert_eq!(sig.len(), 65, "signature should be 64 bytes + type byte");
    assert_eq!(sig[64], 0x41, "appended sighash byte must be 0x41 (ALL|BIP143; fork id applied by lotusd)");
    let sig_core: bitcoinsuite_core::Bytes = sig[..64].to_vec().into();
    ecc.schnorr_verify(&pubkey, sighash.byte_array().clone(), &sig_core)
        .expect("payout signature must verify over the fork-value + anchor sighash");

    // Negative control: the same signature must NOT verify over a preimage
    // committed to a DIFFERENT chain anchor — proof the anchor is bound in.
    let mut verify_tx_wrong_anchor = UnsignedTx::new(parsed_tx.clone());
    let preimage_wrong_anchor =
        anchored_preimage(&mut verify_tx_wrong_anchor, sig_hash_type, [0xAA; 32]);
    let sighash_wrong_anchor = bitcoinsuite_core::Sha256d::digest(preimage_wrong_anchor.bytes);
    match ecc.schnorr_verify(&pubkey, sighash_wrong_anchor.byte_array().clone(), &sig_core) {
        Err(bitcoinsuite_core::ecc::VerifySignatureError::IncorrectSignature) => {}
        result => panic!("wrong-anchor sighash unexpectedly verified: {result:?}"),
    }

    // Fee sanity: the marker is excluded from the value sums. The payout +
    // pool-fee outputs sum to input minus the transaction fee, and the fee
    // (Leftover) output absorbs exactly that fee: at 1000 sat/kB the tx fee
    // equals the serialized size in bytes, so the fee output carries
    // FEE_SATS - tx_fee.
    let non_marker_sum: i64 = parsed_tx.outputs[..parsed_tx.outputs.len() - 1]
        .iter()
        .map(|o| o.value)
        .sum();
    let tx_fee = amount1 - non_marker_sum;
    assert_eq!(
        non_marker_sum,
        payout_amount + parsed_tx.outputs[1].value,
        "non-marker outputs are exactly the payout + pool fee outputs"
    );
    assert!(
        tx_fee > 0 && tx_fee < FEE_SATS,
        "transaction fee must be positive and absorbed by the pool fee output, got {tx_fee}"
    );
    assert_eq!(
        parsed_tx.outputs[1].value,
        FEE_SATS - tx_fee,
        "pool fee output carries FEE_SATS minus the transaction fee"
    );

    // 4) Mine the payout tx into a block — accepted on-chain.
    let tip_before = raw_rpc(&http, &rpc_url, "getblockcount", json!([]))
        .await?
        .as_i64()
        .unwrap();
    raw_rpc(
        &http,
        &rpc_url,
        "generatetoaddress",
        json!([1, funding_address]),
    )
    .await?;
    let tip_after = raw_rpc(&http, &rpc_url, "getblockcount", json!([]))
        .await?
        .as_i64()
        .unwrap();
    assert_eq!(tip_after, tip_before + 1);
    let mined_block_hash = raw_rpc(&http, &rpc_url, "getblockhash", json!([tip_after]))
        .await?
        .as_str()
        .expect("mined block hash")
        .to_string();
    let mined_block = raw_rpc(&http, &rpc_url, "getblock", json!([mined_block_hash, 2])).await?;
    assert!(
        mined_block["tx"]
            .as_array()
            .expect("mined block tx array")
            .iter()
            .any(|tx| tx["txid"].as_str() == Some(accepted_txid.as_str())),
        "payout tx not in mined block: {mined_block}"
    );
    let mined_tx = raw_rpc(
        &http,
        &rpc_url,
        "getrawtransaction",
        json!([accepted_txid, true, mined_block_hash]),
    )
    .await?;
    let confirmations = mined_tx["confirmations"].as_i64().unwrap_or(0);
    assert!(
        confirmations >= 1,
        "marked payout not confirmed: {mined_tx}"
    );
    println!(
        "marked payout confirmed in block {mined_block_hash} at height {tip_after} \
         ({} confirmation(s))",
        confirmations
    );

    // 5) Fork-0 spend of the second coinbase (marker + anchor present, fork
    //    value 0) must be rejected — the marker rules pass, the signature
    //    check fails.
    let (txid2, vout2, amount2, script2) = coinbases.remove(0);
    let data_fork_0 = batch_data(
        txid2,
        vout2,
        amount2,
        script2,
        pool_address.as_str().to_string(),
        0,
        chain_anchor,
        true,
    );
    let fork_0_error = match signer.sign_and_submit(&data_fork_0).await {
        Ok(txid) => panic!("fork-0 spend unexpectedly accepted: {txid}"),
        Err(err) => err.to_string(),
    };
    println!("fork-0 rejection: {fork_0_error}");
    assert!(
        fork_0_error.contains("JSON-RPC error"),
        "fork-0 spend must be rejected by sendrawtransaction, got: {fork_0_error}"
    );
    assert!(
        !fork_0_error.contains("bad-txns-split-marker-missing"),
        "fork-0 rejection must be a signature failure, not a missing marker, got: {fork_0_error}"
    );

    // The mempool must now be empty: the marked payout was mined and both
    // rejects never entered it.
    let mempool_after = raw_rpc(&http, &rpc_url, "getrawmempool", json!([])).await?;
    assert!(
        mempool_after.as_array().map(Vec::is_empty).unwrap_or(false),
        "mempool must be empty after the payout was mined: {mempool_after}"
    );

    Ok(())
}

/// The split-marker gate instant for the both-sides test: far enough in the
/// future that freshly mined blocks (real clock) are pre-gate, then the node
/// mocktime is advanced past it (the `abc-mempool-coherence-on-activations`
/// pattern) and more blocks are mined until MTP crosses it.
const GATE_INSTANT: i64 = 2_000_000_000;

/// Blocks mined at mocktime ≥ GATE_INSTANT so the 11-block MTP median
/// crosses the gate (6 new blocks suffice; margin included).
const GATE_CROSSING_BLOCKS: usize = 8;

/// DEV-462 A5 acceptance: the pool operates on BOTH sides of the
/// split-marker gate, mining across the activation like lotusd's
/// `abc-mempool-coherence-on-activations` test.
///
/// The node runs with `-splitmarkeractivationtime=GATE_INSTANT` (in the
/// mock-time future) and `-replayprotectionactivationtime=0` (fork-id gate
/// always active), proving the two gates resolve INDEPENDENTLY:
///
/// 1. PRE-GATE: the pool's `JsonRpcClient::is_split_marker_active` reports
///    false; the pool signs a payout marker-less + unanchored (fork id
///    committed) — accepted into the mempool and mined on-chain.
/// 2. `setmocktime(GATE_INSTANT)` + more mined blocks: the node's MTP
///    crosses the gate; `is_split_marker_active` now reports true.
/// 3. POST-GATE: the pool signs a payout with the split marker as the last
///    output and the chain anchor committed — accepted into the mempool and
///    mined on-chain.
///
/// Every payout carries a pool-fee output (B7). Run with the other ignored
/// tests (see the module docs).
#[tokio::test]
#[ignore]
async fn regtest_split_marker_gate_both_sides() -> Result<(), Box<dyn std::error::Error>> {
    let lotusd_bin = lotusd_bin();
    let mut rpc_port: u16 = std::env::var("DEV343_RPC_PORT")
        .ok()
        .and_then(|port| port.parse().ok())
        .unwrap_or(38400 + (std::process::id() % 2000) as u16);
    while std::net::TcpStream::connect_timeout(
        &std::net::SocketAddr::from(([127, 0, 0, 1], rpc_port)),
        Duration::from_millis(250),
    )
    .is_ok()
    {
        rpc_port = rpc_port.wrapping_add(1);
    }
    let p2p_port = rpc_port + 1;
    let rpc_url = format!("http://127.0.0.1:{rpc_port}");
    let datadir = std::env::temp_dir().join(format!(
        "dev462-split-gate-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&datadir);
    std::fs::create_dir_all(&datadir)?;

    let child = Command::new(&lotusd_bin)
        .args([
            "-regtest",
            &format!("-datadir={}", datadir.display()),
            // Fork-id gate active from genesis: signatures always commit to
            // CHAIN_FORK_ID, on both sides of the split-marker gate.
            "-replayprotectionactivationtime=0",
            // Split-marker gate in the (mock-time) future: the rules start
            // INACTIVE and activate when MTP crosses GATE_INSTANT.
            &format!("-splitmarkeractivationtime={GATE_INSTANT}"),
            "-server",
            &format!("-rpcuser={RPC_USER}"),
            &format!("-rpcpassword={RPC_PASSWORD}"),
            &format!("-rpcport={rpc_port}"),
            &format!("-port={p2p_port}"),
            "-nolisten",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    let _node = NodeGuard {
        child,
        datadir: datadir.clone(),
    };

    let rpc = JsonRpcClient::new(&rpc_url, RPC_USER, RPC_PASSWORD);
    let http = reqwest::Client::new();

    let start = Instant::now();
    loop {
        match rpc.getblockcount().await {
            Ok(height) => {
                println!(
                    "node up ({}s): blockcount {}",
                    start.elapsed().as_secs(),
                    height
                );
                break;
            }
            Err(_) if start.elapsed() < Duration::from_secs(120) => {
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Err(err) => panic!("node RPC did not come up within 120s: {err}"),
        }
    }

    // P2PKH identity from the known secret key (shared with the pool signer).
    let ecc = EccSecp256k1::default();
    let seckey: SecKey = ecc
        .seckey_from_array([1u8; 32])
        .map_err(|e| format!("seckey: {e}"))?;
    let pubkey = ecc.derive_pubkey(&seckey);
    let pubkey_hash = ShaRmd160::digest(pubkey.array().into());
    let p2pkh_script = Script::p2pkh(&pubkey_hash);
    let funding_address = lotusd_native_p2pkh_address(&p2pkh_script);
    let pool_address = bitcoinsuite_core::LotusAddress::from_hash(
        "lotus",
        bitcoinsuite_core::Net::Regtest,
        pubkey_hash,
    );

    // Mine 101 blocks on the real clock — all PRE-GATE (wall clock is
    // decades before GATE_INSTANT).
    let generated = raw_rpc(
        &http,
        &rpc_url,
        "generatetoaddress",
        json!([101, funding_address]),
    )
    .await?;
    assert_eq!(generated.as_array().map(Vec::len), Some(101));

    // The chain anchor default must match the node (same invariant as the
    // always-gated acceptance test): regtest anchors at genesis.
    let genesis_hash = rpc
        .getblockhash(0)
        .await?
        .expect("genesis block exists");
    assert_eq!(default_chain_anchor_hex("regtest"), genesis_hash);
    let chain_anchor = resolve_chain_anchor("regtest", None)?;

    // PRE-GATE: the production resolver reports the rules INACTIVE.
    let split_marker_active = rpc.is_split_marker_active(GATE_INSTANT).await?;
    assert!(
        !split_marker_active,
        "freshly mined chain must be PRE-gate (MTP below the split-marker instant)"
    );

    // Fetch both coinbases: block 1 for the pre-gate payout, block 2 for the
    // post-gate payout (separate outpoints).
    let mut coinbases = Vec::new();
    for height in [1, 2] {
        let block_hash = rpc
            .getblockhash(height)
            .await?
            .expect("block exists after mining");
        let block = rpc.get_block(&block_hash).await?;
        let coinbase = &block["tx"][0];
        let coinbase_txid = coinbase["txid"]
            .as_str()
            .expect("coinbase txid")
            .to_string();
        let (vout, amount_sat, script_hex) = spendable_coinbase_vout(coinbase);
        assert_eq!(
            script_hex,
            p2pkh_script.bytecode().hex(),
            "coinbase vout must pay to our P2PKH script"
        );
        coinbases.push((coinbase_txid, vout, amount_sat, script_hex));
    }

    let signer = InternalSigner::new(
        SECKEY_HEX,
        std::sync::Arc::new(JsonRpcClient::new(&rpc_url, RPC_USER, RPC_PASSWORD)),
        FEE_SATS,
    )?;

    // ---- PRE-GATE PAYOUT: marker-less + unanchored (fork id committed) ----
    let (txid1, vout1, amount1, script1) = coinbases.remove(0);
    // The gate state is resolved exactly the way process_pending_payouts
    // resolves it: from the node's MTP against the split-marker instant.
    let data_pre_gate = batch_data(
        txid1,
        vout1,
        amount1,
        script1,
        pool_address.as_str().to_string(),
        POOL_CHAIN_FORK_ID,
        chain_anchor,
        split_marker_active,
    );
    let pre_gate_txid = signer
        .sign_and_submit(&data_pre_gate)
        .await
        .expect("pre-gate payout (marker-less + unanchored) must be accepted");
    println!("pre-gate payout accepted: {pre_gate_txid}");

    let mempool = raw_rpc(&http, &rpc_url, "getrawmempool", json!([])).await?;
    assert!(
        mempool
            .as_array()
            .expect("mempool array")
            .iter()
            .any(|entry| entry.as_str() == Some(pre_gate_txid.as_str())),
        "pre-gate payout txid not in mempool: {mempool}"
    );

    // Inspect the pre-gate tx while it is in the mempool: NO marker output,
    // exactly [payout, fee], and the signature commits to the fork id
    // WITHOUT the chain anchor.
    let pre_gate_hex = raw_rpc(
        &http,
        &rpc_url,
        "getrawtransaction",
        json!([pre_gate_txid]),
    )
    .await?
    .as_str()
    .expect("raw tx hex")
    .to_string();
    let tx_bytes = hex::decode(&pre_gate_hex)?;
    let mut raw_tx = bitcoinsuite_core::Bytes::from(tx_bytes);
    let mut parsed_pre_gate =
        UnhashedTx::deser(&mut raw_tx).expect("pre-gate payout hex should parse");
    assert_eq!(
        parsed_pre_gate.outputs.len(),
        2,
        "pre-gate payout tx must be exactly [payout, pool fee] with NO marker"
    );
    assert!(
        !parsed_pre_gate
            .outputs
            .iter()
            .any(is_split_marker_output),
        "pre-gate payout must not carry a split marker output"
    );
    assert_eq!(
        parsed_pre_gate.outputs[0].value,
        amount1 - FEE_SATS,
        "pre-gate payout output carries exactly the plan amount"
    );
    parsed_pre_gate.inputs[0].sign_data = Some(SignData::new(vec![
        SignField::Value(amount1),
        SignField::OutputScript(p2pkh_script.clone()),
    ]));
    let (pk_pre, sig_pre) = parsed_pre_gate.inputs[0]
        .script
        .parse_p2pkh_spend()
        .expect("input script should be a P2PKH spend");
    assert_eq!(pk_pre.as_ref(), pubkey.as_slice());
    let sig_hash_type = SigHashType::ALL_BIP143.with_fork_value(POOL_CHAIN_FORK_ID);
    let sig_pre_core: bitcoinsuite_core::Bytes = sig_pre[..64].to_vec().into();

    // Pre-gate sighash: fork-id preimage WITHOUT the anchor verifies.
    let mut verify_pre_gate = UnsignedTx::new(parsed_pre_gate.clone());
    let preimage_pre_gate = verify_pre_gate
        .input_at(0)
        .sighash_preimage(sig_hash_type, None)
        .expect("pre-gate BIP143 preimage should build");
    assert_ne!(
        &preimage_pre_gate.bytes[preimage_pre_gate.bytes.len() - 32..],
        &chain_anchor[..],
        "pre-gate preimage must NOT end with the chain anchor"
    );
    let sighash_pre_gate = bitcoinsuite_core::Sha256d::digest(preimage_pre_gate.bytes);
    ecc.schnorr_verify(
        &pubkey,
        sighash_pre_gate.byte_array().clone(),
        &sig_pre_core,
    )
    .expect("pre-gate signature must verify over the anchor-less fork-id sighash");

    // Negative control: the same signature does NOT verify over the
    // anchored (post-gate) preimage — no anchor was committed.
    let mut verify_pre_anchored = UnsignedTx::new(parsed_pre_gate);
    let preimage_pre_anchored =
        anchored_preimage(&mut verify_pre_anchored, sig_hash_type, chain_anchor);
    let sighash_pre_anchored = bitcoinsuite_core::Sha256d::digest(preimage_pre_anchored.bytes);
    match ecc.schnorr_verify(&pubkey, sighash_pre_anchored.byte_array().clone(), &sig_pre_core) {
        Err(bitcoinsuite_core::ecc::VerifySignatureError::IncorrectSignature) => {}
        result => panic!("anchored sighash unexpectedly verified pre-gate: {result:?}"),
    }

    // Mine the pre-gate payout into a block — accepted on-chain.
    let tip_before = raw_rpc(&http, &rpc_url, "getblockcount", json!([]))
        .await?
        .as_i64()
        .unwrap();
    raw_rpc(
        &http,
        &rpc_url,
        "generatetoaddress",
        json!([1, funding_address]),
    )
    .await?;
    let tip_now = raw_rpc(&http, &rpc_url, "getblockcount", json!([]))
        .await?
        .as_i64()
        .unwrap();
    assert_eq!(tip_now, tip_before + 1);
    let mined_hash = raw_rpc(&http, &rpc_url, "getblockhash", json!([tip_now]))
        .await?
        .as_str()
        .expect("mined block hash")
        .to_string();
    let mined_block = raw_rpc(&http, &rpc_url, "getblock", json!([mined_hash, 2])).await?;
    assert!(
        mined_block["tx"]
            .as_array()
            .expect("mined block tx array")
            .iter()
            .any(|tx| tx["txid"].as_str() == Some(pre_gate_txid.as_str())),
        "pre-gate payout tx not in mined block: {mined_block}"
    );
    println!("pre-gate payout confirmed in block {mined_hash} at height {tip_now}");

    // ---- MINE ACROSS THE GATE (abc-mempool-coherence pattern) ----
    // Advance the node clock past the split-marker instant and mine blocks
    // until the 11-block MTP median crosses it.
    raw_rpc(
        &http,
        &rpc_url,
        "setmocktime",
        json!([GATE_INSTANT + 600]),
    )
    .await?;
    raw_rpc(
        &http,
        &rpc_url,
        "generatetoaddress",
        json!([GATE_CROSSING_BLOCKS, funding_address]),
    )
    .await?;

    // POST-GATE: the production resolver now reports the rules ACTIVE while
    // the fork-id gate is unchanged.
    let split_marker_active = rpc.is_split_marker_active(GATE_INSTANT).await?;
    assert!(
        split_marker_active,
        "after mining past the instant the node must be POST-gate"
    );
    let fork_id = rpc.get_chain_fork_id(0).await?;
    assert_eq!(
        fork_id, POOL_CHAIN_FORK_ID,
        "fork-id gate must stay active across the split-marker gate"
    );

    // ---- POST-GATE PAYOUT: marker + anchor ----
    let (txid2, vout2, amount2, script2) = coinbases.remove(0);
    let data_post_gate = batch_data(
        txid2,
        vout2,
        amount2,
        script2,
        pool_address.as_str().to_string(),
        POOL_CHAIN_FORK_ID,
        chain_anchor,
        split_marker_active,
    );
    let post_gate_txid = signer
        .sign_and_submit(&data_post_gate)
        .await
        .expect("post-gate payout (marker + anchor) must be accepted");
    println!("post-gate payout accepted: {post_gate_txid}");

    let mempool = raw_rpc(&http, &rpc_url, "getrawmempool", json!([])).await?;
    assert!(
        mempool
            .as_array()
            .expect("mempool array")
            .iter()
            .any(|entry| entry.as_str() == Some(post_gate_txid.as_str())),
        "post-gate payout txid not in mempool: {mempool}"
    );

    // Inspect the post-gate tx: exactly [payout, fee, marker], marker last
    // with -2 satoshis, and the signature commits to fork id + anchor.
    let post_gate_hex = raw_rpc(
        &http,
        &rpc_url,
        "getrawtransaction",
        json!([post_gate_txid]),
    )
    .await?
    .as_str()
    .expect("raw tx hex")
    .to_string();
    let tx_bytes = hex::decode(&post_gate_hex)?;
    let mut raw_tx = bitcoinsuite_core::Bytes::from(tx_bytes);
    let mut parsed_post_gate =
        UnhashedTx::deser(&mut raw_tx).expect("post-gate payout hex should parse");
    assert_eq!(
        parsed_post_gate.outputs.len(),
        3,
        "post-gate payout tx must be exactly [payout, pool fee, marker]"
    );
    let last_output = parsed_post_gate.outputs.last().expect("tx has outputs");
    assert!(
        is_split_marker_output(last_output),
        "post-gate payout's LAST output must be the split marker"
    );
    assert_eq!(
        last_output.value, SPLIT_MARKER_VALUE,
        "split marker must carry exactly -2 satoshis"
    );
    assert_eq!(
        parsed_post_gate.outputs[0].value,
        amount2 - FEE_SATS,
        "post-gate payout output carries exactly the plan amount"
    );
    parsed_post_gate.inputs[0].sign_data = Some(SignData::new(vec![
        SignField::Value(amount2),
        SignField::OutputScript(p2pkh_script.clone()),
    ]));
    let (pk_post, sig_post) = parsed_post_gate.inputs[0]
        .script
        .parse_p2pkh_spend()
        .expect("input script should be a P2PKH spend");
    assert_eq!(pk_post.as_ref(), pubkey.as_slice());
    assert_eq!(sig_post[64], 0x41, "appended sighash byte must be 0x41");
    let sig_post_core: bitcoinsuite_core::Bytes = sig_post[..64].to_vec().into();

    let mut verify_post_gate = UnsignedTx::new(parsed_post_gate.clone());
    let preimage_post_gate =
        anchored_preimage(&mut verify_post_gate, sig_hash_type, chain_anchor);
    assert_eq!(
        &preimage_post_gate.bytes[preimage_post_gate.bytes.len() - 32..],
        &chain_anchor[..],
        "post-gate preimage must end with the chain anchor"
    );
    let sighash_post_gate = bitcoinsuite_core::Sha256d::digest(preimage_post_gate.bytes);
    ecc.schnorr_verify(
        &pubkey,
        sighash_post_gate.byte_array().clone(),
        &sig_post_core,
    )
    .expect("post-gate signature must verify over the fork-value + anchor sighash");

    // Negative control: the same signature does NOT verify over the
    // anchor-less (pre-gate) preimage.
    let mut verify_post_unanchored = UnsignedTx::new(parsed_post_gate);
    let preimage_post_unanchored = verify_post_unanchored
        .input_at(0)
        .sighash_preimage(sig_hash_type, None)
        .expect("post-gate anchor-less preimage should build");
    let sighash_post_unanchored =
        bitcoinsuite_core::Sha256d::digest(preimage_post_unanchored.bytes);
    match ecc.schnorr_verify(
        &pubkey,
        sighash_post_unanchored.byte_array().clone(),
        &sig_post_core,
    ) {
        Err(bitcoinsuite_core::ecc::VerifySignatureError::IncorrectSignature) => {}
        result => panic!("anchor-less sighash unexpectedly verified post-gate: {result:?}"),
    }

    // Mine the post-gate payout into a block — accepted on-chain.
    let tip_before = raw_rpc(&http, &rpc_url, "getblockcount", json!([]))
        .await?
        .as_i64()
        .unwrap();
    raw_rpc(
        &http,
        &rpc_url,
        "generatetoaddress",
        json!([1, funding_address]),
    )
    .await?;
    let tip_now = raw_rpc(&http, &rpc_url, "getblockcount", json!([]))
        .await?
        .as_i64()
        .unwrap();
    assert_eq!(tip_now, tip_before + 1);
    let mined_hash = raw_rpc(&http, &rpc_url, "getblockhash", json!([tip_now]))
        .await?
        .as_str()
        .expect("mined block hash")
        .to_string();
    let mined_block = raw_rpc(&http, &rpc_url, "getblock", json!([mined_hash, 2])).await?;
    assert!(
        mined_block["tx"]
            .as_array()
            .expect("mined block tx array")
            .iter()
            .any(|tx| tx["txid"].as_str() == Some(post_gate_txid.as_str())),
        "post-gate payout tx not in mined block: {mined_block}"
    );
    println!("post-gate payout confirmed in block {mined_hash} at height {tip_now}");

    Ok(())
}

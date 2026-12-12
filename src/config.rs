use anyhow::{anyhow, bail, Result};
use bitcoinsuite_core::LotusAddress;
use serde::Deserialize;
use std::net::SocketAddr;

/// Server configuration loaded from config.toml.
#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    /// Stratum TCP bind address (e.g., "0.0.0.0:3334")
    pub stratum_bind: SocketAddr,
    /// HTTP API bind address (e.g., "127.0.0.1:18080")
    pub api_bind: SocketAddr,
    /// lotusd NNG RPC URL (e.g., "ipc:///tmp/lotusd.rpc")
    pub nng_rpc_url: String,
    /// lotusd NNG Pub/Sub URL (e.g., "ipc:///tmp/lotusd.pub")
    #[serde(default = "default_nng_pub_url")]
    pub nng_pub_url: String,
    /// SQLite database path. If empty, auto-derived from network.
    #[serde(default)]
    pub sqlite_path: String,
    /// Network: "mainnet", "testnet", or "regtest".
    /// Auto-detected from bitcoind_rpc.url port (10604=mainnet, 11604=testnet, 12604=regtest)
    /// if not explicitly set. Required for database separation.
    #[serde(default)]
    pub network: String,
    /// API bearer token for authentication
    #[serde(default = "default_api_token")]
    pub api_token: String,
    /// Variable difficulty settings (maps to VarDiff runtime config)
    #[serde(default)]
    pub vardiff: VarDiffSettings,
    /// Pool settings including mining identity and payout configuration
    #[serde(default)]
    pub pool: PoolSettings,
    /// lotusd JSON-RPC HTTP settings for block submission
    #[serde(default)]
    pub bitcoind_rpc: BitcoindRpcSettings,
    /// Enable verbose debug logging for template data, share submissions,
    /// validation decisions, block submissions, and NNG event payloads.
    /// Default: false (production). Set to true for debugging pool issues.
    #[serde(default)]
    pub debug: bool,
}

/// Variable difficulty settings loaded from config.toml.
/// Converted to `VarDiffConfig` at runtime.
#[derive(Debug, Clone, Deserialize)]
pub struct VarDiffSettings {
    /// Absolute minimum P_diff floor
    #[serde(default = "default_vardiff_min_floor")]
    pub min_floor: f64,
    /// Initial P_diff as fraction of N_diff
    #[serde(default = "default_vardiff_initial_pct")]
    pub initial_pct: f64,
    /// Target seconds between shares
    #[serde(default = "default_vardiff_target_secs")]
    pub target_secs: f64,
    /// Retarget interval in seconds
    #[serde(default = "default_vardiff_retarget_secs")]
    pub retarget_secs: f64,
    /// Deadband: skip retarget when observed rate is within ±variance_percent
    /// of target. Default 0.30 = ±30%.
    #[serde(default = "default_vardiff_variance_percent")]
    pub variance_percent: f64,
}

impl Default for VarDiffSettings {
    fn default() -> Self {
        Self {
            min_floor: default_vardiff_min_floor(),
            initial_pct: default_vardiff_initial_pct(),
            target_secs: default_vardiff_target_secs(),
            retarget_secs: default_vardiff_retarget_secs(),
            variance_percent: default_vardiff_variance_percent(),
        }
    }
}

/// Pool settings loaded from config.toml `[pool]` section.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct PoolSettings {
    /// Optional pool name for display/identification.
    pub name: Option<String>,
    /// Mining identity configuration (payout destination + optional scriptSig tag).
    /// If None or missing, lotusd defaults to OP_RETURN — block rewards are burned.
    pub mining_identity: Option<MiningIdentity>,
    /// Pool fee configuration.
    #[serde(default)]
    pub fee: FeeSettings,
    /// PPLNS payout scheme configuration.
    #[serde(default)]
    pub pplns: PplnsSettings,
    /// Payout signing configuration.
    #[serde(default)]
    pub signing: SigningSettings,
}

/// Pool fee configuration from `[pool.fee]`.
/// Controls fee deduction from block rewards before miner payouts.
#[derive(Debug, Clone, Deserialize)]
pub struct FeeSettings {
    /// Enable or disable pool fee collection.
    #[serde(default = "default_fee_enabled")]
    pub enabled: bool,
    /// Fee rate in basis points (100 = 1.00%, 50 = 0.50%).
    #[serde(default = "default_fee_bps")]
    pub fee_bps: u32,
    /// Lotus address for fee collection (alternative to fee_script_hex).
    pub fee_address: Option<String>,
    /// Raw hex-encoded output script for fee collection.
    pub fee_script_hex: Option<String>,
}

impl Default for FeeSettings {
    fn default() -> Self {
        Self {
            enabled: default_fee_enabled(),
            fee_bps: default_fee_bps(),
            fee_address: None,
            fee_script_hex: None,
        }
    }
}

/// PPLNS payout scheme configuration from `[pool.pplns]`.
#[derive(Debug, Clone, Deserialize)]
pub struct PplnsSettings {
    /// Difficulty-weighted PPLNS window multiplier.
    #[serde(default = "default_pplns_n_multiplier")]
    pub n_multiplier: f64,
    /// Minimum miner payout threshold in satoshis.
    #[serde(default = "default_pplns_min_payout_sat")]
    pub min_payout_sat: i64,
    /// Automatically create and sign payout batches when blocks mature.
    /// Set to false for manual processing or future payout schemes.
    #[serde(default = "default_pplns_payout_enabled")]
    pub payout_enabled: bool,
    /// Minimum confirmations before payout-eligible.
    #[serde(default = "default_pplns_min_confirmations")]
    pub min_confirmations: u64,
    /// Invalid share banning configuration.
    #[serde(default)]
    pub banning: BanningSettings,
}

impl Default for PplnsSettings {
    fn default() -> Self {
        Self {
            n_multiplier: default_pplns_n_multiplier(),
            min_payout_sat: default_pplns_min_payout_sat(),
            payout_enabled: default_pplns_payout_enabled(),
            min_confirmations: default_pplns_min_confirmations(),
            banning: BanningSettings::default(),
        }
    }
}

/// Invalid share banning configuration from `[pool.pplns.banning]`.
#[derive(Debug, Clone, Deserialize)]
pub struct BanningSettings {
    /// Enable banning.
    #[serde(default = "default_banning_enabled")]
    pub enabled: bool,
    /// Number of shares to collect before checking rejection ratio.
    #[serde(default = "default_banning_check_threshold")]
    pub check_threshold: u64,
    /// Maximum allowed rejection percentage.
    #[serde(default = "default_banning_invalid_percent")]
    pub invalid_percent: f64,
}

impl Default for BanningSettings {
    fn default() -> Self {
        Self {
            enabled: default_banning_enabled(),
            check_threshold: default_banning_check_threshold(),
            invalid_percent: default_banning_invalid_percent(),
        }
    }
}

/// Payout signing configuration from `[pool.signing]`.
#[derive(Debug, Clone, Deserialize)]
pub struct SigningSettings {
    /// Signing mode: "internal" or "external".
    #[serde(default = "default_signing_mode")]
    pub mode: String,
    /// Private key material for internal signing (32-byte hex or WIF).
    pub private_key: Option<String>,
    /// Webhook URL for external signing mode.
    /// Required when mode = "external".
    pub webhook_url: Option<String>,
    /// Transaction fee rate in satoshis per kilobyte for payout txs.
    /// Default: 1000 (1 sat/vByte, standard relay minimum).
    #[serde(default = "default_tx_fee_per_kb")]
    pub tx_fee_per_kb: i64,
    /// Replay-protection activation time override (Unix seconds). Payout
    /// signatures commit to the chain fork id once the node's
    /// `getblockchaininfo.mediantime` reaches this timestamp.
    ///
    /// Default: None — resolved from the pool's network via
    /// [`crate::constants::default_replay_protection_activation_time`].
    /// Must match the node's `-replayprotectionactivationtime` when that
    /// override is used.
    #[serde(default)]
    pub replay_protection_activation_time: Option<i64>,
    /// Chain anchor (ADR 004, rule 2): the block hash appended to every
    /// payout signature preimage while the split-marker rules are active, as
    /// 64-char RPC display hex.
    ///
    /// Default: None — resolved from the pool's network via
    /// [`crate::constants::default_chain_anchor_hex`] (mainnet anchors at
    /// block 1,428,771; testnet and regtest anchor at their genesis blocks).
    /// Set this ONLY when the pool's node anchors at a different block (e.g.
    /// a custom `-chainanchorheight` or a private chain) — a payout
    /// signature committing to the wrong anchor is rejected by every node
    /// with the split-marker rules active.
    #[serde(default)]
    pub chain_anchor: Option<String>,
    /// Split-marker activation time override (Unix seconds). This is the
    /// second payout gate, separate from the replay-protection gate: once
    /// the node's `getblockchaininfo.mediantime` reaches this timestamp the
    /// signer attaches the split marker and commits every signature preimage
    /// to the chain anchor; before it, payouts are signed marker-less and
    /// unanchored (both valid pre-gate).
    ///
    /// Default: None — resolved from the pool's network via
    /// [`crate::constants::default_split_marker_activation_time`]. Must
    /// match the node's `-splitmarkeractivationtime` when that override is
    /// used.
    #[serde(default)]
    pub split_marker_activation_time: Option<i64>,
}

impl Default for SigningSettings {
    fn default() -> Self {
        Self {
            mode: default_signing_mode(),
            private_key: None,
            webhook_url: None,
            tx_fee_per_kb: default_tx_fee_per_kb(),
            replay_protection_activation_time: None,
            chain_anchor: None,
            split_marker_activation_time: None,
        }
    }
}

/// Mining identity configuration from `[pool.mining_identity]`.
///
/// Controls how the pool identifies itself in the coinbase and where the
/// block reward goes. At least `payout_address` or `payout_script_hex` must
/// be set to avoid burning block rewards via OP_RETURN fallback.
#[derive(Debug, Clone, Deserialize)]
pub struct MiningIdentity {
    /// Lotus address for the pool payout destination.
    /// e.g. "lotus_16PSJNRge55cpi1srcnK6A3YXuTZKpzrUir3ZBwTD"
    pub payout_address: Option<String>,
    /// Raw hex-encoded output script (alternative to payout_address).
    /// e.g. "76a914ad8b796954a46f0f32a867d3fd8855043cc506ba88ac"
    pub payout_script_hex: Option<String>,
    /// Optional UTF-8 pool/operator identity tag embedded in coinbase scriptSig.
    /// Visible in block explorers (coinbaseaux-style semantics).
    pub coinbase_identity: Option<String>,
}

impl MiningIdentity {
    /// Resolve the mining identity config into (coinbase_script_bytes, coinbase_identity_bytes).
    ///
    /// - **coinbase_script**: raw output script derived from `payout_address` or
    ///   `payout_script_hex`. Passed as `coinbase_script` to lotusd's
    ///   `GetMiningTemplateRequest`. If this is OP_RETURN, block rewards burn.
    /// - **coinbase_identity**: optional pool tag bytes appended to the coinbase
    ///   input scriptSig. Passed as `coinbase_identity` in the NNG flatbuffer.
    pub fn resolve(&self) -> Result<(Vec<u8>, Option<Vec<u8>>)> {
        let coinbase_script = match (&self.payout_address, &self.payout_script_hex) {
            (Some(addr), None) => {
                let addr: LotusAddress = addr
                    .parse()
                    .map_err(|e| anyhow!("invalid payout_address: {e}"))?;
                let script = addr.script();
                anyhow::ensure!(
                    !script.is_opreturn(),
                    "payout_address resolves to OP_RETURN — block rewards would be BURNED"
                );
                script.bytecode().to_vec()
            }
            (None, Some(hex)) => {
                let bytes =
                    hex::decode(hex).map_err(|e| anyhow!("invalid payout_script_hex: {e}"))?;
                anyhow::ensure!(
                    bytes.first() != Some(&0x6a),
                    "payout_script_hex starts with OP_RETURN — block rewards would be BURNED"
                );
                bytes
            }
            (Some(_), Some(_)) => {
                bail!("set only one of payout_address or payout_script_hex, not both");
            }
            (None, None) => {
                bail!(
                    "pool.mining_identity.payout_address must be set (or payout_script_hex). \
                     Without it lotusd creates OP_RETURN outputs and block rewards are BURNED. \
                     See config.example.toml for configuration."
                );
            }
        };

        let coinbase_identity = self
            .coinbase_identity
            .as_ref()
            .filter(|s| !s.is_empty())
            .map(|s| s.as_bytes().to_vec());

        Ok((coinbase_script, coinbase_identity))
    }
}

impl From<VarDiffSettings> for crate::share_processing::VarDiffConfig {
    fn from(s: VarDiffSettings) -> Self {
        Self {
            min_floor: s.min_floor,
            initial_pct: s.initial_pct,
            target_secs: s.target_secs,
            retarget_secs: s.retarget_secs,
            variance_percent: s.variance_percent,
        }
    }
}

/// Lotusd JSON-RPC HTTP settings for block submission and chain queries.
#[derive(Debug, Clone, Deserialize)]
pub struct BitcoindRpcSettings {
    /// JSON-RPC URL (e.g., "http://127.0.0.1:10604")
    #[serde(default = "default_bitcoind_rpc_url")]
    pub url: String,
    /// RPC username for Basic Auth
    #[serde(default)]
    pub rpc_user: String,
    /// RPC password for Basic Auth
    #[serde(default)]
    pub rpc_pass: String,
}

impl Default for BitcoindRpcSettings {
    fn default() -> Self {
        Self {
            url: default_bitcoind_rpc_url(),
            rpc_user: String::new(),
            rpc_pass: String::new(),
        }
    }
}

fn default_bitcoind_rpc_url() -> String {
    "http://127.0.0.1:10604".to_string()
}

fn default_vardiff_min_floor() -> f64 {
    0.001
}
fn default_vardiff_initial_pct() -> f64 {
    0.01
}
fn default_vardiff_target_secs() -> f64 {
    20.0
}
fn default_vardiff_retarget_secs() -> f64 {
    60.0
}
fn default_vardiff_variance_percent() -> f64 {
    0.30
}

fn default_nng_pub_url() -> String {
    "ipc:///tmp/lotusd.pub".to_string()
}

fn default_api_token() -> String {
    "devtoken".to_string()
}

fn default_fee_enabled() -> bool {
    true
}
fn default_fee_bps() -> u32 {
    100
}

fn default_pplns_n_multiplier() -> f64 {
    2.0
}
fn default_pplns_min_payout_sat() -> i64 {
    crate::constants::DUST_LIMIT
}
fn default_pplns_payout_enabled() -> bool {
    true
}
fn default_pplns_min_confirmations() -> u64 {
    100
}

fn default_banning_enabled() -> bool {
    true
}
fn default_banning_check_threshold() -> u64 {
    50
}
fn default_banning_invalid_percent() -> f64 {
    50.0
}

fn default_signing_mode() -> String {
    "internal".to_string()
}

fn default_tx_fee_per_kb() -> i64 {
    crate::constants::DEFAULT_TX_FEE_PER_KB
}

impl Config {
    /// Load configuration from config.toml with environment variable overrides.
    pub fn load() -> Result<Self> {
        let config_path =
            std::env::var("CONFIG_PATH").unwrap_or_else(|_| "config.toml".to_string());

        let raw = std::fs::read_to_string(&config_path)
            .map_err(|e| anyhow!("failed to read config file '{}': {}", config_path, e))?;

        let mut cfg: Config =
            toml::from_str(&raw).map_err(|e| anyhow!("failed to parse config: {}", e))?;

        // Environment variable overrides
        if let Ok(url) = std::env::var("NNG_RPC_URL") {
            cfg.nng_rpc_url = url;
        }

        if let Ok(url) = std::env::var("NNG_PUB_URL") {
            cfg.nng_pub_url = url;
        }

        if let Ok(token) = std::env::var("STRATUM_API_TOKEN") {
            cfg.api_token = token;
        }

        if let Ok(path) = std::env::var("DATABASE_PATH") {
            cfg.sqlite_path = path;
        }

        if let Ok(url) = std::env::var("BITCOIND_RPC_URL") {
            cfg.bitcoind_rpc.url = url;
        }

        if let Ok(user) = std::env::var("BITCOIND_RPC_USER") {
            cfg.bitcoind_rpc.rpc_user = user;
        }

        if let Ok(pass) = std::env::var("BITCOIND_RPC_PASS") {
            cfg.bitcoind_rpc.rpc_pass = pass;
        }

        // Pool settings environment variable overrides
        if let Ok(addr) = std::env::var("POOL_PAYOUT_ADDRESS") {
            cfg.pool
                .mining_identity
                .get_or_insert_with(|| MiningIdentity {
                    payout_address: None,
                    payout_script_hex: None,
                    coinbase_identity: None,
                })
                .payout_address = Some(addr);
        }

        if let Ok(identity) = std::env::var("POOL_COINBASE_IDENTITY") {
            cfg.pool
                .mining_identity
                .get_or_insert_with(|| MiningIdentity {
                    payout_address: None,
                    payout_script_hex: None,
                    coinbase_identity: None,
                })
                .coinbase_identity = Some(identity);
        }

        // Pool fee env var overrides
        if let Ok(val) = std::env::var("POOL_FEE_ENABLED") {
            cfg.pool.fee.enabled = val == "true" || val == "1";
        }
        if let Ok(val) = std::env::var("POOL_FEE_BPS") {
            if let Ok(bps) = val.parse::<u32>() {
                cfg.pool.fee.fee_bps = bps;
            }
        }
        if let Ok(addr) = std::env::var("POOL_FEE_ADDRESS") {
            cfg.pool.fee.fee_address = Some(addr);
        }

        // PPLNS env var overrides
        if let Ok(val) = std::env::var("POOL_PPLNS_N_MULTIPLIER") {
            if let Ok(m) = val.parse::<f64>() {
                cfg.pool.pplns.n_multiplier = m;
            }
        }
        if let Ok(val) = std::env::var("POOL_PPLNS_MIN_PAYOUT_SAT") {
            if let Ok(sat) = val.parse::<i64>() {
                cfg.pool.pplns.min_payout_sat = sat;
            }
        }

        // Signing env var overrides
        if let Ok(mode) = std::env::var("POOL_SIGNING_MODE") {
            cfg.pool.signing.mode = mode;
        }
        if let Ok(key) = std::env::var("POOL_SIGNING_PRIVATE_KEY") {
            cfg.pool.signing.private_key = Some(key);
        }
        if let Ok(anchor) = std::env::var("POOL_SIGNING_CHAIN_ANCHOR") {
            cfg.pool.signing.chain_anchor = Some(anchor);
        }

        // Split-marker activation override. Fail fast on a bad value the way
        // the chain-anchor override does at startup: a misparsed gate time
        // would silently flip the pool to the wrong side of the split-marker
        // activation, producing payouts the network rejects (or replayable
        // marker-less ones after it).
        if let Ok(val) = std::env::var("POOL_SIGNING_SPLIT_MARKER_ACTIVATION_TIME") {
            let parsed = val.trim().parse::<i64>().map_err(|_| {
                anyhow!(
                    "invalid POOL_SIGNING_SPLIT_MARKER_ACTIVATION_TIME '{val}': \
                     must be a Unix timestamp in whole seconds (e.g. 1797886200)"
                )
            })?;
            cfg.pool.signing.split_marker_activation_time = Some(parsed);
        }

        if let Ok(val) = std::env::var("DEBUG") {
            if val == "true" || val == "1" || val == "yes" {
                cfg.debug = true;
            }
        }

        // Auto-detect network from RPC port if not explicitly set
        if cfg.network.is_empty() {
            cfg.network = detect_network_from_rpc_port(&cfg.bitcoind_rpc.url)?
                .to_string();
        }

        // Auto-set database path if using default or not explicitly set
        let should_override_db_path = cfg.sqlite_path.contains("stratum-accounting")
            || cfg.sqlite_path.is_empty();
        if should_override_db_path {
            cfg.sqlite_path = default_db_path_for_network(&cfg.network);
        }

        // Ensure parent directory exists for database path
        if let Some(parent) = std::path::Path::new(&cfg.sqlite_path).parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }

        // Validate network is known
        if !["mainnet", "testnet", "regtest"].contains(&cfg.network.as_str()) {
            bail!(
                "network must be one of: mainnet, testnet, regtest (got: {}). \
                 Set explicitly in config.toml or ensure bitcoind_rpc.url port is \
                 10604 (mainnet), 11604 (testnet), or 12604 (regtest).",
                cfg.network
            );
        }

        Ok(cfg)
    }
}

/// Extracts the network name from an RPC URL by parsing the port.
///
/// Returns:
/// - "mainnet" for port 10604
/// - "testnet" for port 11604
/// - "regtest" for port 12604
/// - Err for unknown ports or parse failures
fn detect_network_from_rpc_port(rpc_url: &str) -> Result<&'static str> {
    let port = url::Url::parse(rpc_url)
        .ok()
        .and_then(|u| u.port())
        .or_else(|| {
            rpc_url
                .rsplit(':')
                .next()
                .and_then(|p| p.parse::<u16>().ok())
        });

    match port {
        Some(10604) => Ok("mainnet"),
        Some(11604) => Ok("testnet"),
        Some(12604) => Ok("regtest"),
        _ => Err(anyhow!(
            "unknown network for RPC port {:?}: expected 10604 (mainnet), \
             11604 (testnet), or 12604 (regtest). Set `network` explicitly \
             in config.toml to override.",
            port
        )),
    }
}

/// Returns the default database path for a given network.
///
/// Convention: ./dbs/{network}/stratum-accounting.sqlite3
fn default_db_path_for_network(network: &str) -> String {
    format!("./dbs/{}/stratum-accounting.sqlite3", network)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::TempDir;

    fn create_test_config(dir: &TempDir, content: &str) -> String {
        let path = dir.path().join("config.toml");
        fs::write(&path, content).unwrap();
        path.to_string_lossy().to_string()
    }

    #[test]
    fn test_parse_toml() {
        let dir = TempDir::new().unwrap();
        let config_path = create_test_config(
            &dir,
            r#"
            stratum_bind = "0.0.0.0:3334"
            api_bind = "127.0.0.1:18080"
            nng_rpc_url = "ipc:///tmp/lotusd.rpc"
            sqlite_path = "./test.db"
            api_token = "mytoken"
        "#,
        );

        let raw = fs::read_to_string(&config_path).unwrap();
        let cfg: Config = toml::from_str(&raw).unwrap();

        assert_eq!(cfg.stratum_bind.to_string(), "0.0.0.0:3334");
        assert_eq!(cfg.api_bind.to_string(), "127.0.0.1:18080");
        assert_eq!(cfg.nng_rpc_url, "ipc:///tmp/lotusd.rpc");
        assert_eq!(cfg.sqlite_path, "./test.db");
        assert_eq!(cfg.api_token, "mytoken");
    }

    #[test]
    fn test_default_api_token() {
        let dir = TempDir::new().unwrap();
        let config_path = create_test_config(
            &dir,
            r#"
            stratum_bind = "0.0.0.0:3334"
            api_bind = "127.0.0.1:18080"
            nng_rpc_url = "ipc:///tmp/lotusd.rpc"
            sqlite_path = "./test.db"
        "#,
        );

        let raw = fs::read_to_string(&config_path).unwrap();
        let cfg: Config = toml::from_str(&raw).unwrap();

        assert_eq!(cfg.api_token, "devtoken"); // default
    }

    #[test]
    fn test_parse_invalid_toml() {
        let result: Result<Config, _> = toml::from_str("not valid toml");
        assert!(result.is_err());
    }

    #[test]
    fn test_vardiff_config_defaults() {
        // Without [vardiff] section, should use defaults
        let toml_str = r#"
            stratum_bind = "0.0.0.0:3334"
            api_bind = "127.0.0.1:18080"
            nng_rpc_url = "ipc:///tmp/lotusd.rpc"
            sqlite_path = "./test.db"
        "#;
        let cfg: Config = toml::from_str(toml_str).unwrap();
        assert!((cfg.vardiff.min_floor - 0.001).abs() < f64::EPSILON);
        assert!((cfg.vardiff.initial_pct - 0.01).abs() < f64::EPSILON);
        assert!((cfg.vardiff.target_secs - 20.0).abs() < f64::EPSILON);
        assert!((cfg.vardiff.retarget_secs - 60.0).abs() < f64::EPSILON);
    }

    #[test]
    fn test_vardiff_config_custom() {
        let toml_str = r#"
            stratum_bind = "0.0.0.0:3334"
            api_bind = "127.0.0.1:18080"
            nng_rpc_url = "ipc:///tmp/lotusd.rpc"
            sqlite_path = "./test.db"

            [vardiff]
            min_floor = 0.01
            initial_pct = 0.05
            target_secs = 15.0
            retarget_secs = 30.0
        "#;
        let cfg: Config = toml::from_str(toml_str).unwrap();
        assert!((cfg.vardiff.min_floor - 0.01).abs() < f64::EPSILON);
        assert!((cfg.vardiff.initial_pct - 0.05).abs() < f64::EPSILON);
        assert!((cfg.vardiff.target_secs - 15.0).abs() < f64::EPSILON);
        assert!((cfg.vardiff.retarget_secs - 30.0).abs() < f64::EPSILON);
    }

    #[test]
    fn test_vardiff_config_partial() {
        // Only set some fields, rest should use defaults
        let toml_str = r#"
            stratum_bind = "0.0.0.0:3334"
            api_bind = "127.0.0.1:18080"
            nng_rpc_url = "ipc:///tmp/lotusd.rpc"
            sqlite_path = "./test.db"

            [vardiff]
            min_floor = 0.5
        "#;
        let cfg: Config = toml::from_str(toml_str).unwrap();
        assert!((cfg.vardiff.min_floor - 0.5).abs() < f64::EPSILON);
        assert!((cfg.vardiff.initial_pct - 0.01).abs() < f64::EPSILON); // default
        assert!((cfg.vardiff.target_secs - 20.0).abs() < f64::EPSILON); // default
        assert!((cfg.vardiff.retarget_secs - 60.0).abs() < f64::EPSILON); // default
    }

    #[test]
    fn test_debug_default_false() {
        // Without debug field, should default to false
        let toml_str = r#"
            stratum_bind = "0.0.0.0:3334"
            api_bind = "127.0.0.1:18080"
            nng_rpc_url = "ipc:///tmp/lotusd.rpc"
            sqlite_path = "./test.db"
        "#;
        let cfg: Config = toml::from_str(toml_str).unwrap();
        assert!(!cfg.debug, "debug should default to false");
    }

    #[test]
    fn test_debug_true_from_toml() {
        let toml_str = r#"
            debug = true
            stratum_bind = "0.0.0.0:3334"
            api_bind = "127.0.0.1:18080"
            nng_rpc_url = "ipc:///tmp/lotusd.rpc"
            sqlite_path = "./test.db"
        "#;
        let cfg: Config = toml::from_str(toml_str).unwrap();
        assert!(cfg.debug, "debug should be true when set in config");
    }

    // -------------------------------------------------------------------------
    // Pool / MiningIdentity tests
    // -------------------------------------------------------------------------

    /// POOL_SIGNING_CHAIN_ANCHOR overrides the `[pool.signing]` chain_anchor
    /// value from config.toml — documents the current env > config precedence
    /// operators rely on to repoint a running pool's payout anchor without a
    /// config edit.
    #[test]
    fn test_pool_signing_chain_anchor_env_overrides_toml() {
        let dir = TempDir::new().unwrap();
        let toml_anchor = "00000000004111e12901565a58cf742179df60679dba1c47696ba0cff0f6927c";
        let env_anchor = "00000000080a6c9633aae9d24b9acda10d7e6b028e7aa714069798d18ca7bad1";
        let config_path = create_test_config(
            &dir,
            r#"
            stratum_bind = "0.0.0.0:3334"
            api_bind = "127.0.0.1:18080"
            nng_rpc_url = "ipc:///tmp/lotusd.rpc"
            sqlite_path = "./test.db"
            network = "regtest"

            [pool.signing]
            chain_anchor = "00000000004111e12901565a58cf742179df60679dba1c47696ba0cff0f6927c"
        "#,
        );

        // Save any pre-existing env values, set the overrides, load, then
        // restore before asserting so the process env is clean again.
        let saved_config_path = std::env::var("CONFIG_PATH").ok();
        let saved_anchor = std::env::var("POOL_SIGNING_CHAIN_ANCHOR").ok();
        std::env::set_var("CONFIG_PATH", &config_path);
        std::env::set_var("POOL_SIGNING_CHAIN_ANCHOR", env_anchor);
        let cfg = Config::load().expect("config load with env overrides should succeed");
        match saved_config_path {
            Some(v) => std::env::set_var("CONFIG_PATH", v),
            None => std::env::remove_var("CONFIG_PATH"),
        }
        match saved_anchor {
            Some(v) => std::env::set_var("POOL_SIGNING_CHAIN_ANCHOR", v),
            None => std::env::remove_var("POOL_SIGNING_CHAIN_ANCHOR"),
        }

        assert_eq!(
            cfg.pool.signing.chain_anchor.as_deref(),
            Some(env_anchor),
            "POOL_SIGNING_CHAIN_ANCHOR must override the TOML chain_anchor"
        );
        assert_ne!(
            cfg.pool.signing.chain_anchor.as_deref(),
            Some(toml_anchor),
            "the TOML value must NOT win when the env var is set"
        );
    }

    /// Serializes tests that mutate POOL_SIGNING_SPLIT_MARKER_ACTIVATION_TIME:
    /// env vars are process-global and cargo runs tests in parallel threads.
    static SPLIT_MARKER_ENV_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

    /// POOL_SIGNING_SPLIT_MARKER_ACTIVATION_TIME overrides the
    /// `[pool.signing]` split_marker_activation_time value from config.toml
    /// — documents the env > config precedence (same rule as
    /// POOL_SIGNING_CHAIN_ANCHOR).
    #[test]
    fn test_pool_signing_split_marker_env_overrides_toml() {
        let _env_guard = SPLIT_MARKER_ENV_LOCK.lock();
        let dir = TempDir::new().unwrap();
        let config_path = create_test_config(
            &dir,
            r#"
            stratum_bind = "0.0.0.0:3334"
            api_bind = "127.0.0.1:18080"
            nng_rpc_url = "ipc:///tmp/lotusd.rpc"
            sqlite_path = "./test.db"
            network = "regtest"

            [pool.signing]
            split_marker_activation_time = 1797886200
        "#,
        );

        let saved_config_path = std::env::var("CONFIG_PATH").ok();
        let saved_env = std::env::var("POOL_SIGNING_SPLIT_MARKER_ACTIVATION_TIME").ok();
        std::env::set_var("CONFIG_PATH", &config_path);
        std::env::set_var("POOL_SIGNING_SPLIT_MARKER_ACTIVATION_TIME", "1796849400");
        let cfg = Config::load().expect("config load with env overrides should succeed");
        match saved_config_path {
            Some(v) => std::env::set_var("CONFIG_PATH", v),
            None => std::env::remove_var("CONFIG_PATH"),
        }
        match saved_env {
            Some(v) => std::env::set_var("POOL_SIGNING_SPLIT_MARKER_ACTIVATION_TIME", v),
            None => std::env::remove_var("POOL_SIGNING_SPLIT_MARKER_ACTIVATION_TIME"),
        }

        assert_eq!(
            cfg.pool.signing.split_marker_activation_time,
            Some(1_796_849_400),
            "POOL_SIGNING_SPLIT_MARKER_ACTIVATION_TIME must override the TOML value"
        );
    }

    /// A non-numeric POOL_SIGNING_SPLIT_MARKER_ACTIVATION_TIME fails the
    /// startup load instead of silently leaving the pool on the wrong side
    /// of the split-marker gate.
    #[test]
    fn test_pool_signing_split_marker_env_bad_value_fails_fast() {
        let _env_guard = SPLIT_MARKER_ENV_LOCK.lock();
        let dir = TempDir::new().unwrap();
        let config_path = create_test_config(
            &dir,
            r#"
            stratum_bind = "0.0.0.0:3334"
            api_bind = "127.0.0.1:18080"
            nng_rpc_url = "ipc:///tmp/lotusd.rpc"
            sqlite_path = "./test.db"
            network = "regtest"
        "#,
        );

        let saved_config_path = std::env::var("CONFIG_PATH").ok();
        let saved_env = std::env::var("POOL_SIGNING_SPLIT_MARKER_ACTIVATION_TIME").ok();
        std::env::set_var("CONFIG_PATH", &config_path);
        std::env::set_var("POOL_SIGNING_SPLIT_MARKER_ACTIVATION_TIME", "soon");
        let result = Config::load();
        match saved_config_path {
            Some(v) => std::env::set_var("CONFIG_PATH", v),
            None => std::env::remove_var("CONFIG_PATH"),
        }
        match saved_env {
            Some(v) => std::env::set_var("POOL_SIGNING_SPLIT_MARKER_ACTIVATION_TIME", v),
            None => std::env::remove_var("POOL_SIGNING_SPLIT_MARKER_ACTIVATION_TIME"),
        }

        let err = result.expect_err("bad split-marker env value must fail the load");
        let msg = err.to_string();
        assert!(
            msg.contains("POOL_SIGNING_SPLIT_MARKER_ACTIVATION_TIME"),
            "error must name the env var, got: {msg}"
        );
        assert!(
            msg.contains("Unix timestamp"),
            "error must say what the value should be, got: {msg}"
        );
    }

    /// split_marker_activation_time parses from [pool.signing] and defaults
    /// to None (the per-network default applies at resolution time).
    #[test]
    fn test_pool_signing_split_marker_deserializes() {
        let toml_str = r#"
            stratum_bind = "0.0.0.0:3334"
            api_bind = "127.0.0.1:18080"
            nng_rpc_url = "ipc:///tmp/lotusd.rpc"
            sqlite_path = "./test.db"
        "#;
        let cfg: Config = toml::from_str(toml_str).unwrap();
        assert!(
            cfg.pool.signing.split_marker_activation_time.is_none(),
            "split_marker_activation_time should default to None (network default applies)"
        );

        let toml_str = r#"
            stratum_bind = "0.0.0.0:3334"
            api_bind = "127.0.0.1:18080"
            nng_rpc_url = "ipc:///tmp/lotusd.rpc"
            sqlite_path = "./test.db"

            [pool.signing]
            split_marker_activation_time = 1796849400
        "#;
        let cfg: Config = toml::from_str(toml_str).unwrap();
        assert_eq!(
            cfg.pool.signing.split_marker_activation_time,
            Some(1_796_849_400),
            "split_marker_activation_time override must parse from [pool.signing]"
        );
    }

    #[test]
    fn test_pool_signing_chain_anchor_deserializes() {
        // Default: no chain anchor — the network default applies.
        let toml_str = r#"
            stratum_bind = "0.0.0.0:3334"
            api_bind = "127.0.0.1:18080"
            nng_rpc_url = "ipc:///tmp/lotusd.rpc"
            sqlite_path = "./test.db"
        "#;
        let cfg: Config = toml::from_str(toml_str).unwrap();
        assert!(
            cfg.pool.signing.chain_anchor.is_none(),
            "chain_anchor should default to None (network default applies)"
        );

        // Explicit override parses.
        let toml_str = r#"
            stratum_bind = "0.0.0.0:3334"
            api_bind = "127.0.0.1:18080"
            nng_rpc_url = "ipc:///tmp/lotusd.rpc"
            sqlite_path = "./test.db"

            [pool.signing]
            chain_anchor = "106050de32db2a668422cc34aa0f96d739d4189b8e5d6e763deeca527bba9c9f"
        "#;
        let cfg: Config = toml::from_str(toml_str).unwrap();
        assert_eq!(
            cfg.pool.signing.chain_anchor.as_deref(),
            Some("106050de32db2a668422cc34aa0f96d739d4189b8e5d6e763deeca527bba9c9f"),
            "chain_anchor override must parse from [pool.signing]"
        );
    }

    #[test]
    fn test_pool_mining_identity_deserializes() {
        let toml_str = r#"
            stratum_bind = "0.0.0.0:3334"
            api_bind = "127.0.0.1:18080"
            nng_rpc_url = "ipc:///tmp/lotusd.rpc"
            sqlite_path = "./test.db"

            [pool]
            name = "Lotusia Pool"

            [pool.mining_identity]
            payout_address = "lotus_16PSJNRge55cpi1srcnK6A3YXuTZKpzrUir3ZBwTD"
            coinbase_identity = "/Lotusia Pool/"
        "#;
        let cfg: Config = toml::from_str(toml_str).unwrap();
        let id = cfg
            .pool
            .mining_identity
            .expect("mining_identity should be present");
        assert_eq!(
            id.payout_address.as_deref(),
            Some("lotus_16PSJNRge55cpi1srcnK6A3YXuTZKpzrUir3ZBwTD")
        );
        assert_eq!(id.coinbase_identity.as_deref(), Some("/Lotusia Pool/"));
        assert!(id.payout_script_hex.is_none());
    }

    #[test]
    fn test_pool_mining_identity_defaults_to_none_when_absent() {
        let toml_str = r#"
            stratum_bind = "0.0.0.0:3334"
            api_bind = "127.0.0.1:18080"
            nng_rpc_url = "ipc:///tmp/lotusd.rpc"
            sqlite_path = "./test.db"
        "#;
        let cfg: Config = toml::from_str(toml_str).unwrap();
        assert!(
            cfg.pool.mining_identity.is_none(),
            "mining_identity should be None when [pool.mining_identity] section is absent"
        );
    }

    #[test]
    fn test_mining_identity_resolve_payout_address() {
        let id = MiningIdentity {
            payout_address: Some("lotus_16PSJNRge55cpi1srcnK6A3YXuTZKpzrUir3ZBwTD".to_string()),
            payout_script_hex: None,
            coinbase_identity: Some("/Lotusia Pool/".to_string()),
        };
        let (script_bytes, identity_bytes) = id.resolve().unwrap();

        // Should be a valid P2PKH script (25 bytes):
        //   OP_DUP (0x76) | OP_HASH160 (0xa9) | PUSH20 (0x14) | <20B hash> | OP_EQUALVERIFY (0x88) | OP_CHECKSIG (0xac)
        assert_eq!(script_bytes.len(), 25, "P2PKH script should be 25 bytes");
        assert_eq!(script_bytes[0], 0x76, "first byte should be OP_DUP");
        assert_eq!(script_bytes[1], 0xa9, "second byte should be OP_HASH160");
        assert_eq!(script_bytes[2], 0x14, "third byte should be PUSH20");
        assert_eq!(script_bytes[23], 0x88, "24th byte should be OP_EQUALVERIFY");
        assert_eq!(script_bytes[24], 0xac, "25th byte should be OP_CHECKSIG");

        // Identity should be the ASCII bytes of "/Lotusia Pool/"
        assert_eq!(
            identity_bytes,
            Some(b"/Lotusia Pool/".to_vec()),
            "coinbase_identity should be UTF-8 bytes of the pool tag"
        );
    }

    #[test]
    fn test_mining_identity_resolve_payout_script_hex() {
        let id = MiningIdentity {
            payout_address: None,
            payout_script_hex: Some(
                "76a914ad8b796954a46f0f32a867d3fd8855043cc506ba88ac".to_string(),
            ),
            coinbase_identity: None,
        };
        let (script_bytes, identity_bytes) = id.resolve().unwrap();

        assert_eq!(
            script_bytes.len(),
            25,
            "decoded hex P2PKH should be 25 bytes"
        );
        assert_eq!(script_bytes[0], 0x76);
        assert_eq!(script_bytes[1], 0xa9);
        assert_eq!(identity_bytes, None, "no identity set should return None");
    }

    #[test]
    fn test_mining_identity_resolve_op_return_hex_fails() {
        let id = MiningIdentity {
            payout_address: None,
            payout_script_hex: Some("6a056c6f676f73".to_string()), // OP_RETURN "logos"
            coinbase_identity: None,
        };
        let err = id.resolve().unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("BURNED"),
            "error should mention BURNED, got: {}",
            msg
        );
    }

    #[test]
    fn test_mining_identity_resolve_neither_fails() {
        let id = MiningIdentity {
            payout_address: None,
            payout_script_hex: None,
            coinbase_identity: None,
        };
        let err = id.resolve().unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("payout_address"),
            "error should mention payout_address, got: {}",
            msg
        );
    }

    #[test]
    fn test_mining_identity_resolve_both_fails() {
        let id = MiningIdentity {
            payout_address: Some("lotus_16PSJNRge55cpi1srcnK6A3YXuTZKpzrUir3ZBwTD".to_string()),
            payout_script_hex: Some(
                "76a914ad8b796954a46f0f32a867d3fd8855043cc506ba88ac".to_string(),
            ),
            coinbase_identity: None,
        };
        let err = id.resolve().unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("only one"),
            "error should mention 'only one', got: {}",
            msg
        );
    }

    #[test]
    fn test_mining_identity_resolve_identity_empty_string() {
        let id = MiningIdentity {
            payout_address: Some("lotus_16PSJNRge55cpi1srcnK6A3YXuTZKpzrUir3ZBwTD".to_string()),
            payout_script_hex: None,
            coinbase_identity: Some(String::new()),
        };
        let (_, identity_bytes) = id.resolve().unwrap();
        assert_eq!(
            identity_bytes, None,
            "empty string identity should be treated as None"
        );
    }

    #[test]
    fn test_mining_identity_resolve_address_invalid_fails() {
        let id = MiningIdentity {
            payout_address: Some("not-a-valid-address".to_string()),
            payout_script_hex: None,
            coinbase_identity: None,
        };
        let err = id.resolve().unwrap_err();
        assert!(
            err.to_string().contains("invalid payout_address"),
            "error should mention invalid payout_address"
        );
    }
}

use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::types::Exchange;

const DEFAULT_CONFIG_PATH: &str = "config.toml";
const MIN_POLL_INTERVAL_SECS: u64 = 15;
const MIN_RETENTION_DAYS: u64 = 1;
const MAX_RETENTION_DAYS: u64 = 365;

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ApiKeyCreds {
    pub api_key: String,
    pub api_secret: String,
}

impl ApiKeyCreds {
    pub fn is_configured(&self) -> bool {
        !self.api_key.trim().is_empty() && !self.api_secret.trim().is_empty()
    }
}

impl fmt::Debug for ApiKeyCreds {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ApiKeyCreds")
            .field("configured", &self.is_configured())
            .finish()
    }
}

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PassphraseCreds {
    pub api_key: String,
    pub api_secret: String,
    pub passphrase: String,
}

impl PassphraseCreds {
    pub fn is_configured(&self) -> bool {
        !self.api_key.trim().is_empty()
            && !self.api_secret.trim().is_empty()
            && !self.passphrase.trim().is_empty()
    }
}

impl fmt::Debug for PassphraseCreds {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PassphraseCreds")
            .field("configured", &self.is_configured())
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AppConfig {
    pub listen_addr: String,
    pub db_path: String,
    pub poll_interval_secs: u64,
    pub stale_timeout_secs: u64,
    pub retention_days: u64,
    pub proxy_url: Option<String>,
    pub binance: ApiKeyCreds,
    pub bybit: ApiKeyCreds,
    pub kucoin: PassphraseCreds,
    pub okx: PassphraseCreds,
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            listen_addr: "0.0.0.0:8080".to_string(),
            db_path: "data/borrow_mon.db".to_string(),
            poll_interval_secs: 60,
            stale_timeout_secs: 180,
            retention_days: 30,
            proxy_url: None,
            binance: ApiKeyCreds::default(),
            bybit: ApiKeyCreds::default(),
            kucoin: PassphraseCreds::default(),
            okx: PassphraseCreds::default(),
        }
    }
}

fn override_trimmed<F>(target: &mut String, key: &str, get_env: &mut F)
where
    F: FnMut(&str) -> Option<String>,
{
    if let Some(val) = get_env(key) {
        let trimmed = val.trim();
        if !trimmed.is_empty() {
            *target = trimmed.to_string();
        }
    }
}

impl AppConfig {
    pub fn is_exchange_configured(&self, exchange: Exchange) -> bool {
        match exchange {
            Exchange::Binance => self.binance.is_configured(),
            Exchange::Bitget | Exchange::Gate => false,
            Exchange::Bybit => self.bybit.is_configured(),
            Exchange::KuCoin => self.kucoin.is_configured(),
            Exchange::Okx => self.okx.is_configured(),
        }
    }

    pub fn normalize(&mut self) {
        self.listen_addr = self.listen_addr.trim().to_string();
        self.db_path = self.db_path.trim().to_string();
        self.proxy_url = self
            .proxy_url
            .take()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.listen_addr.trim().is_empty() {
            return Err("listen_addr cannot be empty".to_string());
        }
        if self.db_path.trim().is_empty() {
            return Err("db_path cannot be empty".to_string());
        }
        if self.poll_interval_secs < MIN_POLL_INTERVAL_SECS {
            return Err(format!(
                "poll_interval_secs ({}) must be >= {MIN_POLL_INTERVAL_SECS}",
                self.poll_interval_secs
            ));
        }
        if self.stale_timeout_secs < self.poll_interval_secs {
            return Err(format!(
                "stale_timeout_secs ({}) must be >= poll_interval_secs ({})",
                self.stale_timeout_secs, self.poll_interval_secs
            ));
        }
        if !(MIN_RETENTION_DAYS..=MAX_RETENTION_DAYS).contains(&self.retention_days) {
            return Err(format!(
                "retention_days ({}) must be in {MIN_RETENTION_DAYS}..={MAX_RETENTION_DAYS}",
                self.retention_days
            ));
        }
        Ok(())
    }

    pub fn parse_toml(raw: &str) -> Result<Self, String> {
        let mut cfg: Self =
            toml::from_str(raw).map_err(|e| format!("failed to parse config TOML: {e}"))?;
        cfg.normalize();
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn apply_env_lookup<F>(&mut self, mut get_env: F)
    where
        F: FnMut(&str) -> Option<String>,
    {
        override_trimmed(&mut self.listen_addr, "BORROW_MON_LISTEN", &mut get_env);
        override_trimmed(&mut self.db_path, "BORROW_MON_DB_PATH", &mut get_env);
        if let Some(proxy) = get_env("BORROW_MON_PROXY") {
            let trimmed = proxy.trim();
            self.proxy_url = (!trimmed.is_empty()).then(|| trimmed.to_string());
        }
        override_trimmed(&mut self.binance.api_key, "BINANCE_API_KEY", &mut get_env);
        override_trimmed(
            &mut self.binance.api_secret,
            "BINANCE_API_SECRET",
            &mut get_env,
        );
        override_trimmed(&mut self.bybit.api_key, "BYBIT_API_KEY", &mut get_env);
        override_trimmed(&mut self.bybit.api_secret, "BYBIT_API_SECRET", &mut get_env);
        override_trimmed(&mut self.kucoin.api_key, "KUCOIN_API_KEY", &mut get_env);
        override_trimmed(
            &mut self.kucoin.api_secret,
            "KUCOIN_API_SECRET",
            &mut get_env,
        );
        override_trimmed(
            &mut self.kucoin.passphrase,
            "KUCOIN_API_PASSPHRASE",
            &mut get_env,
        );
        override_trimmed(&mut self.okx.api_key, "OKX_API_KEY", &mut get_env);
        override_trimmed(&mut self.okx.api_secret, "OKX_API_SECRET", &mut get_env);
        override_trimmed(&mut self.okx.passphrase, "OKX_API_PASSPHRASE", &mut get_env);
        self.normalize();
    }

    pub fn apply_process_env(&mut self) {
        self.apply_env_lookup(|key| std::env::var(key).ok());
    }

    fn read_toml_file(path: &Path) -> Result<Self, String> {
        let raw = fs::read_to_string(path)
            .map_err(|e| format!("failed to read config {}: {e}", path.display()))?;
        toml::from_str(&raw).map_err(|e| format!("failed to parse config {}: {e}", path.display()))
    }

    pub fn load_with_default_and_env<F>(
        path: Option<&Path>,
        default_path: &Path,
        get_env: F,
    ) -> Result<Self, String>
    where
        F: FnMut(&str) -> Option<String>,
    {
        let mut cfg = match path {
            Some(explicit) => Self::read_toml_file(explicit)?,
            None if default_path.exists() => Self::read_toml_file(default_path)?,
            None => Self::default(),
        };
        cfg.apply_env_lookup(get_env);
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn load_from_path_with_env<F>(path: Option<&Path>, get_env: F) -> Result<Self, String>
    where
        F: FnMut(&str) -> Option<String>,
    {
        Self::load_with_default_and_env(path, Path::new(DEFAULT_CONFIG_PATH), get_env)
    }

    pub fn load_from_path(path: Option<&Path>) -> Result<Self, String> {
        Self::load_from_path_with_env(path, |key| std::env::var(key).ok())
    }

    pub fn load_from_cli_and_env() -> Result<Self, String> {
        let cli_path = std::env::args().nth(1).map(PathBuf::from);
        Self::load_from_path(cli_path.as_deref())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[test]
    fn defaults_and_example_toml_are_valid() {
        let cfg = AppConfig::default();
        assert_eq!(cfg.listen_addr, "0.0.0.0:8080");
        assert_eq!(cfg.db_path, "data/borrow_mon.db");
        assert_eq!(cfg.poll_interval_secs, 60);
        assert_eq!(cfg.stale_timeout_secs, 180);
        assert_eq!(cfg.retention_days, 30);
        assert_eq!(cfg.proxy_url, None);
        assert!(!cfg.binance.is_configured());
        assert!(!cfg.bybit.is_configured());
        assert!(!cfg.kucoin.is_configured());
        assert!(!cfg.okx.is_configured());
        cfg.validate().unwrap();

        let example = AppConfig::parse_toml(include_str!("../config.example.toml")).unwrap();
        assert_eq!(example, cfg);
    }

    #[test]
    fn credentials_trim_whitespace_and_redact_debug() {
        let partial = ApiKeyCreds {
            api_key: " key ".to_string(),
            api_secret: "   ".to_string(),
        };
        assert!(!partial.is_configured());

        let full = PassphraseCreds {
            api_key: " k ".to_string(),
            api_secret: " s ".to_string(),
            passphrase: " p ".to_string(),
        };
        assert!(full.is_configured());
        let dbg_str = format!("{full:?}");
        assert!(!dbg_str.contains(" s "));
    }

    #[test]
    fn env_overrides_all_supported_fields() {
        let mut cfg = AppConfig::parse_toml(
            r#"
            listen_addr = "127.0.0.1:8080"
            proxy_url = "http://old:1080"
            "#,
        )
        .unwrap();

        let env_map = HashMap::from([
            ("BORROW_MON_LISTEN", "127.0.0.1:9090"),
            ("BORROW_MON_DB_PATH", "/tmp/bm.db"),
            ("BORROW_MON_PROXY", "socks5://127.0.0.1:7890"),
            ("BINANCE_API_KEY", "bn_k"),
            ("BINANCE_API_SECRET", "bn_s"),
            ("BYBIT_API_KEY", "bb_k"),
            ("BYBIT_API_SECRET", "bb_s"),
            ("KUCOIN_API_KEY", "kc_k"),
            ("KUCOIN_API_SECRET", "kc_s"),
            ("KUCOIN_API_PASSPHRASE", "kc_p"),
            ("OKX_API_KEY", "ok_k"),
            ("OKX_API_SECRET", "ok_s"),
            ("OKX_API_PASSPHRASE", "ok_p"),
        ]);

        cfg.apply_env_lookup(|k| env_map.get(k).map(|v| (*v).to_string()));
        cfg.validate().unwrap();

        assert_eq!(cfg.listen_addr, "127.0.0.1:9090");
        assert_eq!(cfg.db_path, "/tmp/bm.db");
        assert_eq!(cfg.proxy_url.as_deref(), Some("socks5://127.0.0.1:7890"));
        for ex in Exchange::ALL {
            assert_eq!(
                cfg.is_exchange_configured(ex),
                !matches!(ex, Exchange::Bitget | Exchange::Gate)
            );
        }
    }

    #[test]
    fn validation_rejects_out_of_range_bounds() {
        assert!(AppConfig::parse_toml("poll_interval_secs = 14").is_err());
        assert!(AppConfig::parse_toml("poll_interval_secs = 60\nstale_timeout_secs = 30").is_err());
        assert!(AppConfig::parse_toml("retention_days = 0").is_err());
        assert!(AppConfig::parse_toml("retention_days = 366").is_err());
        assert!(AppConfig::parse_toml("listen_addr = \"  \"").is_err());
        assert!(AppConfig::parse_toml("db_path = \"\"").is_err());
    }

    #[test]
    fn load_from_path_handles_missing_default_and_explicit_file() {
        let missing = Path::new("/tmp/borrow_mon_definitely_missing_987654.toml");
        let fallback = AppConfig::load_with_default_and_env(None, missing, |_| None).unwrap();
        assert_eq!(fallback, AppConfig::default());
        assert!(AppConfig::load_from_path_with_env(Some(missing), |_| None).is_err());

        let tmp = std::env::temp_dir().join(format!("borrow_mon_test_{}.toml", std::process::id()));
        fs::write(&tmp, "poll_interval_secs = 30\nretention_days = 7\n").unwrap();
        let default_loaded = AppConfig::load_with_default_and_env(None, &tmp, |_| None).unwrap();
        assert_eq!(default_loaded.poll_interval_secs, 30);
        let loaded = AppConfig::load_from_path_with_env(Some(&tmp), |k| {
            (k == "BORROW_MON_LISTEN").then(|| "127.0.0.1:18080".to_string())
        })
        .unwrap();
        let _ = fs::remove_file(&tmp);
        assert_eq!(loaded.poll_interval_secs, 30);
        assert_eq!(loaded.retention_days, 7);
        assert_eq!(loaded.listen_addr, "127.0.0.1:18080");
    }
}

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct AppConfig {
    #[serde(default)]
    pub proxy: String,
    pub output_dir: String,
    pub symbols: Vec<String>,
    pub intervals: Vec<String>,
    #[serde(default)]
    pub gotify_url: String,
    #[serde(default)]
    pub gotify_token: String,
    #[serde(default)]
    pub ntfy_url: String,
    #[serde(default)]
    pub ntfy_token: String,
    #[serde(default)]
    pub log_dir: String,
}

impl AppConfig {
    /// Load configuration from an explicit path or locate `config.toml` automatically.
    ///
    /// Returns the parsed config alongside an optional warning message if a fallback file was used.
    pub fn load(explicit_path: Option<&Path>) -> Result<(Self, Option<String>)> {
        let (path, warning) = match explicit_path {
            Some(p) => (p.to_path_buf(), None),
            None => Self::config_path()?,
        };
        let content = fs::read_to_string(&path)
            .with_context(|| format!("Failed to read {}", path.display()))?;
        let config: AppConfig = toml::from_str(&content)
            .with_context(|| format!("Failed to parse {}", path.display()))?;
        Ok((config, warning))
    }

    fn locate(name: &str) -> Option<PathBuf> {
        if let Ok(exe) = std::env::current_exe()
            && let Some(parent) = exe.parent()
        {
            let p = parent.join(name);
            if p.exists() {
                return Some(p);
            }
        }
        let p = std::env::current_dir().ok()?.join(name);
        p.exists().then_some(p)
    }

    fn config_path() -> Result<(PathBuf, Option<String>)> {
        if let Some(p) = Self::locate("config.toml") {
            return Ok((p, None));
        }
        if let Some(p) = Self::locate("config.toml.example") {
            let warning = "config.toml not found, falling back to config.toml.example — copy it to config.toml and fill in your settings".to_string();
            return Ok((p, Some(warning)));
        }
        anyhow::bail!("config.toml (or config.toml.example) not found next to executable or in current directory")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deserialize_minimal_config_with_defaults() {
        let raw = r#"
output_dir = "./data"
intervals = ["5m"]
symbols = ["BTCUSDT"]
"#;
        let cfg: AppConfig = toml::from_str(raw).unwrap();
        assert_eq!(cfg.output_dir, "./data");
        assert_eq!(cfg.intervals, ["5m"]);
        assert_eq!(cfg.symbols, ["BTCUSDT"]);
        assert_eq!(cfg.proxy, "");
        assert_eq!(cfg.gotify_url, "");
        assert_eq!(cfg.gotify_token, "");
        assert_eq!(cfg.ntfy_url, "");
        assert_eq!(cfg.ntfy_token, "");
        assert_eq!(cfg.log_dir, "");
    }

    #[test]
    fn parse_example_config_file() {
        let example = Path::new(env!("CARGO_MANIFEST_DIR")).join("config.toml.example");
        let (cfg, warning) = AppConfig::load(Some(&example)).unwrap();
        assert!(warning.is_none());
        assert_ne!(cfg.symbols.len(), 0);
        assert_ne!(cfg.intervals.len(), 0);
    }
}

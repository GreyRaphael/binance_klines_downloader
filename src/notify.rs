use std::time::Duration;

use reqwest::Client;

use crate::config::AppConfig;

/// Notification severity level mapped to backend-specific priorities.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Level {
    Info,
    Warn,
    Error,
}

impl Level {
    fn gotify_priority(self) -> u8 {
        match self {
            Level::Error => 10,
            Level::Warn => 7,
            Level::Info => 5,
        }
    }

    fn ntfy_priority(self) -> u8 {
        match self {
            Level::Error => 5,
            Level::Warn => 4,
            Level::Info => 3,
        }
    }
}

/// Send a summary notification to configured Gotify / Ntfy backends.
pub async fn send(config: &AppConfig, level: Level, title: &str, message: &str) {
    let gotify_enabled = !config.gotify_url.is_empty() && !config.gotify_token.is_empty();
    let ntfy_enabled = !config.ntfy_url.is_empty();
    if !gotify_enabled && !ntfy_enabled {
        return;
    }

    let client = match Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(15))
        .build()
    {
        Ok(client) => client,
        Err(e) => {
            tracing::warn!("Failed to initialize notification HTTP client: {e:#}");
            return;
        }
    };

    tokio::join!(
        send_gotify(&client, config, gotify_enabled, level, title, message),
        send_ntfy(&client, config, ntfy_enabled, level, title, message),
    );
}

async fn send_gotify(
    client: &Client,
    config: &AppConfig,
    enabled: bool,
    level: Level,
    title: &str,
    message: &str,
) {
    if !enabled {
        return;
    }
    let url = format!("{}/message", config.gotify_url.trim_end_matches('/'));
    let priority = level.gotify_priority().to_string();
    let res = client
        .post(&url)
        .header("X-Gotify-Key", config.gotify_token.as_str())
        .form(&[
            ("title", title),
            ("message", message),
            ("priority", priority.as_str()),
        ])
        .send()
        .await
        .and_then(reqwest::Response::error_for_status);

    if let Err(e) = res {
        tracing::warn!("Gotify send failed: {e:#}");
    }
}

async fn send_ntfy(
    client: &Client,
    config: &AppConfig,
    enabled: bool,
    level: Level,
    title: &str,
    message: &str,
) {
    if !enabled {
        return;
    }
    let url = config.ntfy_url.trim_end_matches('/');
    let mut req = client
        .post(url)
        .header("Title", title)
        .header("Priority", level.ntfy_priority().to_string());
    if !config.ntfy_token.is_empty() {
        req = req.header("Authorization", format!("Bearer {}", config.ntfy_token));
    }
    let res = req
        .body(message.to_string())
        .send()
        .await
        .and_then(reqwest::Response::error_for_status);

    if let Err(e) = res {
        tracing::warn!("Ntfy send failed: {e:#}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn priority_mappings() {
        assert_eq!(Level::Error.gotify_priority(), 10);
        assert_eq!(Level::Warn.gotify_priority(), 7);
        assert_eq!(Level::Info.gotify_priority(), 5);
        assert_eq!(Level::Error.ntfy_priority(), 5);
        assert_eq!(Level::Warn.ntfy_priority(), 4);
        assert_eq!(Level::Info.ntfy_priority(), 3);
    }

    #[tokio::test]
    async fn send_noops_when_disabled() {
        let cfg = AppConfig {
            proxy: String::new(),
            output_dir: "./data".to_string(),
            symbols: vec![],
            intervals: vec![],
            gotify_url: "https://gotify.example".to_string(),
            gotify_token: String::new(),
            ntfy_url: String::new(),
            ntfy_token: String::new(),
            log_dir: String::new(),
        };
        send(&cfg, Level::Info, "title", "message").await;
    }
}

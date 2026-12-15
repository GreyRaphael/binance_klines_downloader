use std::fmt::{self, Display, Write as _};
use std::time::Duration;

use anyhow::Result;
use reqwest::Client;
use tokio::sync::{mpsc, oneshot};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::Layer;

struct NotifyConfig {
    gotify: Option<(String, String)>,
    ntfy: Option<(String, String)>,
}

enum NotifyCmd {
    Send {
        level: Level,
        title: String,
        message: String,
    },
    Flush(oneshot::Sender<()>),
}

/// Tracing layer that forwards `INFO`+ events to Gotify and/or Ntfy.
pub struct NotifyLayer {
    tx: mpsc::UnboundedSender<NotifyCmd>,
}

/// Handle used to drain pending notifications before process exit.
pub struct NotifyHandle {
    tx: mpsc::UnboundedSender<NotifyCmd>,
}

impl NotifyLayer {
    /// Create a notification layer and flush handle if at least one backend is enabled.
    pub fn try_new(
        gotify_url: &str,
        gotify_token: &str,
        ntfy_url: &str,
        ntfy_token: &str,
    ) -> Result<Option<(Self, NotifyHandle)>> {
        let gotify = (!gotify_url.is_empty() && !gotify_token.is_empty()).then(|| {
            (
                gotify_url.trim_end_matches('/').to_string(),
                gotify_token.to_string(),
            )
        });
        let ntfy = (!ntfy_url.is_empty())
            .then(|| (ntfy_url.trim_end_matches('/').to_string(), ntfy_token.to_string()));

        if gotify.is_none() && ntfy.is_none() {
            return Ok(None);
        }

        let client = Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(15))
            .build()?;

        let (tx, rx) = mpsc::unbounded_channel();
        tokio::spawn(run_worker(client, NotifyConfig { gotify, ntfy }, rx));

        Ok(Some((Self { tx: tx.clone() }, NotifyHandle { tx })))
    }
}

impl NotifyHandle {
    /// Wait until all previously queued notifications have been dispatched.
    pub async fn flush(&self) {
        let (ack_tx, ack_rx) = oneshot::channel();
        if self.tx.send(NotifyCmd::Flush(ack_tx)).is_ok() {
            let _ = ack_rx.await;
        }
    }
}

fn gotify_priority(level: Level) -> u8 {
    match level {
        Level::ERROR => 10,
        Level::WARN => 7,
        Level::INFO => 5,
        Level::DEBUG => 2,
        Level::TRACE => 0,
    }
}

fn ntfy_priority(level: Level) -> u8 {
    match level {
        Level::ERROR => 5,
        Level::WARN => 4,
        Level::INFO => 3,
        Level::DEBUG => 2,
        Level::TRACE => 1,
    }
}

async fn run_worker(
    client: Client,
    cfg: NotifyConfig,
    mut rx: mpsc::UnboundedReceiver<NotifyCmd>,
) {
    while let Some(cmd) = rx.recv().await {
        match cmd {
            NotifyCmd::Send {
                level,
                title,
                message,
            } => {
                tokio::join!(
                    send_gotify(&client, cfg.gotify.as_ref(), level, &title, &message),
                    send_ntfy(&client, cfg.ntfy.as_ref(), level, &title, &message),
                );
            }
            NotifyCmd::Flush(ack) => {
                let _ = ack.send(());
            }
        }
    }
}

async fn send_gotify(
    client: &Client,
    target: Option<&(String, String)>,
    level: Level,
    title: &str,
    message: &str,
) {
    let Some((base_url, token)) = target else {
        return;
    };
    let url = format!("{base_url}/message");
    let priority = gotify_priority(level).to_string();
    let res = client
        .post(&url)
        .header("X-Gotify-Key", token.as_str())
        .form(&[
            ("title", title),
            ("message", message),
            ("priority", priority.as_str()),
        ])
        .send()
        .await
        .and_then(reqwest::Response::error_for_status);

    if let Err(e) = res {
        // Write directly to stderr so failed notifications never re-enter tracing and recurse.
        eprintln!("Gotify send failed: {e:#}");
    }
}

async fn send_ntfy(
    client: &Client,
    target: Option<&(String, String)>,
    level: Level,
    title: &str,
    message: &str,
) {
    let Some((url, token)) = target else {
        return;
    };
    let mut req = client
        .post(url)
        .header("Title", title)
        .header("Priority", ntfy_priority(level).to_string());
    if !token.is_empty() {
        req = req.header("Authorization", format!("Bearer {token}"));
    }
    let res = req
        .body(message.to_string())
        .send()
        .await
        .and_then(reqwest::Response::error_for_status);

    if let Err(e) = res {
        // Write directly to stderr so failed notifications never re-enter tracing and recurse.
        eprintln!("Ntfy send failed: {e:#}");
    }
}

impl<S> Layer<S> for NotifyLayer
where
    S: Subscriber,
{
    fn on_event(&self, event: &Event<'_>, _ctx: tracing_subscriber::layer::Context<'_, S>) {
        let metadata = event.metadata();
        let level = *metadata.level();

        if level > Level::INFO || metadata.target().starts_with(module_path!()) {
            return;
        }

        let mut fields = StringVisitor::new();
        event.record(&mut fields);

        let title = format!("[{level}] {}", metadata.target());
        let _ = self.tx.send(NotifyCmd::Send {
            level,
            title,
            message: fields.0,
        });
    }
}

struct StringVisitor(String);

impl StringVisitor {
    fn new() -> Self {
        Self(String::new())
    }

    fn write_field(&mut self, name: &str, value: impl Display) {
        if !self.0.is_empty() {
            self.0.push_str(", ");
        }
        if name == "message" {
            let _ = write!(self.0, "{value}");
        } else {
            let _ = write!(self.0, "{name}: {value}");
        }
    }
}

impl tracing::field::Visit for StringVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn fmt::Debug) {
        struct DebugDisplay<'a>(&'a dyn fmt::Debug);
        impl Display for DebugDisplay<'_> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Debug::fmt(self.0, f)
            }
        }
        self.write_field(field.name(), DebugDisplay(value));
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.write_field(field.name(), value);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use tracing_subscriber::layer::SubscriberExt;

    use super::*;

    struct CaptureLayer(Arc<Mutex<Vec<String>>>);

    impl<S: Subscriber> Layer<S> for CaptureLayer {
        fn on_event(&self, event: &Event<'_>, _ctx: tracing_subscriber::layer::Context<'_, S>) {
            let mut visitor = StringVisitor::new();
            event.record(&mut visitor);
            self.0.lock().unwrap().push(visitor.0);
        }
    }

    #[test]
    fn disabled_when_urls_or_gotify_token_missing() {
        assert!(NotifyLayer::try_new("", "", "", "").unwrap().is_none());
        assert!(NotifyLayer::try_new("https://gotify.example", "", "", "").unwrap().is_none());
    }

    #[tokio::test]
    async fn flush_succeeds_when_enabled() {
        let (layer, handle) = NotifyLayer::try_new("", "", "http://127.0.0.1:9/topic", "")
            .unwrap()
            .expect("ntfy layer should be created");
        drop(layer);
        handle.flush().await;
    }

    #[test]
    fn priority_mappings() {
        assert_eq!(gotify_priority(Level::ERROR), 10);
        assert_eq!(gotify_priority(Level::WARN), 7);
        assert_eq!(gotify_priority(Level::INFO), 5);
        assert_eq!(ntfy_priority(Level::ERROR), 5);
        assert_eq!(ntfy_priority(Level::WARN), 4);
        assert_eq!(ntfy_priority(Level::INFO), 3);
    }

    #[test]
    fn visitor_formats_message_and_extra_fields() {
        let captured = Arc::new(Mutex::new(Vec::new()));
        let subscriber = tracing_subscriber::registry().with(CaptureLayer(captured.clone()));
        tracing::subscriber::with_default(subscriber, || {
            tracing::info!("Download completed");
            tracing::warn!(symbol = "BTCUSDT", code = 404, "missing data");
        });

        let messages = captured.lock().unwrap();
        assert_eq!(messages[0], "Download completed");
        assert_eq!(messages[1], "missing data, symbol: BTCUSDT, code: 404");
    }
}

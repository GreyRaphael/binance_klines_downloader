mod config;
mod downloader;
mod notify;

use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::{Context, Result};
use chrono::{Datelike, Duration, Utc};
use clap::{Parser, Subcommand, ValueEnum};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

use config::AppConfig;
use notify::NotifyLayer;

#[derive(Debug, Clone, ValueEnum)]
enum Frequency {
    Daily,
    Monthly,
}

impl std::fmt::Display for Frequency {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Frequency::Daily => write!(f, "daily"),
            Frequency::Monthly => write!(f, "monthly"),
        }
    }
}

#[derive(Parser)]
#[command(
    name = "binance_klines_downloader",
    version,
    about = "Binance Futures kline downloader: https://github.com/GreyRaphael/binance_klines_downloader.git"
)]
struct Cli {
    /// Path to configuration file (defaults to config.toml next to binary or in CWD)
    #[arg(short = 'c', long, global = true)]
    config: Option<PathBuf>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Download yesterday's daily data for all intervals
    ///
    /// Designed for external scheduler (cron / Task Scheduler).
    /// Configure to run daily at UTC 13:15.
    /// Built-in retry: 5 attempts with 180s backoff per symbol.
    DailyScheduler,

    /// Download previous month's monthly data for all intervals
    ///
    /// Designed for external scheduler (cron / Task Scheduler).
    /// Configure to run on the 3rd of each month at UTC 00:00.
    /// Built-in retry: 5 attempts with 180s backoff per symbol.
    MonthlyScheduler,

    /// Manual download
    ///
    /// Downloads for all intervals defined in config.toml.
    Download {
        /// Frequency: daily or monthly
        #[arg(long, short = 'f', value_enum)]
        frequency: Frequency,

        /// Date to download (daily: 2026-05-26, monthly: 2026-04)
        #[arg(long, short = 'd')]
        date: String,
    },

    /// Backfill historical data by date range
    ///
    /// Downloads for all intervals defined in config.toml.
    /// Downloads monthly for complete months, daily for the last partial month.
    /// Example: -s 2022-10-03 -e 2025-03-10
    ///   monthly: 2022-10, 2022-11, ..., 2025-02
    ///   daily:   2025-03-01, ..., 2025-03-10
    Backfill {
        /// Start date (inclusive, e.g. 2022-10-03)
        #[arg(long, short = 's')]
        start: String,

        /// End date (inclusive, e.g. 2025-03-10)
        #[arg(long, short = 'e')]
        end: String,
    },
}

/// Get yesterday's date string (YYYY-MM-DD) in UTC.
fn yesterday_utc() -> String {
    (Utc::now() - Duration::days(1)).format("%Y-%m-%d").to_string()
}

/// Get previous month string (YYYY-MM) in UTC.
fn previous_month_utc() -> String {
    let now = Utc::now();
    let (y, m) = if now.month() == 1 {
        (now.year() - 1, 12)
    } else {
        (now.year(), now.month() - 1)
    };
    format!("{y}-{m:02}")
}

async fn dump_all(config: &AppConfig, frequency: &str, date: &str) -> Result<()> {
    for interval in &config.intervals {
        downloader::dump(config, frequency, interval, date)
            .await
            .with_context(|| format!("Error downloading {interval}"))?;
    }
    Ok(())
}

async fn run(config: &AppConfig, command: Commands) -> Result<()> {
    match command {
        Commands::DailyScheduler => {
            let date = yesterday_utc();
            tracing::debug!("DailyScheduler: downloading {date}");
            dump_all(config, "daily", &date).await?;
            tracing::info!("DailyScheduler completed");
        }
        Commands::MonthlyScheduler => {
            let month = previous_month_utc();
            tracing::debug!("MonthlyScheduler: downloading {month}");
            dump_all(config, "monthly", &month).await?;
            tracing::info!("MonthlyScheduler completed");
        }
        Commands::Download { frequency, date } => {
            let freq = frequency.to_string();
            tracing::debug!("Manual download: frequency={freq}, date={date}");
            dump_all(config, &freq, &date).await?;
            tracing::info!("Download completed");
        }
        Commands::Backfill { start, end } => {
            tracing::debug!("Backfill: start={start}, end={end}");
            for interval in &config.intervals {
                downloader::backfill(config, interval, &start, &end)
                    .await
                    .with_context(|| format!("Error backfilling {interval}"))?;
            }
            tracing::info!("Backfill completed");
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();

    let (config, config_warning) = match AppConfig::load(cli.config.as_deref()) {
        Ok(loaded) => loaded,
        Err(e) => {
            eprintln!("Error loading config: {e:#}");
            return ExitCode::FAILURE;
        }
    };

    let (file_layer, file_guard) = if config.log_dir.is_empty() {
        (None, None)
    } else {
        let file_appender = tracing_appender::rolling::daily(&config.log_dir, "app.log");
        let (non_blocking, guard) = tracing_appender::non_blocking(file_appender);
        (
            Some(
                tracing_subscriber::fmt::layer()
                    .with_writer(non_blocking)
                    .with_ansi(false),
            ),
            Some(guard),
        )
    };

    let (notify_layer, notify_handle) = match NotifyLayer::try_new(
        &config.gotify_url,
        &config.gotify_token,
        &config.ntfy_url,
        &config.ntfy_token,
    ) {
        Ok(Some((layer, handle))) => (Some(layer), Some(handle)),
        Ok(None) => (None, None),
        Err(e) => {
            eprintln!("Error initializing notification client: {e:#}");
            return ExitCode::FAILURE;
        }
    };

    let env_filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,binance_klines_downloader=debug"));

    tracing_subscriber::registry()
        .with(env_filter)
        .with(tracing_subscriber::fmt::layer())
        .with(file_layer)
        .with(notify_layer)
        .init();

    if let Some(warning) = config_warning {
        tracing::warn!("{warning}");
    }

    let result = run(&config, cli.command).await;
    if let Err(e) = &result {
        tracing::error!("{e:#}");
    }

    if let Some(handle) = notify_handle {
        handle.flush().await;
    }
    drop(file_guard);

    if result.is_ok() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

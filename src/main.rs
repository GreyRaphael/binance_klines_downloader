mod config;
mod downloader;
mod notify;

use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::Result;
use chrono::{Datelike, Duration, Utc};
use clap::{Parser, Subcommand};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

use config::AppConfig;
use downloader::{DownloadStats, Frequency};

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

/// Get yesterday's date string (`YYYY-MM-DD`) in UTC.
fn yesterday_utc() -> String {
    (Utc::now() - Duration::days(1))
        .format("%Y-%m-%d")
        .to_string()
}

fn previous_month(year: i32, month: u32) -> String {
    let (y, m) = if month == 1 {
        (year - 1, 12)
    } else {
        (year, month - 1)
    };
    format!("{y}-{m:02}")
}

/// Get previous month string (`YYYY-MM`) in UTC.
fn previous_month_utc() -> String {
    let now = Utc::now();
    previous_month(now.year(), now.month())
}

async fn run(config: &AppConfig, command: Commands) -> Result<(String, DownloadStats)> {
    match command {
        Commands::DailyScheduler => {
            let date = yesterday_utc();
            tracing::debug!("DailyScheduler: downloading {date}");
            let stats = downloader::dump(config, Frequency::Daily, &date).await?;
            Ok((format!("DailyScheduler ({date})"), stats))
        }
        Commands::MonthlyScheduler => {
            let month = previous_month_utc();
            tracing::debug!("MonthlyScheduler: downloading {month}");
            let stats = downloader::dump(config, Frequency::Monthly, &month).await?;
            Ok((format!("MonthlyScheduler ({month})"), stats))
        }
        Commands::Download { frequency, date } => {
            tracing::debug!("Manual download: frequency={frequency}, date={date}");
            let stats = downloader::dump(config, frequency, &date).await?;
            Ok((format!("Download ({frequency} {date})"), stats))
        }
        Commands::Backfill { start, end } => {
            tracing::debug!("Backfill: start={start}, end={end}");
            let stats = downloader::backfill(config, &start, &end).await?;
            Ok((format!("Backfill ({start}..{end})"), stats))
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();

    let config = match AppConfig::load(cli.config.as_deref()) {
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

    let env_filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,binance_klines_downloader=debug"));

    tracing_subscriber::registry()
        .with(env_filter)
        .with(tracing_subscriber::fmt::layer())
        .with(file_layer)
        .init();

    let exit_code = match run(&config, cli.command).await {
        Ok((label, stats)) if stats.skipped == 0 => {
            let msg = format!("{label} completed (saved: {})", stats.saved);
            tracing::info!("{msg}");
            notify::send(
                &config,
                notify::Level::Info,
                "[INFO] binance_klines_downloader",
                &msg,
            )
            .await;
            ExitCode::SUCCESS
        }
        Ok((label, stats)) => {
            let msg = format!(
                "{label} completed with 404 skips (saved: {}, skipped: {})",
                stats.saved, stats.skipped
            );
            tracing::warn!("{msg}");
            notify::send(
                &config,
                notify::Level::Warn,
                "[WARN] binance_klines_downloader",
                &msg,
            )
            .await;
            ExitCode::SUCCESS
        }
        Err(e) => {
            let msg = format!("{e:#}");
            tracing::error!("{msg}");
            notify::send(
                &config,
                notify::Level::Error,
                "[ERROR] binance_klines_downloader",
                &msg,
            )
            .await;
            ExitCode::FAILURE
        }
    };

    drop(file_guard);
    exit_code
}

#[cfg(test)]
mod tests {
    use super::previous_month;

    #[test]
    fn previous_month_handles_january_and_regular_months() {
        assert_eq!(previous_month(2026, 1), "2025-12");
        assert_eq!(previous_month(2026, 10), "2026-09");
        assert_eq!(previous_month(2026, 12), "2026-11");
    }
}

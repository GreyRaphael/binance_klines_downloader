use std::fmt;
use std::fs::{self, File};
use std::io::{Cursor, Read};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use anyhow::{Context, Result};
use chrono::{Datelike, Duration as ChronoDuration, NaiveDate};
use clap::ValueEnum;
use polars_core::prelude::{Column, DataType, PlSmallStr, Scalar, Schema, SchemaRef, SortMultipleOptions};
use polars_io::prelude::{CsvReadOptions, IpcCompression, IpcWriter, SerReader, SerWriter};
use reqwest::Client;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::config::AppConfig;

const DEFAULT_CONCURRENCY: usize = 16;
const MAX_ATTEMPTS: u32 = 5;
const RETRY_DELAY: Duration = Duration::from_secs(180);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(120);

const KLINE_SCHEMA_FIELDS: [(&str, DataType); 12] = [
    ("open_time", DataType::Int64),
    ("open", DataType::Float64),
    ("high", DataType::Float64),
    ("low", DataType::Float64),
    ("close", DataType::Float64),
    ("volume", DataType::Float64),
    ("close_time", DataType::Int64),
    ("quote_volume", DataType::Float64),
    ("count", DataType::Int64),
    ("taker_buy_volume", DataType::Float64),
    ("taker_buy_quote_volume", DataType::Float64),
    ("ignore", DataType::Int64),
];

/// Download frequency granularity supported by Binance Vision kline archives.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Frequency {
    Daily,
    Monthly,
}

impl Frequency {
    /// Return the lowercase path segment used in Binance Vision URLs.
    pub fn as_str(self) -> &'static str {
        match self {
            Frequency::Daily => "daily",
            Frequency::Monthly => "monthly",
        }
    }
}

impl fmt::Display for Frequency {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

fn kline_schema() -> SchemaRef {
    static SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| {
        Arc::new(Schema::from_iter(
            KLINE_SCHEMA_FIELDS
                .iter()
                .map(|(name, dt)| (PlSmallStr::from_static(name), dt.clone())),
        ))
    });
    Arc::clone(&SCHEMA)
}

fn kline_projection() -> Arc<Vec<usize>> {
    // Select columns 0..11, skipping the trailing unused "ignore" column.
    static PROJECTION: LazyLock<Arc<Vec<usize>>> = LazyLock::new(|| Arc::new((0..11).collect()));
    Arc::clone(&PROJECTION)
}

struct DownloadTask {
    frequency: Frequency,
    interval: String,
    symbol: String,
    date: String,
}

impl DownloadTask {
    fn url(&self) -> String {
        format!(
            "https://data.binance.vision/data/futures/um/{}/klines/{}/{}/{}-{}-{}.zip",
            self.frequency.as_str(),
            self.symbol,
            self.interval,
            self.symbol,
            self.interval,
            self.date
        )
    }

    fn output_path(&self, output_dir: &Path) -> PathBuf {
        output_dir
            .join(&self.interval)
            .join(&self.symbol)
            .join(format!("{}-{}-{}.ipc", self.symbol, self.interval, self.date))
    }
}

/// Concurrent downloader for Binance USD-M Futures kline archives.
pub struct Downloader {
    client: Client,
    config: AppConfig,
    concurrency: usize,
}

impl Downloader {
    /// Build a downloader reusing a single HTTP client with timeouts and optional proxy.
    pub fn new(config: AppConfig) -> Result<Self> {
        let mut builder = Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(REQUEST_TIMEOUT);

        if config.proxy.is_empty() {
            tracing::debug!("No proxy configured");
        } else {
            tracing::debug!("Using proxy: {}", config.proxy);
            builder = builder.proxy(reqwest::Proxy::all(&config.proxy)?);
        }

        Ok(Self {
            client: builder.build()?,
            config,
            concurrency: DEFAULT_CONCURRENCY,
        })
    }

    /// Validate date format matching the requested frequency (`YYYY-MM-DD` or `YYYY-MM`).
    pub fn validate_date(frequency: Frequency, date: &str) -> Result<()> {
        match frequency {
            Frequency::Daily => {
                let parsed = NaiveDate::parse_from_str(date, "%Y-%m-%d")
                    .with_context(|| format!("Invalid daily date '{date}' (expected YYYY-MM-DD)"))?;
                anyhow::ensure!(
                    parsed.format("%Y-%m-%d").to_string() == date,
                    "Invalid daily date '{date}' (expected YYYY-MM-DD)"
                );
            }
            Frequency::Monthly => {
                let parsed = NaiveDate::parse_from_str(&format!("{date}-01"), "%Y-%m-%d")
                    .with_context(|| format!("Invalid monthly date '{date}' (expected YYYY-MM)"))?;
                anyhow::ensure!(
                    parsed.format("%Y-%m").to_string() == date,
                    "Invalid monthly date '{date}' (expected YYYY-MM)"
                );
            }
        }
        Ok(())
    }

    /// Download and save kline data for a single date/month across all configured intervals and symbols.
    pub async fn dump(&self, frequency: Frequency, date: &str) -> Result<()> {
        Self::validate_date(frequency, date)?;

        let mut tasks = Vec::with_capacity(self.config.intervals.len() * self.config.symbols.len());
        for interval in &self.config.intervals {
            for symbol in &self.config.symbols {
                tasks.push(DownloadTask {
                    frequency,
                    interval: interval.clone(),
                    symbol: symbol.clone(),
                    date: date.to_string(),
                });
            }
        }

        tracing::debug!(
            "Starting {} download for date={date}, intervals={:?}, symbols={:?}",
            frequency,
            self.config.intervals,
            self.config.symbols
        );
        self.run_tasks(tasks).await
    }

    /// Backfill historical kline data for an inclusive `[start, end]` date range across all intervals.
    pub async fn backfill(&self, start: &str, end: &str) -> Result<()> {
        Self::validate_date(Frequency::Daily, start)?;
        Self::validate_date(Frequency::Daily, end)?;
        let start_date = NaiveDate::parse_from_str(start, "%Y-%m-%d")?;
        let end_date = NaiveDate::parse_from_str(end, "%Y-%m-%d")?;

        let schedule = generate_tasks(start_date, end_date)?;
        let mut tasks = Vec::with_capacity(
            self.config.intervals.len() * self.config.symbols.len() * schedule.len(),
        );
        for interval in &self.config.intervals {
            for symbol in &self.config.symbols {
                for (frequency, date) in &schedule {
                    tasks.push(DownloadTask {
                        frequency: *frequency,
                        interval: interval.clone(),
                        symbol: symbol.clone(),
                        date: date.clone(),
                    });
                }
            }
        }

        tracing::debug!(
            "Generated {} schedule entries ({} total tasks) for intervals={:?}, symbols={:?}",
            schedule.len(),
            tasks.len(),
            self.config.intervals,
            self.config.symbols
        );
        self.run_tasks(tasks).await
    }

    async fn run_tasks(&self, tasks: Vec<DownloadTask>) -> Result<()> {
        if tasks.is_empty() {
            return Ok(());
        }

        let total = tasks.len();
        let semaphore = Arc::new(Semaphore::new(self.concurrency));
        let output_dir = PathBuf::from(&self.config.output_dir);
        let mut join_set = JoinSet::new();

        for task in tasks {
            let client = self.client.clone();
            let sem = Arc::clone(&semaphore);
            let output_dir = output_dir.clone();

            join_set.spawn(async move {
                let _permit = sem.acquire().await.expect("semaphore closed unexpectedly");
                download_one(client, task, output_dir).await
            });
        }

        tracing::debug!("Spawned {total} download tasks (max {} concurrent)", self.concurrency);

        let mut first_error = None;
        while let Some(result) = join_set.join_next().await {
            match result {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    tracing::error!("Download failed: {e:#}");
                    if first_error.is_none() {
                        first_error = Some(e);
                    }
                }
                Err(e) => {
                    tracing::error!("Task panicked: {e:#}");
                    if first_error.is_none() {
                        first_error = Some(anyhow::anyhow!("Task panicked: {e:#}"));
                    }
                }
            }
        }

        if let Some(e) = first_error {
            return Err(e);
        }

        Ok(())
    }
}

/// Delete daily IPC files for a given month after a successful monthly download.
fn cleanup_daily_files(dir: &Path, symbol: &str, interval: &str, month: &str) {
    let prefix = format!("{symbol}-{interval}-{month}-");

    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };

    for entry in entries.flatten() {
        let path = entry.path();
        let is_ipc = path
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("ipc"));
        let matches_prefix = entry
            .file_name()
            .to_str()
            .is_some_and(|name| name.starts_with(&prefix));

        if is_ipc && matches_prefix {
            if let Err(e) = fs::remove_file(&path) {
                tracing::warn!("Failed to delete {}: {e:#}", path.display());
            } else {
                tracing::debug!("Deleted daily file: {}", path.display());
            }
        }
    }
}

/// Extract zipped CSV, transform columns, and atomically persist as ZSTD-compressed Arrow IPC.
fn process_and_save_ipc<B: AsRef<[u8]>>(
    zip_bytes: B,
    task: &DownloadTask,
    output_path: &Path,
) -> Result<()> {
    let cursor = Cursor::new(zip_bytes);
    let mut archive = ::zip::read::ZipArchive::new(cursor).context("Failed to open zip")?;
    let csv_bytes = {
        let mut file = archive.by_index(0).context("Zip archive is empty")?;
        let capacity = usize::try_from(file.size()).unwrap_or(0);
        let mut buf = Vec::with_capacity(capacity);
        file.read_to_end(&mut buf)?;
        buf
    };

    let has_header = csv_bytes.starts_with(b"open_time");
    let mut df = CsvReadOptions::default()
        .with_has_header(has_header)
        .with_schema(Some(kline_schema()))
        .with_projection(Some(kline_projection()))
        .into_reader_with_file_handle(Cursor::new(csv_bytes))
        .finish()?;

    df = df.sort(["open_time"], SortMultipleOptions::default())?;
    let sym = Column::new_scalar(
        PlSmallStr::from_static("symbol"),
        Scalar::from(PlSmallStr::from_str(&task.symbol)),
        df.height(),
    );
    df.with_column(sym)?;

    if let Some(parent) = output_path.parent() {
        fs::create_dir_all(parent)?;
    }

    let tmp_path = output_path.with_extension(format!("ipc.tmp.{}", std::process::id()));
    let write_res = (|| -> Result<()> {
        let mut file = File::create(&tmp_path)?;
        IpcWriter::new(&mut file)
            .with_compression(Some(IpcCompression::ZSTD(Default::default())))
            .finish(&mut df)?;
        Ok(())
    })();
    if let Err(e) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(e);
    }
    if let Err(e) = fs::rename(&tmp_path, output_path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(e.into());
    }

    tracing::debug!("Saved {} ({} rows)", output_path.display(), df.height());

    if task.frequency == Frequency::Monthly
        && let Some(parent) = output_path.parent()
    {
        cleanup_daily_files(parent, &task.symbol, &task.interval, &task.date);
    }

    Ok(())
}

/// Download one archive with retry on network/HTTP/body errors, then convert and save as IPC.
async fn download_one(client: Client, task: DownloadTask, output_dir: PathBuf) -> Result<()> {
    let url = task.url();
    let output_path = task.output_path(&output_dir);

    for attempt in 1..=MAX_ATTEMPTS {
        match client.get(&url).send().await {
            Ok(resp) if resp.status().is_success() => match resp.bytes().await {
                Ok(zip_bytes) => {
                    let symbol = task.symbol.clone();
                    let interval = task.interval.clone();
                    let date = task.date.clone();
                    return tokio::task::spawn_blocking(move || {
                        process_and_save_ipc(zip_bytes, &task, &output_path)
                    })
                    .await
                    .context("Blocking IPC task panicked")?
                    .with_context(|| format!("Failed to process {symbol} {interval} {date}"));
                }
                Err(e) => {
                    tracing::warn!(
                        "Attempt {attempt}/{MAX_ATTEMPTS}: {} {} {} body read error: {e:#}. Retrying in {}s...",
                        task.symbol,
                        task.interval,
                        task.date,
                        RETRY_DELAY.as_secs()
                    );
                }
            },
            Ok(resp) if resp.status() == reqwest::StatusCode::NOT_FOUND => {
                tracing::warn!(
                    "{} {} {}: HTTP 404 — data not available yet, skipping",
                    task.symbol,
                    task.interval,
                    task.date
                );
                return Ok(());
            }
            Ok(resp) => {
                tracing::warn!(
                    "Attempt {attempt}/{MAX_ATTEMPTS}: HTTP {} for {} {} {}. Retrying in {}s...",
                    resp.status(),
                    task.symbol,
                    task.interval,
                    task.date,
                    RETRY_DELAY.as_secs()
                );
            }
            Err(e) => {
                tracing::warn!(
                    "Attempt {attempt}/{MAX_ATTEMPTS}: {} {} {} network error: {e:#}. Retrying in {}s...",
                    task.symbol,
                    task.interval,
                    task.date,
                    RETRY_DELAY.as_secs()
                );
            }
        }
        if attempt < MAX_ATTEMPTS {
            tokio::time::sleep(RETRY_DELAY).await;
        }
    }

    anyhow::bail!(
        "Failed to download {} {} {} after {MAX_ATTEMPTS} attempts",
        task.symbol,
        task.interval,
        task.date
    )
}

/// Generate `(Frequency, date)` tasks for an inclusive `[start, end]` range.
///
/// Complete months use monthly archives; a partial trailing month or partial single month uses daily archives.
fn generate_tasks(start: NaiveDate, end: NaiveDate) -> Result<Vec<(Frequency, String)>> {
    anyhow::ensure!(
        start <= end,
        "Start date ({start}) must not be after end date ({end})"
    );

    let mut tasks = Vec::new();
    let mut current = NaiveDate::from_ymd_opt(start.year(), start.month(), 1).unwrap();

    while current <= end {
        let next_month = if current.month() == 12 {
            NaiveDate::from_ymd_opt(current.year() + 1, 1, 1).unwrap()
        } else {
            NaiveDate::from_ymd_opt(current.year(), current.month() + 1, 1).unwrap()
        };
        let last_day = next_month - ChronoDuration::days(1);

        let is_end_month = current.year() == end.year() && current.month() == end.month();
        let is_same_month =
            is_end_month && current.year() == start.year() && current.month() == start.month();
        let is_partial = (is_end_month && end < last_day) || (is_same_month && start.day() > 1);

        if is_partial {
            let mut day = if is_same_month { start } else { current };
            while day <= end {
                tasks.push((Frequency::Daily, day.format("%Y-%m-%d").to_string()));
                day += ChronoDuration::days(1);
            }
        } else {
            tasks.push((Frequency::Monthly, current.format("%Y-%m").to_string()));
        }

        current = next_month;
    }

    Ok(tasks)
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::sync::atomic::{AtomicU64, Ordering};

    use polars_io::prelude::IpcReader;
    use zip::CompressionMethod;
    use zip::write::{SimpleFileOptions, ZipWriter};

    use super::*;

    fn temp_test_dir(label: &str) -> PathBuf {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "binance_klines_downloader_test_{label}_{}_{}",
            std::process::id(),
            id
        ));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn make_zip_bytes(filename: &str, content: &str) -> Vec<u8> {
        let mut buf = Cursor::new(Vec::new());
        {
            let mut writer = ZipWriter::new(&mut buf);
            let options =
                SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
            writer.start_file(filename, options).unwrap();
            writer.write_all(content.as_bytes()).unwrap();
            writer.finish().unwrap();
        }
        buf.into_inner()
    }

    fn d(y: i32, m: u32, day: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(y, m, day).unwrap()
    }

    #[test]
    fn generate_tasks_same_month_partial_to_month_end() {
        let tasks = generate_tasks(d(2026, 5, 15), d(2026, 5, 31)).unwrap();
        assert_eq!(tasks.len(), 17);
        assert_eq!(tasks[0], (Frequency::Daily, "2026-05-15".to_string()));
        assert_eq!(tasks[16], (Frequency::Daily, "2026-05-31".to_string()));
    }

    #[test]
    fn generate_tasks_same_month_full_month() {
        let tasks = generate_tasks(d(2026, 5, 1), d(2026, 5, 31)).unwrap();
        assert_eq!(tasks, vec![(Frequency::Monthly, "2026-05".to_string())]);
    }

    #[test]
    fn generate_tasks_same_month_partial_from_first() {
        let tasks = generate_tasks(d(2026, 5, 1), d(2026, 5, 3)).unwrap();
        assert_eq!(
            tasks,
            vec![
                (Frequency::Daily, "2026-05-01".to_string()),
                (Frequency::Daily, "2026-05-02".to_string()),
                (Frequency::Daily, "2026-05-03".to_string()),
            ]
        );
    }

    #[test]
    fn generate_tasks_multi_month_with_partial_tail() {
        let tasks = generate_tasks(d(2022, 10, 3), d(2025, 3, 10)).unwrap();
        assert_eq!(tasks[0], (Frequency::Monthly, "2022-10".to_string()));
        assert_eq!(tasks[28], (Frequency::Monthly, "2025-02".to_string()));
        assert_eq!(tasks[29], (Frequency::Daily, "2025-03-01".to_string()));
        assert_eq!(tasks[38], (Frequency::Daily, "2025-03-10".to_string()));
        assert_eq!(tasks.len(), 29 + 10);
    }

    #[test]
    fn generate_tasks_cross_year_and_leap_february() {
        let cross_year = generate_tasks(d(2025, 12, 10), d(2026, 1, 31)).unwrap();
        assert_eq!(
            cross_year,
            vec![
                (Frequency::Monthly, "2025-12".to_string()),
                (Frequency::Monthly, "2026-01".to_string()),
            ]
        );

        let leap_full = generate_tasks(d(2024, 2, 1), d(2024, 2, 29)).unwrap();
        assert_eq!(leap_full, vec![(Frequency::Monthly, "2024-02".to_string())]);

        let leap_partial = generate_tasks(d(2024, 2, 1), d(2024, 2, 28)).unwrap();
        assert_eq!(leap_partial.len(), 28);
        assert_eq!(leap_partial[0].0, Frequency::Daily);
    }

    #[test]
    fn generate_tasks_rejects_inverted_range() {
        assert!(generate_tasks(d(2026, 5, 10), d(2026, 5, 9)).is_err());
    }

    #[test]
    fn validate_date_enforces_exact_format() {
        assert!(Downloader::validate_date(Frequency::Daily, "2026-05-26").is_ok());
        assert!(Downloader::validate_date(Frequency::Daily, "2026-5-26").is_err());
        assert!(Downloader::validate_date(Frequency::Daily, "2026-05").is_err());

        assert!(Downloader::validate_date(Frequency::Monthly, "2026-05").is_ok());
        assert!(Downloader::validate_date(Frequency::Monthly, "2026-05-01").is_err());
        assert!(Downloader::validate_date(Frequency::Monthly, "2026-13").is_err());
    }

    #[test]
    fn process_and_save_ipc_handles_header_and_headerless_and_sorts() {
        let dir = temp_test_dir("ipc");

        let rows_with_header = "\
open_time,open,high,low,close,volume,close_time,quote_volume,count,taker_buy_volume,taker_buy_quote_volume,ignore
1700000600000,101.0,102.0,100.0,101.5,10.0,1700000899999,1015.0,5,6.0,609.0,0
1700000000000,100.0,101.0,99.0,100.5,20.0,1700000299999,2010.0,8,11.0,1105.5,0
";
        let rows_without_header = "\
1700000600000,101.0,102.0,100.0,101.5,10.0,1700000899999,1015.0,5,6.0,609.0,0
1700000000000,100.0,101.0,99.0,100.5,20.0,1700000299999,2010.0,8,11.0,1105.5,0
";

        for (idx, csv) in [rows_with_header, rows_without_header].iter().enumerate() {
            let task = DownloadTask {
                frequency: Frequency::Daily,
                interval: "5m".to_string(),
                symbol: "BTCUSDT".to_string(),
                date: format!("2026-05-0{}", idx + 1),
            };
            let output_path = task.output_path(&dir);
            let zip_bytes = make_zip_bytes("test.csv", csv);

            process_and_save_ipc(zip_bytes, &task, &output_path).unwrap();

            let mut file = File::open(&output_path).unwrap();
            let df = IpcReader::new(&mut file).finish().unwrap();

            assert_eq!(df.height(), 2);
            assert_eq!(df.width(), 12);
            assert!(df.column("ignore").is_err());

            let schema = df.schema();
            assert_eq!(schema.get("open_time"), Some(&DataType::Int64));
            assert_eq!(schema.get("open"), Some(&DataType::Float64));
            assert_eq!(schema.get("count"), Some(&DataType::Int64));
            assert_eq!(schema.get("symbol"), Some(&DataType::String));

            let open_times: Vec<i64> = df
                .column("open_time")
                .unwrap()
                .i64()
                .unwrap()
                .into_no_null_iter()
                .collect();
            assert_eq!(open_times, vec![1_700_000_000_000, 1_700_000_600_000]);

            let symbols: Vec<&str> = df
                .column("symbol")
                .unwrap()
                .str()
                .unwrap()
                .into_no_null_iter()
                .collect();
            assert_eq!(symbols, vec!["BTCUSDT", "BTCUSDT"]);

            let parent_entries: Vec<String> = fs::read_dir(output_path.parent().unwrap())
                .unwrap()
                .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
                .collect();
            assert!(!parent_entries.iter().any(|name| name.contains(".tmp.")));
        }

        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn cleanup_daily_files_only_removes_matching_month() {
        let dir = temp_test_dir("cleanup");
        let files = [
            "BTCUSDT-5m-2026-05-01.ipc",
            "BTCUSDT-5m-2026-05-02.ipc",
            "BTCUSDT-5m-2026-04-30.ipc",
            "BTCUSDT-15m-2026-05-01.ipc",
            "ETHUSDT-5m-2026-05-01.ipc",
            "BTCUSDT-5m-2026-05.ipc",
            "BTCUSDT-5m-2026-05-01.txt",
        ];
        for name in files {
            File::create(dir.join(name)).unwrap();
        }

        cleanup_daily_files(&dir, "BTCUSDT", "5m", "2026-05");

        assert!(!dir.join("BTCUSDT-5m-2026-05-01.ipc").exists());
        assert!(!dir.join("BTCUSDT-5m-2026-05-02.ipc").exists());
        assert!(dir.join("BTCUSDT-5m-2026-04-30.ipc").exists());
        assert!(dir.join("BTCUSDT-15m-2026-05-01.ipc").exists());
        assert!(dir.join("ETHUSDT-5m-2026-05-01.ipc").exists());
        assert!(dir.join("BTCUSDT-5m-2026-05.ipc").exists());
        assert!(dir.join("BTCUSDT-5m-2026-05-01.txt").exists());

        fs::remove_dir_all(&dir).unwrap();
    }
}

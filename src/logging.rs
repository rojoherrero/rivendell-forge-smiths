use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use chrono::{NaiveDate, Utc};
use tracing_subscriber::fmt::MakeWriter;

type DateClock = Box<dyn Fn() -> NaiveDate + Send + Sync>;

struct DailyFileState {
    current_date: NaiveDate,
    file: File,
}

/// Concurrency-safe writer that appends log lines to `<dir>/<prefix>-YYYY-MM-DD.log`
/// (UTC) and rolls over automatically when the UTC date changes.
pub struct DailyFileWriter {
    dir: PathBuf,
    prefix: String,
    clock: DateClock,
    state: Mutex<DailyFileState>,
}

impl DailyFileWriter {
    pub fn new(dir: impl Into<PathBuf>, prefix: impl Into<String>) -> io::Result<Self> {
        Self::with_clock(dir, prefix, Box::new(|| Utc::now().date_naive()))
    }

    pub fn with_clock(
        dir: impl Into<PathBuf>,
        prefix: impl Into<String>,
        clock: DateClock,
    ) -> io::Result<Self> {
        let dir = dir.into();
        let prefix = prefix.into();
        fs::create_dir_all(&dir)?;

        let today = (clock)();
        let file = open_log_file(&dir, &prefix, today)?;

        Ok(Self {
            dir,
            prefix,
            clock,
            state: Mutex::new(DailyFileState {
                current_date: today,
                file,
            }),
        })
    }

    fn write_all_bytes(&self, buf: &[u8]) -> io::Result<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("daily log writer mutex poisoned"))?;

        let today = (self.clock)();
        if state.current_date != today {
            state.file = open_log_file(&self.dir, &self.prefix, today)?;
            state.current_date = today;
        }

        state.file.write_all(buf)
    }

    fn flush_file(&self) -> io::Result<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("daily log writer mutex poisoned"))?;
        state.file.flush()
    }
}

fn open_log_file(dir: &Path, prefix: &str, date: NaiveDate) -> io::Result<File> {
    let filename = format!("{prefix}-{}.log", date.format("%Y-%m-%d"));
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join(filename))
}

/// `MakeWriter` that tees every formatted tracing event to both `stdout` and a
/// `DailyFileWriter`.
#[derive(Clone)]
pub struct StdoutAndDailyFile {
    file: Arc<DailyFileWriter>,
}

impl StdoutAndDailyFile {
    pub fn new(file: DailyFileWriter) -> Self {
        Self {
            file: Arc::new(file),
        }
    }
}

pub struct TeeWriter {
    stdout: io::Stdout,
    file: Arc<DailyFileWriter>,
}

impl Write for TeeWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.stdout.write_all(buf)?;
        self.file.write_all_bytes(buf)?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.stdout.flush()?;
        self.file.flush_file()
    }
}

impl<'a> MakeWriter<'a> for StdoutAndDailyFile {
    type Writer = TeeWriter;

    fn make_writer(&'a self) -> Self::Writer {
        TeeWriter {
            stdout: io::stdout(),
            file: Arc::clone(&self.file),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};
    use uuid::Uuid;

    #[test]
    fn rolls_over_at_utc_midnight() {
        let dir = std::env::temp_dir().join(format!("smiths-log-test-{}", Uuid::new_v4()));
        let day = Arc::new(AtomicU32::new(13));
        let day_clock = Arc::clone(&day);

        let writer = DailyFileWriter::with_clock(
            &dir,
            "smiths",
            Box::new(move || {
                NaiveDate::from_ymd_opt(2026, 12, day_clock.load(Ordering::SeqCst))
                    .expect("valid test date")
            }),
        )
        .expect("init daily writer");

        writer
            .write_all_bytes(b"{\"msg\":\"day1-a\"}\n")
            .expect("write day1-a");
        writer
            .write_all_bytes(b"{\"msg\":\"day1-b\"}\n")
            .expect("write day1-b");

        day.store(14, Ordering::SeqCst);
        writer
            .write_all_bytes(b"{\"msg\":\"day2-a\"}\n")
            .expect("write day2-a");
        writer.flush_file().expect("flush");

        let day1 = fs::read_to_string(dir.join("smiths-2026-12-13.log")).expect("read day1");
        assert_eq!(day1, "{\"msg\":\"day1-a\"}\n{\"msg\":\"day1-b\"}\n");

        let day2 = fs::read_to_string(dir.join("smiths-2026-12-14.log")).expect("read day2");
        assert_eq!(day2, "{\"msg\":\"day2-a\"}\n");

        let _ = fs::remove_dir_all(&dir);
    }
}

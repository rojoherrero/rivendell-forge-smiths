use std::fs;
use std::io::Write;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

use chrono::NaiveDate;
use tracing_subscriber::fmt::MakeWriter;
use uuid::Uuid;

use crate::logging::{DailyFileWriter, StdoutAndDailyFile};

#[test]
fn daily_file_writer_and_tee_writer_roll_over_and_handle_errors() {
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

    let tee = StdoutAndDailyFile::new(writer);
    {
        let mut handle = tee.make_writer();
        handle.write_all(b"{\"msg\":\"day1-a\"}\n").unwrap();
        handle.write_all(b"{\"msg\":\"day1-b\"}\n").unwrap();
        handle.flush().unwrap();
    }

    day.store(14, Ordering::SeqCst);
    {
        let mut handle = tee.make_writer();
        handle.write_all(b"{\"msg\":\"day2-a\"}\n").unwrap();
        handle.flush().unwrap();
    }

    let day1 = fs::read_to_string(dir.join("smiths-2026-12-13.log")).expect("read day1");
    assert_eq!(day1, "{\"msg\":\"day1-a\"}\n{\"msg\":\"day1-b\"}\n");

    let day2 = fs::read_to_string(dir.join("smiths-2026-12-14.log")).expect("read day2");
    assert_eq!(day2, "{\"msg\":\"day2-a\"}\n");

    // DailyFileWriter::new exercises default UTC clock
    let default_writer = DailyFileWriter::new(&dir, "smiths-default");
    assert!(default_writer.is_ok());

    // Opening a log directory where a regular file already exists fails cleanly
    let blocking_file = dir.join("not-a-dir");
    fs::write(&blocking_file, b"x").unwrap();
    assert!(DailyFileWriter::new(&blocking_file, "smiths").is_err());

    let _ = fs::remove_dir_all(&dir);
}

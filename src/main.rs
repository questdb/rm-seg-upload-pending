use rayon::prelude::*;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

fn find_wal_dirs(table_dir: &Path) -> Result<Vec<PathBuf>, std::io::Error> {
    let entries = fs::read_dir(table_dir)?;

    let mut wal_dirs = Vec::new();
    for entry in entries {
        let entry = match entry {
            Ok(e) => e,
            Err(e) => {
                eprintln!("WARN: skipping entry: {e}");
                continue;
            }
        };
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with("wal")
            && name["wal".len()..].parse::<u32>().is_ok()
            && entry.file_type().map(|ft| ft.is_dir()).unwrap_or(false)
        {
            wal_dirs.push(entry.path());
        }
    }
    Ok(wal_dirs)
}

fn process_wal_dir(wal_dir: &Path, dry_run: bool, removed: &AtomicU64, errors: &AtomicU64) {
    let segments = match fs::read_dir(wal_dir) {
        Ok(entries) => entries,
        Err(e) => {
            eprintln!("WARN: cannot read {}: {e}", wal_dir.display());
            errors.fetch_add(1, Ordering::Relaxed);
            return;
        }
    };

    for entry in segments {
        let entry = match entry {
            Ok(e) => e,
            Err(e) => {
                eprintln!("WARN: skipping segment entry in {}: {e}", wal_dir.display());
                errors.fetch_add(1, Ordering::Relaxed);
                continue;
            }
        };

        if !entry.file_type().map(|ft| ft.is_dir()).unwrap_or(false) {
            continue;
        }

        let name = entry.file_name();
        if name.to_string_lossy().parse::<u32>().is_err() {
            continue;
        }

        let pending = entry.path().join(".pending").join("upload.pending");

        if dry_run {
            if pending.exists() {
                removed.fetch_add(1, Ordering::Relaxed);
            }
        } else {
            match fs::remove_file(&pending) {
                Ok(()) => {
                    removed.fetch_add(1, Ordering::Relaxed);
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    eprintln!("ERROR: {}: {e}", pending.display());
                    errors.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }
}

const KNOWN_FLAGS: &[&str] = &["--dry-run", "--threads"];

fn run(args: &[String]) -> ExitCode {
    let dry_run = args.iter().any(|a| a == "--dry-run");

    // Reject unknown flags.
    for arg in &args[1..] {
        if arg.starts_with("--") {
            let flag = arg.split('=').next().unwrap();
            if !KNOWN_FLAGS.contains(&flag) {
                eprintln!("ERROR: unknown flag: {arg}");
                eprintln!("Usage: rm_wal_segments_pending <table_dir> [--dry-run] [--threads=N]");
                return ExitCode::from(2);
            }
        }
    }

    // Parse --threads=N.
    let mut threads: usize = 12;
    for arg in &args[1..] {
        if let Some(val) = arg.strip_prefix("--threads=") {
            match val.parse::<usize>() {
                Ok(n) if n > 0 => threads = n,
                _ => {
                    eprintln!("ERROR: --threads requires a positive integer, got: {val}");
                    return ExitCode::from(2);
                }
            }
        }
    }

    let positional: Vec<&String> = args.iter().filter(|a| !a.starts_with("--")).collect();

    if positional.len() < 2 {
        eprintln!("Usage: rm_wal_segments_pending <table_dir> [--dry-run] [--threads=N]");
        return ExitCode::from(2);
    }

    let table_dir = Path::new(&positional[1]);
    if !table_dir.is_dir() {
        eprintln!("ERROR: {} is not a directory", table_dir.display());
        return ExitCode::FAILURE;
    }

    let wal_dirs = match find_wal_dirs(table_dir) {
        Ok(dirs) => dirs,
        Err(e) => {
            eprintln!("ERROR: cannot read {}: {e}", table_dir.display());
            return ExitCode::FAILURE;
        }
    };

    if wal_dirs.is_empty() {
        eprintln!("No WAL directories found in {}", table_dir.display());
        return ExitCode::SUCCESS;
    }

    let action = if dry_run { "Counting" } else { "Removing" };
    eprintln!(
        "{action} upload.pending files across {} WAL directories using {threads} threads",
        wal_dirs.len()
    );

    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(threads)
        .build()
        .expect("failed to create thread pool");

    let removed = AtomicU64::new(0);
    let errors = AtomicU64::new(0);
    let done = AtomicBool::new(false);

    let verb = if dry_run { "found" } else { "removed" };

    // Progress monitor: log every second.
    std::thread::scope(|s| {
        s.spawn(|| {
            let mut prev = 0u64;
            loop {
                std::thread::sleep(Duration::from_secs(1));
                if done.load(Ordering::Relaxed) {
                    break;
                }
                let current = removed.load(Ordering::Relaxed);
                let rate = current - prev;
                prev = current;
                eprintln!("  {verb} {current} files ({rate}/s)");
            }
        });

        pool.install(|| {
            wal_dirs
                .par_iter()
                .for_each(|wal_dir| process_wal_dir(wal_dir, dry_run, &removed, &errors));
        });

        done.store(true, Ordering::Relaxed);
    });

    let total_removed = removed.load(Ordering::Relaxed);
    let total_errors = errors.load(Ordering::Relaxed);

    eprintln!("Done: {verb} {total_removed} upload.pending files, {total_errors} errors");

    if total_errors > 0 {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().collect();
    run(&args)
}

use rayon::prelude::*;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

fn find_table_dirs(db_root: &Path) -> Result<Vec<PathBuf>, std::io::Error> {
    let mut table_dirs = Vec::new();
    for entry in fs::read_dir(db_root)? {
        let entry = match entry {
            Ok(e) => e,
            Err(e) => {
                eprintln!("WARN: skipping entry in db root: {e}");
                continue;
            }
        };
        let name = entry.file_name();
        if name.to_string_lossy().contains('~')
            && entry.file_type().map(|ft| ft.is_dir()).unwrap_or(false)
        {
            table_dirs.push(entry.path());
        }
    }
    Ok(table_dirs)
}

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
                eprintln!("Usage: rm_wal_segments_pending <db_root> [--dry-run] [--threads=N]");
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
        eprintln!("Usage: rm_wal_segments_pending <db_root> [--dry-run] [--threads=N]");
        return ExitCode::from(2);
    }

    let db_root = Path::new(&positional[1]);
    if !db_root.is_dir() {
        eprintln!("ERROR: {} is not a directory", db_root.display());
        return ExitCode::FAILURE;
    }

    let table_dirs = match find_table_dirs(db_root) {
        Ok(dirs) => dirs,
        Err(e) => {
            eprintln!("ERROR: cannot read {}: {e}", db_root.display());
            return ExitCode::FAILURE;
        }
    };

    if table_dirs.is_empty() {
        eprintln!("No table directories found in {}", db_root.display());
        return ExitCode::SUCCESS;
    }

    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(threads)
        .build()
        .expect("failed to create thread pool");

    let verb = if dry_run { "found" } else { "removed" };
    let grand_removed = AtomicU64::new(0);
    let grand_errors = AtomicU64::new(0);

    for table_dir in &table_dirs {
        let table_name = table_dir.file_name().unwrap_or_default().to_string_lossy();

        let wal_dirs = match find_wal_dirs(table_dir) {
            Ok(dirs) if dirs.is_empty() => continue,
            Ok(dirs) => dirs,
            Err(e) => {
                eprintln!("WARN: cannot read table dir {table_name}: {e}");
                grand_errors.fetch_add(1, Ordering::Relaxed);
                continue;
            }
        };

        let action = if dry_run { "Counting" } else { "Removing" };
        eprintln!(
            "[{table_name}] {action} upload.pending files across {} WAL directories using {threads} threads",
            wal_dirs.len()
        );

        let removed = AtomicU64::new(0);
        let errors = AtomicU64::new(0);
        let done = AtomicBool::new(false);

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
                    eprintln!("  [{table_name}] {verb} {current} files ({rate}/s)");
                }
            });

            pool.install(|| {
                wal_dirs
                    .par_iter()
                    .for_each(|wal_dir| process_wal_dir(wal_dir, dry_run, &removed, &errors));
            });

            done.store(true, Ordering::Relaxed);
        });

        let table_removed = removed.load(Ordering::Relaxed);
        let table_errors = errors.load(Ordering::Relaxed);

        if table_removed > 0 || table_errors > 0 {
            eprintln!("[{table_name}] done: {verb} {table_removed} files, {table_errors} errors");
        }

        grand_removed.fetch_add(table_removed, Ordering::Relaxed);
        grand_errors.fetch_add(table_errors, Ordering::Relaxed);
    }

    let total_removed = grand_removed.load(Ordering::Relaxed);
    let total_errors = grand_errors.load(Ordering::Relaxed);

    eprintln!(
        "\nDone: {verb} {total_removed} upload.pending files across {} tables, {total_errors} errors",
        table_dirs.len()
    );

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

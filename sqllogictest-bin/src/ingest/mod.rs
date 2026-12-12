pub mod diff;
pub mod duckdb;
pub mod report;
pub mod runner;
pub mod shim;
pub mod standard;

use std::path::{Path, PathBuf};

use anyhow::Result;
use clap::ValueEnum;
use sqllogictest::SortMode;

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum)]
pub enum Dialect {
    /// Automatically detect dialect from file path and content.
    Auto,
    /// Standard sqllogictest-rs format (RisingWave, DataFusion).
    Standard,
    /// Original SQLite sqllogictest format (allows inline `#` comments on `onlyif`/`skipif`, CRLF, `postgresql` label).
    Sqlite,
    /// DuckDB extended sqllogictest format (`loop`, `foreach`, `mode skip`, inline connection names, single-blank-line errors).
    Duckdb,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum ResolvedDialect {
    Standard,
    Sqlite,
    Duckdb,
}

impl ResolvedDialect {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Standard => "standard",
            Self::Sqlite => "sqlite",
            Self::Duckdb => "duckdb",
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum StepKind {
    Statement,
    Query,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum StepExpect {
    Ok,
    Error,
    Maybe,
}

#[derive(Clone, Debug)]
pub struct IngestStep {
    pub loc: String,
    pub connection: String,
    pub kind: StepKind,
    pub expect: StepExpect,
    pub sql: String,
    pub sort_mode: Option<SortMode>,
    pub query_label: Option<String>,
    pub expected_col_count: Option<usize>,
}

#[derive(Clone, Debug)]
pub enum IngestAction {
    Step(IngestStep),
    ConcurrentBatch {
        #[allow(dead_code)]
        loc: String,
        threads: Vec<Vec<IngestStep>>,
    },
    Reconnect {
        connection: String,
    },
    ResetLabel {
        label: String,
    },
    Sleep(std::time::Duration),
}

#[derive(Clone, Debug)]
pub struct ParsedCorpusFile {
    #[allow(dead_code)]
    pub path: PathBuf,
    pub dialect: ResolvedDialect,
    pub skip_reason: Option<String>,
    pub actions: Vec<IngestAction>,
    pub mode_skipped_steps: usize,
}

pub fn detect_dialect(path: &Path, content: &str, requested: Dialect) -> ResolvedDialect {
    match requested {
        Dialect::Standard => return ResolvedDialect::Standard,
        Dialect::Sqlite => return ResolvedDialect::Sqlite,
        Dialect::Duckdb => return ResolvedDialect::Duckdb,
        Dialect::Auto => {}
    }

    let path_str = path.to_string_lossy().to_lowercase();
    if path_str.contains("duckdb")
        || path_str.ends_with(".test_slow")
        || path_str.ends_with(".test_coverage")
    {
        // Note: DuckDB repo also contains `test/sqlite/select*.test_slow` which are SQLite tests,
        // DuckDB's parser handles them too, or we can inspect headers.
        if path_str.contains("test/sqlite/select") {
            return ResolvedDialect::Sqlite;
        }
        return ResolvedDialect::Duckdb;
    }
    if path_str.contains("sqlite") {
        return ResolvedDialect::Sqlite;
    }
    if path_str.ends_with(".slt") {
        return ResolvedDialect::Standard;
    }

    // Heuristic inspection of first 80 non-empty lines for `.test` files
    for line in content.lines().take(80) {
        let trimmed = line.trim();
        if trimmed.starts_with("# group:") || trimmed.starts_with("# name:") {
            return ResolvedDialect::Duckdb;
        }
        let first_tok = trimmed.split_whitespace().next().unwrap_or("");
        if matches!(
            first_tok,
            "require"
                | "require-env"
                | "loop"
                | "foreach"
                | "concurrentloop"
                | "concurrentforeach"
                | "mode"
                | "load"
                | "restart"
                | "tags"
                | "pragma"
        ) {
            return ResolvedDialect::Duckdb;
        }
        if (first_tok == "onlyif" || first_tok == "skipif") && trimmed.contains('#') {
            return ResolvedDialect::Sqlite;
        }
    }

    if path_str.ends_with(".test") {
        ResolvedDialect::Sqlite
    } else {
        ResolvedDialect::Standard
    }
}

pub fn parse_corpus_file(
    path: &Path,
    requested_dialect: Dialect,
    test_dir: &Path,
) -> Result<ParsedCorpusFile> {
    let raw = fs_err::read_to_string(path)?;
    // Normalize CRLF -> LF transparently in memory without touching disk
    let content = if raw.contains('\r') {
        raw.replace("\r\n", "\n").replace('\r', "\n")
    } else {
        raw
    };

    let dialect = detect_dialect(path, &content, requested_dialect);
    match dialect {
        ResolvedDialect::Standard => standard::parse_standard_file(path, &content, dialect, false),
        ResolvedDialect::Sqlite => standard::parse_standard_file(path, &content, dialect, true),
        ResolvedDialect::Duckdb => duckdb::parse_duckdb_file(path, &content, test_dir),
    }
}

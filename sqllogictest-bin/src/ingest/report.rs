use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use console::style;

#[derive(Clone, Debug, Default)]
pub struct FailureSample {
    pub loc: String,
    pub sqlstate: String,
    pub message: String,
    pub sql_preview: String,
}

#[derive(Clone, Debug, Default)]
pub struct FileIngestStats {
    pub file_path: String,
    pub dialect: String,
    pub skipped_file_reason: Option<String>,
    pub parse_error: Option<String>,
    pub duration: Duration,

    pub statements_ok: usize,
    pub queries_ok: usize,
    pub expected_errors_ok: usize,
    pub maybe_ok: usize,
    pub shim_noops: usize,
    pub mode_skipped: usize,

    pub pg_rejected_statements: usize,
    pub pg_rejected_queries: usize,
    pub unexpected_ok_on_error: usize,
    pub label_equivalence_mismatches: usize,

    pub sqlstate_counts: BTreeMap<String, usize>,
    pub failure_samples: Vec<FailureSample>,
}

impl FileIngestStats {
    pub fn total_absorbed(&self) -> usize {
        self.statements_ok + self.queries_ok + self.expected_errors_ok + self.maybe_ok
    }

    pub fn is_fully_clean(&self) -> bool {
        self.parse_error.is_none()
            && self.skipped_file_reason.is_none()
            && self.pg_rejected_statements == 0
            && self.pg_rejected_queries == 0
            && self.label_equivalence_mismatches == 0
    }
}

#[derive(Clone, Debug, Default)]
pub struct AggregateStats {
    pub files_total: usize,
    pub files_executed: usize,
    pub files_fully_clean: usize,
    pub files_skipped: usize,
    pub files_parse_error: usize,

    pub statements_ok: usize,
    pub queries_ok: usize,
    pub expected_errors_ok: usize,
    pub maybe_ok: usize,
    pub shim_noops: usize,
    pub mode_skipped: usize,

    pub pg_rejected_statements: usize,
    pub pg_rejected_queries: usize,
    pub unexpected_ok_on_error: usize,
    pub label_equivalence_mismatches: usize,

    pub skip_reasons: BTreeMap<String, usize>,
    pub sqlstate_counts: BTreeMap<String, usize>,
    pub samples_by_sqlstate: BTreeMap<String, Vec<FailureSample>>,
}

impl AggregateStats {
    pub fn merge_file(&mut self, f: &FileIngestStats) {
        self.files_total += 1;
        if let Some(reason) = &f.skipped_file_reason {
            self.files_skipped += 1;
            *self.skip_reasons.entry(reason.clone()).or_insert(0) += 1;
            return;
        }
        if f.parse_error.is_some() {
            self.files_parse_error += 1;
            return;
        }
        self.files_executed += 1;
        if f.is_fully_clean() {
            self.files_fully_clean += 1;
        }

        self.statements_ok += f.statements_ok;
        self.queries_ok += f.queries_ok;
        self.expected_errors_ok += f.expected_errors_ok;
        self.maybe_ok += f.maybe_ok;
        self.shim_noops += f.shim_noops;
        self.mode_skipped += f.mode_skipped;

        self.pg_rejected_statements += f.pg_rejected_statements;
        self.pg_rejected_queries += f.pg_rejected_queries;
        self.unexpected_ok_on_error += f.unexpected_ok_on_error;
        self.label_equivalence_mismatches += f.label_equivalence_mismatches;

        for (code, cnt) in &f.sqlstate_counts {
            *self.sqlstate_counts.entry(code.clone()).or_insert(0) += cnt;
        }
        for sample in &f.failure_samples {
            let entry = self
                .samples_by_sqlstate
                .entry(sample.sqlstate.clone())
                .or_default();
            if entry.len() < 3 {
                entry.push(sample.clone());
            }
        }
    }

    pub fn total_absorbed(&self) -> usize {
        self.statements_ok + self.queries_ok + self.expected_errors_ok + self.maybe_ok
    }

    pub fn total_rejected(&self) -> usize {
        self.pg_rejected_statements + self.pg_rejected_queries
    }

    pub fn absorption_rate_pct(&self) -> f64 {
        let denom = self.total_absorbed() + self.total_rejected();
        if denom == 0 {
            0.0
        } else {
            (self.total_absorbed() as f64) * 100.0 / (denom as f64)
        }
    }

    pub fn query_absorption_rate_pct(&self) -> f64 {
        let denom = self.queries_ok + self.pg_rejected_queries;
        if denom == 0 {
            0.0
        } else {
            (self.queries_ok as f64) * 100.0 / (denom as f64)
        }
    }
}

fn bucket_name(path_str: &str) -> String {
    let p = Path::new(path_str);
    let comps: Vec<String> = p
        .components()
        .filter_map(|c| match c {
            std::path::Component::Normal(s) => Some(s.to_string_lossy().to_string()),
            _ => None,
        })
        .collect();

    // Group nicely by corpus + top sub-category (e.g. `duckdb/aggregate`, `datafusion/test_files`, `risingwave/batch`, `sqlite/random`)
    for (i, c) in comps.iter().enumerate() {
        if c == "duckdb" {
            // `.../duckdb/test/sql/<category>/...`
            if comps.get(i + 1).map(|s| s.as_str()) == Some("test") {
                if let (Some(l2), Some(l3)) = (comps.get(i + 2), comps.get(i + 3)) {
                    if l2 == "sql" {
                        return format!("duckdb/sql/{l3}");
                    }
                    return format!("duckdb/{l2}");
                }
            }
        }
        if c == "datafusion" && comps.get(i + 1).map(|s| s.as_str()) == Some("sqllogictest") {
            return "datafusion/slt".to_string();
        }
        if c == "risingwave" {
            if let Some(sub) = comps.get(i + 2) {
                return format!("risingwave/{sub}");
            }
            return "risingwave".to_string();
        }
        if c == "sqlite" && comps.get(i + 1).map(|s| s.as_str()) == Some("test") {
            if let Some(sub) = comps.get(i + 2) {
                if sub.ends_with(".test") {
                    return "sqlite/top".to_string();
                }
                return format!("sqlite/{sub}");
            }
        }
    }

    p.parent()
        .map(|d| d.to_string_lossy().to_string())
        .unwrap_or_else(|| "root".to_string())
}

pub fn sqlstate_description(code: &str) -> &'static str {
    match code {
        "42601" => "syntax_error (dialect syntax sugar)",
        "42883" => "undefined_function (missing scalar/agg/table func)",
        "42704" => "undefined_object (missing type / GUC / operator)",
        "42P01" => "undefined_table (cascade from earlier failed CREATE TABLE)",
        "42703" => "undefined_column (dialect implicit column / struct field)",
        "42804" => "datatype_mismatch (strict PG typing vs implicit cast)",
        "42846" => "cannot_coerce (unsupported type cast)",
        "22P02" => "invalid_text_representation (literal parse difference)",
        "22003" => "numeric_value_out_of_range",
        "22007" => "invalid_datetime_format",
        "22012" => "division_by_zero",
        "0A000" => "feature_not_supported",
        "42803" => "grouping_error (functional dependency / non-grouped col)",
        "42P10" => "invalid_column_reference",
        "58P01" => "undefined_file (external CSV/Parquet path on server)",
        _ => "other",
    }
}

pub fn print_ingest_summary(results: &[FileIngestStats], elapsed: Duration) {
    let mut overall = AggregateStats::default();
    let mut by_bucket: BTreeMap<String, AggregateStats> = BTreeMap::new();

    for r in results {
        overall.merge_file(r);
        by_bucket
            .entry(bucket_name(&r.file_path))
            .or_default()
            .merge_file(r);
    }

    println!();
    println!(
        "{}",
        style("================ PostgreSQL Corpus Absorption Report ================")
            .cyan()
            .bold()
    );
    println!(
        "Elapsed: {:.2}s | Files: {} total ({} executed, {} 100%-clean, {} skipped, {} parse-err)",
        elapsed.as_secs_f64(),
        overall.files_total,
        overall.files_executed,
        overall.files_fully_clean,
        overall.files_skipped,
        overall.files_parse_error,
    );
    println!(
        "SQL Absorbed: {} / {} ({:.2}%) | Queries OK: {} / {} ({:.2}%) | Statements OK: {} | Expected Errors Matched: {} | Vendor No-ops: {}",
        style(overall.total_absorbed()).green().bold(),
        overall.total_absorbed() + overall.total_rejected(),
        overall.absorption_rate_pct(),
        style(overall.queries_ok).green().bold(),
        overall.queries_ok + overall.pg_rejected_queries,
        overall.query_absorption_rate_pct(),
        overall.statements_ok,
        overall.expected_errors_ok,
        overall.shim_noops,
    );
    if overall.label_equivalence_mismatches > 0 {
        println!(
            "DuckDB Query-Label Equivalence Mismatches on PG: {}",
            style(overall.label_equivalence_mismatches).yellow().bold()
        );
    }

    if by_bucket.len() > 1 {
        println!();
        println!(
            "{:<26} {:>7} {:>7} {:>10} {:>10} {:>9} {:>9}",
            "Category", "ExecF", "SkipF", "QueriesOK", "StmtsOK", "Rejected", "Absorb%"
        );
        println!("{}", "-".repeat(84));
        for (bucket, st) in &by_bucket {
            println!(
                "{:<26} {:>7} {:>7} {:>10} {:>10} {:>9} {:>8.1}%",
                bucket,
                st.files_executed,
                st.files_skipped,
                st.queries_ok,
                st.statements_ok,
                st.total_rejected(),
                st.absorption_rate_pct(),
            );
        }
    }

    if !overall.skip_reasons.is_empty() {
        println!();
        println!("{}", style("Top File-Level Skip Reasons:").dim().bold());
        let mut reasons: Vec<(&String, &usize)> = overall.skip_reasons.iter().collect();
        reasons.sort_by(|a, b| b.1.cmp(a.1));
        for (reason, cnt) in reasons.into_iter().take(10) {
            println!("  {:>5}x  {}", cnt, reason);
        }
    }

    if !overall.sqlstate_counts.is_empty() {
        println!();
        println!(
            "{}",
            style("Top PostgreSQL Rejection SQLSTATEs (with sample queries):")
                .yellow()
                .bold()
        );
        let mut codes: Vec<(&String, &usize)> = overall.sqlstate_counts.iter().collect();
        codes.sort_by(|a, b| b.1.cmp(a.1));
        for (code, cnt) in codes.into_iter().take(12) {
            println!(
                "  {} ({:>6}x) - {}",
                style(code).red().bold(),
                cnt,
                sqlstate_description(code)
            );
            if let Some(samples) = overall.samples_by_sqlstate.get(code) {
                for s in samples.iter().take(2) {
                    println!("      @ {} -> {}", s.loc, s.message);
                    println!("        SQL: {}", s.sql_preview);
                }
            }
        }
    }

    let parse_errs: Vec<&FileIngestStats> = results
        .iter()
        .filter(|r| r.parse_error.is_some())
        .collect();
    if !parse_errs.is_empty() {
        println!();
        println!(
            "{} ({} files):",
            style("Corpus Parse Errors").red().bold(),
            parse_errs.len()
        );
        for pe in parse_errs.iter().take(10) {
            println!(
                "  {} -> {}",
                pe.file_path,
                pe.parse_error.as_deref().unwrap_or("")
            );
        }
    }
    println!();
}

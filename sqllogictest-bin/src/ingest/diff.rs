use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::Result;
use console::style;
use futures::StreamExt;
use rand::distributions::DistString;
use sqllogictest::{AsyncDB, DBOutput, SortMode};
use sqllogictest_engines::postgres::PostgresSimple;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

use super::runner::{compact_sql_preview, connect_pg_with_schema, run_sql_with_watchdog};
use super::shim::{prepare_sql, ShimDecision, PG_COMPAT_PRELUDE_SQL};
use super::{parse_corpus_file, Dialect, IngestAction, StepKind};
use crate::DBConfig;

#[derive(Clone, Debug)]
pub struct DiffConfig {
    pub dialect: Dialect,
    pub enable_shim: bool,
    pub jobs: usize,
    pub statement_timeout_ms: u64,
    pub float_tol: f64,
    pub ignore_decimal_trailing_zeros: bool,
    pub check_yaap_hit: bool,
    pub dump_failures_dir: Option<PathBuf>,
    pub verbose: bool,
}

#[derive(Clone, Debug)]
pub enum DiffFailureKind {
    TargetError {
        target_sqlstate: String,
        target_msg: String,
    },
    TargetUnexpectedOk {
        base_sqlstate: String,
        base_msg: String,
    },
    ContentMismatch {
        reason: String,
        sample_diff: String,
    },
    OrderMismatch {
        sample_diff: String,
    },
}

impl DiffFailureKind {
    pub fn tag(&self) -> &'static str {
        match self {
            Self::TargetError { .. } => "TARGET_ERROR",
            Self::TargetUnexpectedOk { .. } => "TARGET_UNEXPECTED_OK",
            Self::ContentMismatch { .. } => "CONTENT_MISMATCH",
            Self::OrderMismatch { .. } => "ORDER_MISMATCH",
        }
    }
}

#[derive(Clone, Debug)]
pub struct DiffFailureRecord {
    pub loc: String,
    pub sql: String,
    pub kind: DiffFailureKind,
    pub repro_path: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct FileDiffStats {
    pub file_path: String,
    pub skipped_reason: Option<String>,
    pub parse_error: Option<String>,
    pub duration: Duration,

    pub statements_synced: usize,
    pub pg_rejected_skipped: usize,
    pub explain_skipped: usize,

    pub queries_matched: usize,
    pub runtime_errors_matched: usize,
    pub yaap_plan_hits: usize,
    pub pg_fallback_hits: usize,

    pub failures: Vec<DiffFailureRecord>,
}

fn is_explain_or_volatile_meta_sql(sql: &str) -> bool {
    if sql
        .trim_start()
        .split_whitespace()
        .next()
        .is_some_and(|tok| tok.eq_ignore_ascii_case("explain") || tok.eq_ignore_ascii_case("show"))
    {
        return true;
    }
    let lower = sql.to_ascii_lowercase();
    [
        "now()",
        "clock_timestamp()",
        "statement_timestamp()",
        "transaction_timestamp()",
        "current_timestamp",
        "localtimestamp",
        "localtime",
        "txid_current()",
        "pg_current_xact_id()",
        "pg_backend_pid()",
        "current_database()",
        "information_schema.",
        "pg_catalog.",
    ]
    .iter()
    .any(|pat| lower.contains(pat))
}

fn is_cluster_role_ddl(sql: &str) -> bool {
    let mut toks = sql.trim_start().split_whitespace();
    let Some(w1) = toks.next() else { return false };
    let Some(w2) = toks.next() else { return false };
    (w1.eq_ignore_ascii_case("create")
        || w1.eq_ignore_ascii_case("alter")
        || w1.eq_ignore_ascii_case("drop"))
        && (w2.eq_ignore_ascii_case("user")
            || w2.eq_ignore_ascii_case("role")
            || w2.eq_ignore_ascii_case("database"))
}

/// Runtime data / cardinality errors where we expect Target (`pg_yaap`) to also raise an error
/// rather than silently succeeding or crashing (`22xxx` data exception, `21000` scalar subquery cardinality).
fn is_runtime_data_error(sqlstate: &str) -> bool {
    sqlstate.starts_with("22") || sqlstate == "21000"
}

/// Detect whether top-level query specifies an `ORDER BY` outside trailing parentheses.
fn has_top_level_order_by(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let n = bytes.len();
    let mut depth = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    let mut i = 0;

    while i < n {
        let b = bytes[i];
        if b == b'\'' && !in_double {
            in_single = !in_single;
            i += 1;
            continue;
        }
        if b == b'"' && !in_single {
            in_double = !in_double;
            i += 1;
            continue;
        }
        if !in_single && !in_double {
            if b == b'(' {
                depth += 1;
            } else if b == b')' {
                depth = depth.saturating_sub(1);
            } else if depth == 0 && b.is_ascii_alphabetic() {
                let start = i;
                while i < n && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                let word = &sql[start..i];
                if word.eq_ignore_ascii_case("order") {
                    let mut j = i;
                    while j < n && bytes[j].is_ascii_whitespace() {
                        j += 1;
                    }
                    let k_start = j;
                    while j < n && bytes[j].is_ascii_alphabetic() {
                        j += 1;
                    }
                    if sql[k_start..j].eq_ignore_ascii_case("by") {
                        return true;
                    }
                }
                continue;
            }
        }
        i += 1;
    }
    false
}

fn is_neg_or_pos_zero(s: &str) -> bool {
    let t = s.trim();
    let stripped = t.strip_prefix('-').or_else(|| t.strip_prefix('+')).unwrap_or(t);
    if stripped.is_empty() {
        return false;
    }
    let mut saw_digit = false;
    let mut saw_dot = false;
    for ch in stripped.chars() {
        if ch == '0' {
            saw_digit = true;
        } else if ch == '.' && !saw_dot {
            saw_dot = true;
        } else {
            return false;
        }
    }
    saw_digit
}

/// Normalize a plain finite decimal string by stripping trailing fractional zeros
/// (e.g. `30.000` -> `30`, `1.2500` -> `1.25`, `-0.00` -> `0`).
/// Rejects zero-padded integer strings like `007` so TEXT values are not conflated with numbers.
fn normalize_decimal_trailing_zeros(s: &str) -> Option<String> {
    let t = s.trim();
    if t.is_empty() {
        return None;
    }
    let (neg, body) = if let Some(rest) = t.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = t.strip_prefix('+') {
        (false, rest)
    } else {
        (false, t)
    };
    if body.is_empty() {
        return None;
    }
    let (int_part, frac_part) = match body.split_once('.') {
        Some((i, f)) => (i, Some(f)),
        None => (body, None),
    };
    if int_part.is_empty() || !int_part.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if int_part.len() > 1 && int_part.starts_with('0') {
        return None;
    }
    let trimmed_frac = match frac_part {
        Some(f) => {
            if f.is_empty() || !f.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            let tf = f.trim_end_matches('0');
            if tf.is_empty() { None } else { Some(tf) }
        }
        None => None,
    };
    if int_part == "0" && trimmed_frac.is_none() {
        return Some("0".to_string());
    }
    let sign = if neg { "-" } else { "" };
    match trimmed_frac {
        Some(tf) => Some(format!("{sign}{int_part}.{tf}")),
        None => Some(format!("{sign}{int_part}")),
    }
}

fn cells_equal(a: &str, b: &str, float_tol: f64, ignore_decimal_trailing_zeros: bool) -> bool {
    if a == b {
        return true;
    }
    if ignore_decimal_trailing_zeros {
        if let (Some(na), Some(nb)) = (
            normalize_decimal_trailing_zeros(a),
            normalize_decimal_trailing_zeros(b),
        ) {
            if na == nb {
                return true;
            }
        }
    }
    // Handle `-0` / `-0.0` vs `0` / `0.0` ONLY when decimal scale lengths match (so NUMERIC scale mismatch `0.0` vs `0.00` is still caught when strict!)
    if is_neg_or_pos_zero(a) && is_neg_or_pos_zero(b) {
        let scale_a = a.split_once('.').map(|(_, frac)| frac.len()).unwrap_or(0);
        let scale_b = b.split_once('.').map(|(_, frac)| frac.len()).unwrap_or(0);
        if scale_a == scale_b {
            return true;
        }
    }

    if let (Ok(fa), Ok(fb)) = (a.parse::<f64>(), b.parse::<f64>()) {
        if fa.is_nan() && fb.is_nan() {
            return true;
        }
        if fa.is_infinite() || fb.is_infinite() {
            return fa == fb;
        }
        if float_tol > 0.0 {
            let diff = (fa - fb).abs();
            // When strict (`!ignore_decimal_trailing_zeros`), do NOT excuse exact `diff == 0.0`
            // when strings differ (e.g. `2.0` vs `2.00` NUMERIC scale mismatch).
            // When `ignore_decimal_trailing_zeros` is enabled, two fractional/scientific numbers
            // that agree beyond f64's 15-17 digits (e.g. 20-digit PG numeric_div vs 16-digit
            // fixed-width Decimal) have `diff == 0.0` in f64 and should match within `float_tol`.
            let has_frac_or_exp = a.contains('.')
                || b.contains('.')
                || a.contains('e')
                || a.contains('E')
                || b.contains('e')
                || b.contains('E');
            if diff > 0.0 || (ignore_decimal_trailing_zeros && has_frac_or_exp) {
                let scale = 1.0_f64.max(fa.abs()).max(fb.abs());
                if diff <= float_tol * scale {
                    return true;
                }
            }
        }
    }
    false
}

fn rows_equal_ordered(
    a: &[Vec<String>],
    b: &[Vec<String>],
    float_tol: f64,
    ignore_decimal_trailing_zeros: bool,
) -> bool {
    if a.len() != b.len() {
        return false;
    }
    for (ra, rb) in a.iter().zip(b.iter()) {
        if ra.len() != rb.len() {
            return false;
        }
        for (ca, cb) in ra.iter().zip(rb.iter()) {
            if !cells_equal(ca, cb, float_tol, ignore_decimal_trailing_zeros) {
                return false;
            }
        }
    }
    true
}

/// Canonical sort key for multiset row comparison so `-0.0`, trailing decimal zeros, and slight float ULP variations sort together.
fn canonical_cell_sort_key(
    s: &str,
    float_tol: f64,
    ignore_decimal_trailing_zeros: bool,
) -> String {
    if s == "NULL" {
        return "\x7fNULL".to_string();
    }
    if ignore_decimal_trailing_zeros {
        if let Some(norm) = normalize_decimal_trailing_zeros(s) {
            if float_tol > 0.0 && norm.contains('.') {
                if let Ok(f) = norm.parse::<f64>() {
                    if f.is_finite() {
                        return format!("{f:.7e}");
                    }
                }
            }
            return norm;
        }
    }
    if is_neg_or_pos_zero(s) {
        let scale = s.split_once('.').map(|(_, frac)| frac.len()).unwrap_or(0);
        if scale == 0 {
            return "0".to_string();
        }
        return format!("0.{}", "0".repeat(scale));
    }
    if float_tol > 0.0 && (s.contains('.') || s.contains('e') || s.contains('E')) {
        if let Ok(f) = s.parse::<f64>() {
            if f.is_nan() {
                return "NaN".to_string();
            }
            if f.is_finite() {
                // Round to 7 significant digits exclusively for sorting bucket ordering;
                // actual equality check still runs `cells_equal` with `float_tol`!
                return format!("{f:.7e}");
            }
        }
    }
    s.to_string()
}

fn sort_rows_canonically(
    rows: &[Vec<String>],
    float_tol: f64,
    ignore_decimal_trailing_zeros: bool,
) -> Vec<Vec<String>> {
    let mut keyed: Vec<(Vec<String>, Vec<String>)> = rows
        .iter()
        .map(|r| {
            let k = r
                .iter()
                .map(|c| canonical_cell_sort_key(c, float_tol, ignore_decimal_trailing_zeros))
                .collect();
            (k, r.clone())
        })
        .collect();
    keyed.sort_by(|a, b| a.0.cmp(&b.0));
    keyed.into_iter().map(|(_, r)| r).collect()
}

fn format_first_row_diff(
    a: &[Vec<String>],
    b: &[Vec<String>],
    float_tol: f64,
    ignore_decimal_trailing_zeros: bool,
) -> String {
    let max_len = a.len().max(b.len());
    for idx in 0..max_len {
        match (a.get(idx), b.get(idx)) {
            (Some(ra), Some(rb)) => {
                if ra.len() != rb.len()
                    || ra
                        .iter()
                        .zip(rb.iter())
                        .any(|(ca, cb)| !cells_equal(ca, cb, float_tol, ignore_decimal_trailing_zeros))
                {
                    return format!(
                        "row #{idx}: PG={:?} vs Target={:?}",
                        ra.join("\t"),
                        rb.join("\t")
                    );
                }
            }
            (Some(ra), None) => {
                return format!("row #{idx}: PG={:?} vs Target=<missing>", ra.join("\t"));
            }
            (None, Some(rb)) => {
                return format!("row #{idx}: PG=<missing> vs Target={:?}", rb.join("\t"));
            }
            (None, None) => break,
        }
    }
    "unknown diff".to_string()
}

pub enum CompareOutcome {
    Match,
    ContentMismatch { reason: String, sample_diff: String },
    OrderMismatch { sample_diff: String },
}

pub fn compare_result_sets(
    sql: &str,
    sort_mode: Option<SortMode>,
    base_rows: &[Vec<String>],
    target_rows: &[Vec<String>],
    float_tol: f64,
    ignore_decimal_trailing_zeros: bool,
) -> CompareOutcome {
    if base_rows.len() != target_rows.len() {
        return CompareOutcome::ContentMismatch {
            reason: format!(
                "row count mismatch: PG={} vs Target={}",
                base_rows.len(),
                target_rows.len()
            ),
            sample_diff: format_first_row_diff(
                base_rows,
                target_rows,
                float_tol,
                ignore_decimal_trailing_zeros,
            ),
        };
    }
    if let (Some(r0), Some(t0)) = (base_rows.first(), target_rows.first()) {
        if r0.len() != t0.len() {
            return CompareOutcome::ContentMismatch {
                reason: format!(
                    "column count mismatch: PG={} vs Target={}",
                    r0.len(),
                    t0.len()
                ),
                sample_diff: format_first_row_diff(
                    base_rows,
                    target_rows,
                    float_tol,
                    ignore_decimal_trailing_zeros,
                ),
            };
        }
    }

    if sort_mode == Some(SortMode::ValueSort) {
        let flat_a: Vec<Vec<String>> = base_rows
            .iter()
            .flat_map(|r| r.iter())
            .map(|v| vec![v.clone()])
            .collect();
        let flat_b: Vec<Vec<String>> = target_rows
            .iter()
            .flat_map(|r| r.iter())
            .map(|v| vec![v.clone()])
            .collect();
        let sa = sort_rows_canonically(&flat_a, float_tol, ignore_decimal_trailing_zeros);
        let sb = sort_rows_canonically(&flat_b, float_tol, ignore_decimal_trailing_zeros);
        if rows_equal_ordered(&sa, &sb, float_tol, ignore_decimal_trailing_zeros) {
            return CompareOutcome::Match;
        }
        return CompareOutcome::ContentMismatch {
            reason: "valuesort multiset mismatch".to_string(),
            sample_diff: format_first_row_diff(&sa, &sb, float_tol, ignore_decimal_trailing_zeros),
        };
    }

    // Fast path: exact row-order match
    if rows_equal_ordered(base_rows, target_rows, float_tol, ignore_decimal_trailing_zeros) {
        return CompareOutcome::Match;
    }

    // Check multiset (order-insensitive) match
    let sorted_base = sort_rows_canonically(base_rows, float_tol, ignore_decimal_trailing_zeros);
    let sorted_target =
        sort_rows_canonically(target_rows, float_tol, ignore_decimal_trailing_zeros);
    let multiset_matches = rows_equal_ordered(
        &sorted_base,
        &sorted_target,
        float_tol,
        ignore_decimal_trailing_zeros,
    );

    if multiset_matches {
        // If `.slt` explicitly asked for `rowsort`, or query has no top-level `ORDER BY`, multiset match = PASS!
        let require_strict_order =
            sort_mode != Some(SortMode::RowSort) && has_top_level_order_by(sql);
        if !require_strict_order {
            return CompareOutcome::Match;
        }
        return CompareOutcome::OrderMismatch {
            sample_diff: format_first_row_diff(
                base_rows,
                target_rows,
                float_tol,
                ignore_decimal_trailing_zeros,
            ),
        };
    }

    CompareOutcome::ContentMismatch {
        reason: "row values mismatch".to_string(),
        sample_diff: format_first_row_diff(
            &sorted_base,
            &sorted_target,
            float_tol,
            ignore_decimal_trailing_zeros,
        ),
    }
}

fn is_conn_broken_code(code: &str) -> bool {
    code == "CLIENT" || code == "57P01" || code == "57P02" || code == "57P03"
}

#[allow(clippy::too_many_arguments)]
async fn run_sql_resilient(
    conn: &mut PostgresSimple,
    db_cfg: &DBConfig,
    ws_db: &str,
    schema: &str,
    sql: &str,
    test_file: &Path,
    timeout_ms: u64,
    peer_rollback: Option<(&mut PostgresSimple, &str)>,
) -> std::result::Result<DBOutput<sqllogictest::DefaultColumnType>, (String, String)> {
    let res = run_sql_with_watchdog(conn, sql, test_file, timeout_ms).await;
    match res {
        Ok(out) => Ok(out),
        Err((code, _)) if code == "25P02" => {
            let _ = conn
                .run(&format!(
                    "ROLLBACK; SET search_path TO \"{schema}\", public;"
                ))
                .await;
            if let Some((peer_conn, peer_schema)) = peer_rollback {
                let _ = peer_conn
                    .run(&format!(
                        "ROLLBACK; SET search_path TO \"{peer_schema}\", public;"
                    ))
                    .await;
            }
            run_sql_with_watchdog(conn, sql, test_file, timeout_ms).await
        }
        Err((code, msg)) if is_conn_broken_code(&code) => {
            // Reconnect once in case a concurrent worker triggered PG crash-recovery,
            // then retry once to distinguish a sibling reset from a deterministic backend crash.
            tokio::time::sleep(Duration::from_millis(250)).await;
            if let Ok(new_c) =
                connect_pg_with_schema(db_cfg, ws_db, Some(schema), timeout_ms).await
            {
                *conn = new_c;
                let retry = run_sql_with_watchdog(conn, sql, test_file, timeout_ms).await;
                if let Err((ref c2, _)) = retry {
                    if is_conn_broken_code(c2) {
                        tokio::time::sleep(Duration::from_millis(250)).await;
                        if let Ok(rec) =
                            connect_pg_with_schema(db_cfg, ws_db, Some(schema), timeout_ms).await
                        {
                            *conn = rec;
                        }
                        return Err((
                            "BACKEND_CRASH".to_string(),
                            "backend terminated unexpectedly (likely SIGSEGV/SIGABRT)".to_string(),
                        ));
                    }
                }
                return retry;
            }
            Err((code, msg))
        }
        Err(other) => Err(other),
    }
}

async fn check_yaap_plan_used(
    target_conn: &mut PostgresSimple,
    sql: &str,
    test_file: &Path,
    timeout_ms: u64,
) -> Option<bool> {
    let trimmed = sql.trim_start();
    let first_tok = trimmed.split_whitespace().next().unwrap_or("");
    if !trimmed.starts_with('(')
        && !first_tok.eq_ignore_ascii_case("select")
        && !first_tok.eq_ignore_ascii_case("with")
        && !first_tok.eq_ignore_ascii_case("values")
        && !first_tok.eq_ignore_ascii_case("table")
    {
        return None;
    }
    let explain_sql = format!("EXPLAIN (COSTS OFF) {sql}");
    match run_sql_with_watchdog(target_conn, &explain_sql, test_file, timeout_ms).await {
        Ok(DBOutput::Rows { rows, .. }) => {
            let hit = rows.iter().any(|r| {
                r.iter().any(|line| {
                    line.contains("Planner: YAAP")
                        || line.contains("YAAP Physical Plan")
                        || line.contains("YaapPlan")
                })
            });
            Some(hit)
        }
        _ => None,
    }
}

fn dump_repro_slt(
    dump_dir: &Path,
    source_file: &Path,
    failure_idx: usize,
    loc: &str,
    setup_sqls: &[String],
    failing_sql: &str,
    base_rows: Option<&[Vec<String>]>,
    kind: &DiffFailureKind,
) -> Option<String> {
    fs_err::create_dir_all(dump_dir).ok()?;
    let stem = source_file
        .file_stem()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_else(|| "repro".to_string());
    let out_path = dump_dir.join(format!("{stem}_diff_{failure_idx}.slt"));

    let mut out = String::new();
    let _ = writeln!(out, "# Auto-generated differential reproducer");
    let _ = writeln!(out, "# Source: {loc}");
    let _ = writeln!(out, "# Failure Type: {} ({:?})", kind.tag(), kind);
    let _ = writeln!(out);

    for s in setup_sqls {
        let _ = writeln!(out, "statement ok\n{}\n", s.trim());
    }

    if let Some(rows) = base_rows {
        let col_cnt = rows.first().map(|r| r.len()).unwrap_or(1).max(1);
        let col_types = "T".repeat(col_cnt);
        let sort_flag = if has_top_level_order_by(failing_sql) {
            ""
        } else {
            " rowsort"
        };
        let _ = writeln!(out, "query {col_types}{sort_flag}\n{}", failing_sql.trim());
        let _ = writeln!(out, "----");
        for r in rows.iter().take(200) {
            let _ = writeln!(out, "{}", r.join("\t"));
        }
        let _ = writeln!(out);
    } else {
        let _ = writeln!(out, "statement error\n{}\n", failing_sql.trim());
    }

    fs_err::write(&out_path, out).ok()?;
    Some(out_path.to_string_lossy().to_string())
}

#[allow(clippy::too_many_arguments)]
async fn diff_one_file(
    path: PathBuf,
    base_ws_db: String,
    target_ws_db: String,
    base_db_cfg: DBConfig,
    target_db_cfg: DBConfig,
    diff_cfg: DiffConfig,
    cancel: CancellationToken,
) -> FileDiffStats {
    let start = Instant::now();
    let path_str = path.to_string_lossy().to_string();
    let mut stats = FileDiffStats {
        file_path: path_str,
        ..Default::default()
    };

    if cancel.is_cancelled() {
        stats.skipped_reason = Some("cancelled".to_string());
        return stats;
    }

    let temp_dir = match TempDir::new() {
        Ok(d) => d,
        Err(e) => {
            stats.parse_error = Some(format!("tempdir error: {e}"));
            return stats;
        }
    };

    let parsed = match parse_corpus_file(&path, diff_cfg.dialect, temp_dir.path()) {
        Ok(p) => p,
        Err(e) => {
            stats.parse_error = Some(e.to_string());
            stats.duration = start.elapsed();
            return stats;
        }
    };

    if let Some(reason) = parsed.skip_reason {
        stats.skipped_reason = Some(reason);
        stats.duration = start.elapsed();
        return stats;
    }

    if parsed.actions.is_empty() {
        stats.duration = start.elapsed();
        return stats;
    }

    let same_cluster = base_db_cfg.addrs == target_db_cfg.addrs;
    let rand_suffix: String = rand::distributions::Alphanumeric
        .sample_string(&mut rand::thread_rng(), 10)
        .to_lowercase();
    let base_schema = format!("slt_s_{rand_suffix}");
    let target_schema = format!("slt_s_{rand_suffix}");

    let mut base_default = match connect_pg_with_schema(
        &base_db_cfg,
        &base_ws_db,
        None,
        diff_cfg.statement_timeout_ms,
    )
    .await
    {
        Ok(c) => c,
        Err(e) => {
            stats.parse_error = Some(format!("Baseline PG connect error: {e}"));
            return stats;
        }
    };

    let mut target_default = match connect_pg_with_schema(
        &target_db_cfg,
        &target_ws_db,
        None,
        diff_cfg.statement_timeout_ms,
    )
    .await
    {
        Ok(c) => c,
        Err(e) => {
            base_default.shutdown().await;
            stats.parse_error = Some(format!("Target PG connect error: {e}"));
            return stats;
        }
    };

    if let Err(e) = base_default
        .run(&format!(
            "CREATE SCHEMA \"{base_schema}\"; SET search_path TO \"{base_schema}\", public;"
        ))
        .await
    {
        stats.parse_error = Some(format!("Baseline CREATE SCHEMA failed: {e}"));
        base_default.shutdown().await;
        target_default.shutdown().await;
        return stats;
    }

    if let Err(e) = target_default
        .run(&format!(
            "CREATE SCHEMA \"{target_schema}\"; SET search_path TO \"{target_schema}\", public;"
        ))
        .await
    {
        stats.parse_error = Some(format!("Target CREATE SCHEMA failed: {e}"));
        let _ = base_default
            .run(&format!("DROP SCHEMA IF EXISTS \"{base_schema}\" CASCADE;"))
            .await;
        base_default.shutdown().await;
        target_default.shutdown().await;
        return stats;
    }

    let mut base_conns: HashMap<String, (PostgresSimple, String)> = HashMap::new();
    let mut target_conns: HashMap<String, (PostgresSimple, String)> = HashMap::new();
    let mut base_schemas = vec![base_schema.clone()];
    let mut target_schemas = vec![target_schema.clone()];
    let mut setup_history: Vec<String> = Vec::new();

    base_conns.insert("default".to_string(), (base_default, base_schema.clone()));
    target_conns.insert(
        "default".to_string(),
        (target_default, target_schema.clone()),
    );

    for action in parsed.actions {
        if cancel.is_cancelled() {
            break;
        }
        match action {
            IngestAction::Sleep(dur) => {
                tokio::time::sleep(dur.min(Duration::from_millis(50))).await;
            }
            IngestAction::ResetLabel { .. } => {}
            IngestAction::Reconnect { connection } => {
                if let Some((mut old, _)) = base_conns.remove(&connection) {
                    old.shutdown().await;
                }
                if let Some((mut old, _)) = target_conns.remove(&connection) {
                    old.shutdown().await;
                }
            }
            IngestAction::ConcurrentBatch { .. } => {
                // Skip non-deterministic concurrent write stress loops during result diffing
            }
            IngestAction::Step(step) => {
                let sql_to_run = match prepare_sql(&step.sql, diff_cfg.enable_shim) {
                    ShimDecision::NoOp(_) => continue,
                    ShimDecision::Execute(s) => s,
                };

                if is_explain_or_volatile_meta_sql(&sql_to_run) {
                    stats.explain_skipped += 1;
                    continue;
                }

                let conn_key = if step.connection.is_empty() {
                    "default".to_string()
                } else {
                    step.connection.clone()
                };

                if !base_conns.contains_key(&conn_key) {
                    let sub_suffix = conn_key
                        .split_once(':')
                        .map(|(db_alias, _)| {
                            format!(
                                "_{}",
                                db_alias
                                    .chars()
                                    .filter(|c| c.is_ascii_alphanumeric())
                                    .collect::<String>()
                                    .to_lowercase()
                            )
                        })
                        .unwrap_or_default();
                    let bs = format!("{base_schema}{sub_suffix}");
                    let ts = format!("{target_schema}{sub_suffix}");

                    let Ok(mut bc) = connect_pg_with_schema(
                        &base_db_cfg,
                        &base_ws_db,
                        None,
                        diff_cfg.statement_timeout_ms,
                    )
                    .await
                    else {
                        continue;
                    };
                    let Ok(mut tc) = connect_pg_with_schema(
                        &target_db_cfg,
                        &target_ws_db,
                        None,
                        diff_cfg.statement_timeout_ms,
                    )
                    .await
                    else {
                        bc.shutdown().await;
                        continue;
                    };

                    if !base_schemas.contains(&bs) {
                        let _ = bc
                            .run(&format!("CREATE SCHEMA IF NOT EXISTS \"{bs}\";"))
                            .await;
                        base_schemas.push(bs.clone());
                    }
                    if !target_schemas.contains(&ts) {
                        let _ = tc
                            .run(&format!("CREATE SCHEMA IF NOT EXISTS \"{ts}\";"))
                            .await;
                        target_schemas.push(ts.clone());
                    }
                    let _ = bc
                        .run(&format!("SET search_path TO \"{bs}\", public;"))
                        .await;
                    let _ = tc
                        .run(&format!("SET search_path TO \"{ts}\", public;"))
                        .await;
                    base_conns.insert(conn_key.clone(), (bc, bs));
                    target_conns.insert(conn_key.clone(), (tc, ts));
                }

                let (b_conn, b_schema) = base_conns.get_mut(&conn_key).unwrap();
                let (t_conn, t_schema) = target_conns.get_mut(&conn_key).unwrap();

                match step.kind {
                    StepKind::Statement => {
                        let b_res = run_sql_resilient(
                            b_conn,
                            &base_db_cfg,
                            &base_ws_db,
                            b_schema,
                            &sql_to_run,
                            &path,
                            diff_cfg.statement_timeout_ms,
                            Some((t_conn, t_schema.as_str())),
                        )
                        .await;

                        if b_res.is_ok() {
                            if same_cluster && is_cluster_role_ddl(&sql_to_run) {
                                stats.statements_synced += 1;
                                continue;
                            }
                            // Mirror valid PG setup statement onto Target workspace DB
                            let t_res = run_sql_resilient(
                                t_conn,
                                &target_db_cfg,
                                &target_ws_db,
                                t_schema,
                                &sql_to_run,
                                &path,
                                diff_cfg.statement_timeout_ms,
                                None,
                            )
                            .await;
                            if let Err((t_code, t_msg)) = t_res {
                                let kind = DiffFailureKind::TargetError {
                                    target_sqlstate: t_code,
                                    target_msg: t_msg,
                                };
                                let repro = diff_cfg.dump_failures_dir.as_ref().and_then(|dir| {
                                    dump_repro_slt(
                                        dir,
                                        &path,
                                        stats.failures.len() + 1,
                                        &step.loc,
                                        &setup_history,
                                        &sql_to_run,
                                        None,
                                        &kind,
                                    )
                                });
                                stats.failures.push(DiffFailureRecord {
                                    loc: step.loc.clone(),
                                    sql: sql_to_run.clone(),
                                    kind,
                                    repro_path: repro,
                                });
                            } else {
                                stats.statements_synced += 1;
                                setup_history.push(sql_to_run);
                            }
                        } else if let Err((b_code, _)) = b_res {
                            if b_code != "57014"
                                && !(same_cluster && is_cluster_role_ddl(&sql_to_run))
                            {
                                // Mirror non-timeout failed statement onto Target so any active
                                // explicit transaction block enters identical 25P02 abort state.
                                let _ = run_sql_with_watchdog(
                                    t_conn,
                                    &sql_to_run,
                                    &path,
                                    diff_cfg.statement_timeout_ms,
                                )
                                .await;
                            }
                            stats.pg_rejected_skipped += 1;
                        }
                    }
                    StepKind::Query => {
                        let b_res = run_sql_resilient(
                            b_conn,
                            &base_db_cfg,
                            &base_ws_db,
                            b_schema,
                            &sql_to_run,
                            &path,
                            diff_cfg.statement_timeout_ms,
                            Some((t_conn, t_schema.as_str())),
                        )
                        .await;

                        match b_res {
                            Err((b_code, b_msg)) => {
                                if is_runtime_data_error(&b_code) {
                                    // Verify Target also errors on division-by-zero / overflow / scalar subquery cardinality
                                    let t_res = run_sql_resilient(
                                        t_conn,
                                        &target_db_cfg,
                                        &target_ws_db,
                                        t_schema,
                                        &sql_to_run,
                                        &path,
                                        diff_cfg.statement_timeout_ms,
                                        None,
                                    )
                                    .await;
                                    match t_res {
                                        Err((t_code, _)) if t_code != "BACKEND_CRASH" => {
                                            stats.runtime_errors_matched += 1;
                                        }
                                        Err((t_code, t_msg)) => {
                                            let kind = DiffFailureKind::TargetError {
                                                target_sqlstate: t_code,
                                                target_msg: t_msg,
                                            };
                                            let repro =
                                                diff_cfg.dump_failures_dir.as_ref().and_then(|d| {
                                                    dump_repro_slt(
                                                        d,
                                                        &path,
                                                        stats.failures.len() + 1,
                                                        &step.loc,
                                                        &setup_history,
                                                        &sql_to_run,
                                                        None,
                                                        &kind,
                                                    )
                                                });
                                            stats.failures.push(DiffFailureRecord {
                                                loc: step.loc.clone(),
                                                sql: sql_to_run,
                                                kind,
                                                repro_path: repro,
                                            });
                                        }
                                        Ok(_) => {
                                            let kind = DiffFailureKind::TargetUnexpectedOk {
                                                base_sqlstate: b_code,
                                                base_msg: b_msg,
                                            };
                                            let repro =
                                                diff_cfg.dump_failures_dir.as_ref().and_then(|d| {
                                                    dump_repro_slt(
                                                        d,
                                                        &path,
                                                        stats.failures.len() + 1,
                                                        &step.loc,
                                                        &setup_history,
                                                        &sql_to_run,
                                                        None,
                                                        &kind,
                                                    )
                                                });
                                            stats.failures.push(DiffFailureRecord {
                                                loc: step.loc.clone(),
                                                sql: sql_to_run,
                                                kind,
                                                repro_path: repro,
                                            });
                                        }
                                    }
                                } else {
                                    stats.pg_rejected_skipped += 1;
                                }
                            }
                            Ok(base_out) => {
                                let base_rows = match base_out {
                                    DBOutput::Rows { rows, .. } => rows,
                                    _ => Vec::new(),
                                };

                                if diff_cfg.check_yaap_hit {
                                    if let Some(hit) = check_yaap_plan_used(
                                        t_conn,
                                        &sql_to_run,
                                        &path,
                                        diff_cfg.statement_timeout_ms,
                                    )
                                    .await
                                    {
                                        if hit {
                                            stats.yaap_plan_hits += 1;
                                        } else {
                                            stats.pg_fallback_hits += 1;
                                        }
                                    }
                                }

                                let t_res = run_sql_resilient(
                                    t_conn,
                                    &target_db_cfg,
                                    &target_ws_db,
                                    t_schema,
                                    &sql_to_run,
                                    &path,
                                    diff_cfg.statement_timeout_ms,
                                    None,
                                )
                                .await;

                                match t_res {
                                    Err((t_code, t_msg)) => {
                                        let kind = DiffFailureKind::TargetError {
                                            target_sqlstate: t_code,
                                            target_msg: t_msg,
                                        };
                                        let repro =
                                            diff_cfg.dump_failures_dir.as_ref().and_then(|d| {
                                                dump_repro_slt(
                                                    d,
                                                    &path,
                                                    stats.failures.len() + 1,
                                                    &step.loc,
                                                    &setup_history,
                                                    &sql_to_run,
                                                    Some(&base_rows),
                                                    &kind,
                                                )
                                            });
                                        stats.failures.push(DiffFailureRecord {
                                            loc: step.loc.clone(),
                                            sql: sql_to_run,
                                            kind,
                                            repro_path: repro,
                                        });
                                    }
                                    Ok(target_out) => {
                                        let target_rows = match target_out {
                                            DBOutput::Rows { rows, .. } => rows,
                                            _ => Vec::new(),
                                        };
                                        match compare_result_sets(
                                            &sql_to_run,
                                            step.sort_mode,
                                            &base_rows,
                                            &target_rows,
                                            diff_cfg.float_tol,
                                            diff_cfg.ignore_decimal_trailing_zeros,
                                        ) {
                                            CompareOutcome::Match => {
                                                stats.queries_matched += 1;
                                            }
                                            CompareOutcome::ContentMismatch {
                                                reason,
                                                sample_diff,
                                            } => {
                                                let kind = DiffFailureKind::ContentMismatch {
                                                    reason,
                                                    sample_diff,
                                                };
                                                let repro = diff_cfg
                                                    .dump_failures_dir
                                                    .as_ref()
                                                    .and_then(|d| {
                                                        dump_repro_slt(
                                                            d,
                                                            &path,
                                                            stats.failures.len() + 1,
                                                            &step.loc,
                                                            &setup_history,
                                                            &sql_to_run,
                                                            Some(&base_rows),
                                                            &kind,
                                                        )
                                                    });
                                                stats.failures.push(DiffFailureRecord {
                                                    loc: step.loc.clone(),
                                                    sql: sql_to_run,
                                                    kind,
                                                    repro_path: repro,
                                                });
                                            }
                                            CompareOutcome::OrderMismatch { sample_diff } => {
                                                let kind =
                                                    DiffFailureKind::OrderMismatch { sample_diff };
                                                let repro = diff_cfg
                                                    .dump_failures_dir
                                                    .as_ref()
                                                    .and_then(|d| {
                                                        dump_repro_slt(
                                                            d,
                                                            &path,
                                                            stats.failures.len() + 1,
                                                            &step.loc,
                                                            &setup_history,
                                                            &sql_to_run,
                                                            Some(&base_rows),
                                                            &kind,
                                                        )
                                                    });
                                                stats.failures.push(DiffFailureRecord {
                                                    loc: step.loc.clone(),
                                                    sql: sql_to_run,
                                                    kind,
                                                    repro_path: repro,
                                                });
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    for (_, (mut c, _)) in base_conns {
        let _ = c.run("ROLLBACK;").await;
        c.shutdown().await;
    }
    for (_, (mut c, _)) in target_conns {
        let _ = c.run("ROLLBACK;").await;
        c.shutdown().await;
    }

    if let Ok(mut cb) = connect_pg_with_schema(&base_db_cfg, &base_ws_db, None, 10_000).await {
        for s in base_schemas {
            let _ = cb
                .run(&format!("DROP SCHEMA IF EXISTS \"{s}\" CASCADE;"))
                .await;
        }
        cb.shutdown().await;
    }
    if let Ok(mut ct) = connect_pg_with_schema(&target_db_cfg, &target_ws_db, None, 10_000).await {
        for s in target_schemas {
            let _ = ct
                .run(&format!("DROP SCHEMA IF EXISTS \"{s}\" CASCADE;"))
                .await;
        }
        ct.shutdown().await;
    }

    stats.duration = start.elapsed();
    if diff_cfg.verbose {
        let badge = if let Some(r) = &stats.skipped_reason {
            style(format!("[SKIP: {r}]")).dim().to_string()
        } else if stats.failures.is_empty() {
            style(format!(
                "[DIFF OK: {}q matched, {} yaap]",
                stats.queries_matched, stats.yaap_plan_hits
            ))
            .green()
            .bold()
            .to_string()
        } else {
            style(format!("[DIFF FAIL: {}]", stats.failures.len()))
                .red()
                .bold()
                .to_string()
        };
        println!(
            "{:<68} .. {} ({} ms)",
            stats.file_path,
            badge,
            stats.duration.as_millis()
        );
    }

    stats
}

fn print_diff_summary(results: &[FileDiffStats], check_yaap_hit: bool, elapsed: Duration) {
    let mut files_exec = 0usize;
    let mut files_skip = 0usize;
    let mut files_with_fail = 0usize;
    let mut stmts_synced = 0usize;
    let mut queries_matched = 0usize;
    let mut runtime_err_matched = 0usize;
    let mut pg_rejected = 0usize;
    let mut explain_skipped = 0usize;
    let mut yaap_hits = 0usize;
    let mut pg_fallbacks = 0usize;
    let mut by_fail_tag: BTreeMap<&'static str, usize> = BTreeMap::new();
    let mut all_failures: Vec<&DiffFailureRecord> = Vec::new();

    for r in results {
        if r.skipped_reason.is_some() || r.parse_error.is_some() {
            files_skip += 1;
            continue;
        }
        files_exec += 1;
        if !r.failures.is_empty() {
            files_with_fail += 1;
        }
        stmts_synced += r.statements_synced;
        queries_matched += r.queries_matched;
        runtime_err_matched += r.runtime_errors_matched;
        pg_rejected += r.pg_rejected_skipped;
        explain_skipped += r.explain_skipped;
        yaap_hits += r.yaap_plan_hits;
        pg_fallbacks += r.pg_fallback_hits;
        for f in &r.failures {
            *by_fail_tag.entry(f.kind.tag()).or_insert(0) += 1;
            all_failures.push(f);
        }
    }

    println!();
    println!(
        "{}",
        style("================ PG vs Target (pg_yaap) Differential Report ================")
            .cyan()
            .bold()
    );
    println!(
        "Elapsed: {:.2}s | Files: {} total ({} executed, {} skipped, {} with diffs)",
        elapsed.as_secs_f64(),
        results.len(),
        files_exec,
        files_skip,
        files_with_fail
    );
    println!(
        "Queries Matched: {} | Runtime Errors Matched: {} | Setup Stmts Synced: {} | Dialect/EXPLAIN Skipped: {}/{}",
        style(queries_matched).green().bold(),
        runtime_err_matched,
        stmts_synced,
        pg_rejected,
        explain_skipped,
    );
    if check_yaap_hit {
        let total_checked = yaap_hits + pg_fallbacks;
        let hit_pct = if total_checked == 0 {
            0.0
        } else {
            (yaap_hits as f64) * 100.0 / (total_checked as f64)
        };
        println!(
            "YaapPlan Execution Coverage: {} / {} queries ({:.1}%) executed via YaapPlan ({} fell back to PG)",
            style(yaap_hits).cyan().bold(),
            total_checked,
            hit_pct,
            pg_fallbacks
        );
    }

    if all_failures.is_empty() {
        println!(
            "{}",
            style("Result: ZERO differential mismatches detected!")
                .green()
                .bold()
        );
    } else {
        println!(
            "{} {} mismatches across {} files: {:?}",
            style("Result: DIFFERENTIAL MISMATCHES FOUND:").red().bold(),
            all_failures.len(),
            files_with_fail,
            by_fail_tag
        );
        for (i, f) in all_failures.iter().take(15).enumerate() {
            println!(
                "\n  [{}] {} @ {}",
                i + 1,
                style(f.kind.tag()).red().bold(),
                f.loc
            );
            println!("      SQL: {}", compact_sql_preview(&f.sql));
            match &f.kind {
                DiffFailureKind::TargetError {
                    target_sqlstate,
                    target_msg,
                } => {
                    println!("      Target Error ({target_sqlstate}): {target_msg}");
                }
                DiffFailureKind::TargetUnexpectedOk {
                    base_sqlstate,
                    base_msg,
                } => {
                    println!(
                        "      PG errored ({base_sqlstate}: {base_msg}), but Target succeeded!"
                    );
                }
                DiffFailureKind::ContentMismatch {
                    reason,
                    sample_diff,
                } => {
                    println!("      Reason: {reason}");
                    println!("      Sample: {sample_diff}");
                }
                DiffFailureKind::OrderMismatch { sample_diff } => {
                    println!("      Order Diff (multiset equal): {sample_diff}");
                }
            }
            if let Some(rp) = &f.repro_path {
                println!("      Repro SLT: {rp}");
            }
        }
    }
    println!();
}

pub async fn run_corpus_diff(
    files: Vec<PathBuf>,
    base_db_cfg: DBConfig,
    target_db_cfg: DBConfig,
    diff_cfg: DiffConfig,
    cancel: CancellationToken,
) -> Result<()> {
    let total_files = files.len();
    let same_endpoint =
        base_db_cfg.addrs == target_db_cfg.addrs && base_db_cfg.db == target_db_cfg.db;

    eprintln!(
        "{} Starting PG vs Target differential testing across {} files (jobs={}, same_instance={}, check_yaap_hit={})...",
        style("[DIFF]").cyan().bold(),
        total_files,
        diff_cfg.jobs,
        same_endpoint,
        diff_cfg.check_yaap_hit,
    );

    let start = Instant::now();
    let jobs = diff_cfg.jobs.max(1);
    let run_id: String = rand::distributions::Alphanumeric
        .sample_string(&mut rand::thread_rng(), 8)
        .to_lowercase();
    let same_cluster = base_db_cfg.addrs == target_db_cfg.addrs;
    let base_ws_db = if same_cluster {
        format!("slt_diff_bws_{run_id}")
    } else {
        format!("slt_diff_ws_{run_id}")
    };
    let target_ws_db = if same_cluster {
        format!("slt_diff_tws_{run_id}")
    } else {
        format!("slt_diff_ws_{run_id}")
    };

    let mut base_admin =
        connect_pg_with_schema(&base_db_cfg, &base_db_cfg.db, None, 30_000).await?;
    base_admin
        .run(&format!("CREATE DATABASE \"{base_ws_db}\";"))
        .await?;
    if diff_cfg.enable_shim {
        let mut ws_conn = connect_pg_with_schema(&base_db_cfg, &base_ws_db, None, 30_000).await?;
        ws_conn.run(PG_COMPAT_PRELUDE_SQL).await?;
        ws_conn.shutdown().await;
    }

    let mut target_admin =
        connect_pg_with_schema(&target_db_cfg, &target_db_cfg.db, None, 30_000).await?;
    target_admin
        .run(&format!("CREATE DATABASE \"{target_ws_db}\";"))
        .await?;
    if diff_cfg.enable_shim {
        let mut tws_conn =
            connect_pg_with_schema(&target_db_cfg, &target_ws_db, None, 30_000).await?;
        tws_conn.run(PG_COMPAT_PRELUDE_SQL).await?;
        tws_conn.shutdown().await;
    }
    let mut target_admin = Some(target_admin);

    let mut stream = futures::stream::iter(files.into_iter().map(|path| {
        let b_ws = base_ws_db.clone();
        let t_ws = target_ws_db.clone();
        let b_cfg = base_db_cfg.clone();
        let t_cfg = target_db_cfg.clone();
        let d_cfg = diff_cfg.clone();
        let cancel_tok = cancel.clone();
        async move { diff_one_file(path, b_ws, t_ws, b_cfg, t_cfg, d_cfg, cancel_tok).await }
    }))
    .buffer_unordered(jobs);

    let mut results = Vec::with_capacity(total_files);
    let mut done = 0usize;
    while let Some(st) = stream.next().await {
        done += 1;
        if !diff_cfg.verbose && (done % 25 == 0 || done == total_files) {
            eprint!("\r  Diffed {done}/{total_files} files...");
        }
        results.push(st);
    }
    if !diff_cfg.verbose && total_files > 0 {
        eprintln!();
    }

    let _ = base_admin
        .run(&format!(
            "DROP DATABASE IF EXISTS \"{base_ws_db}\" WITH (FORCE);"
        ))
        .await;
    base_admin.shutdown().await;

    if let Some(mut t_adm) = target_admin.take() {
        let _ = t_adm
            .run(&format!(
                "DROP DATABASE IF EXISTS \"{target_ws_db}\" WITH (FORCE);"
            ))
            .await;
        t_adm.shutdown().await;
    }

    print_diff_summary(&results, diff_cfg.check_yaap_hit, start.elapsed());
    let total_mismatches: usize = results.iter().map(|r| r.failures.len()).sum();
    if total_mismatches > 0 {
        anyhow::bail!("{total_mismatches} differential mismatches detected");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_compare_result_sets_order_and_float_and_scale() {
        let a = vec![
            vec!["1".to_string(), "0.333333333333".to_string()],
            vec!["2".to_string(), "-0.0".to_string()],
        ];
        let b = vec![
            vec!["2".to_string(), "0.0".to_string()],
            vec!["1".to_string(), "0.333333333334".to_string()],
        ];

        // Without ORDER BY -> multiset match with float tolerance passes
        assert!(matches!(
            compare_result_sets("SELECT id, v FROM t;", None, &a, &b, 1e-6, false),
            CompareOutcome::Match
        ));

        // With ORDER BY and no rowsort -> classified as OrderMismatch
        assert!(matches!(
            compare_result_sets("SELECT id, v FROM t ORDER BY id;", None, &a, &b, 1e-6, false),
            CompareOutcome::OrderMismatch { .. }
        ));

        // NUMERIC scale difference (`2.0` vs `2.00`) is NOT masked by float tolerance by default!
        let n1 = vec![vec!["2.0".to_string()]];
        let n2 = vec![vec!["2.00".to_string()]];
        assert!(matches!(
            compare_result_sets("SELECT x FROM t;", None, &n1, &n2, 1e-6, false),
            CompareOutcome::ContentMismatch { .. }
        ));
    }

    #[test]
    fn test_ignore_decimal_trailing_zeros() {
        // Trailing fractional zeros and integer vs .000 normalize equally
        let a = vec![
            vec!["30.0".to_string(), "-0.00".to_string()],
            vec!["1".to_string(), "123456789012345678901234567890.5000".to_string()],
        ];
        let b = vec![
            vec!["1.000".to_string(), "123456789012345678901234567890.5".to_string()],
            vec!["30.000".to_string(), "0".to_string()],
        ];
        assert!(matches!(
            compare_result_sets("SELECT a, b FROM t;", None, &a, &b, 1e-6, true),
            CompareOutcome::Match
        ));

        // Real numerical differences are still caught
        let d1 = vec![vec!["2.01".to_string()]];
        let d2 = vec![vec!["2.00".to_string()]];
        assert!(matches!(
            compare_result_sets("SELECT x FROM t;", None, &d1, &d2, 1e-6, true),
            CompareOutcome::ContentMismatch { .. }
        ));

        // Zero-padded TEXT strings (`007` vs `7`) are NOT conflated
        let t1 = vec![vec!["007".to_string()]];
        let t2 = vec![vec!["7".to_string()]];
        assert!(matches!(
            compare_result_sets("SELECT x FROM t;", None, &t1, &t2, 1e-6, true),
            CompareOutcome::ContentMismatch { .. }
        ));

        // 20-digit PG numeric_div vs 16-digit Decimal(38,16) that round to the same f64
        let p1 = vec![vec!["0.60465116279069767442".to_string()]];
        let p2 = vec![vec!["0.6046511627906976".to_string()]];
        assert!(matches!(
            compare_result_sets("SELECT x FROM t;", None, &p1, &p2, 1e-6, true),
            CompareOutcome::Match
        ));
        assert!(matches!(
            compare_result_sets("SELECT x FROM t;", None, &p1, &p2, 1e-6, false),
            CompareOutcome::ContentMismatch { .. }
        ));
    }
}

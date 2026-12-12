use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::Result;
use console::style;
use futures::StreamExt;
use rand::distributions::DistString;
use sqllogictest::{AsyncDB, DBOutput, SortMode};
use sqllogictest_engines::postgres::{PostgresConfig, PostgresSimple};
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

use super::report::{print_ingest_summary, FailureSample, FileIngestStats};
use super::shim::{
    prepare_sql, try_execute_client_copy_from, ShimDecision, PG_COMPAT_PRELUDE_SQL,
};
use super::{parse_corpus_file, Dialect, IngestAction, IngestStep, StepExpect, StepKind};
use crate::DBConfig;

#[derive(Clone, Debug)]
pub struct IngestConfig {
    pub dialect: Dialect,
    pub enable_shim: bool,
    pub jobs: usize,
    pub statement_timeout_ms: u64,
    pub verbose: bool,
}

fn build_pg_config(base: &DBConfig, db_name: &str) -> PostgresConfig {
    let mut cfg: PostgresConfig = base.into();
    cfg.dbname(db_name);
    cfg
}

pub(crate) async fn connect_pg_with_schema(
    base: &DBConfig,
    db_name: &str,
    schema_name: Option<&str>,
    statement_timeout_ms: u64,
) -> Result<PostgresSimple, tokio_postgres::Error> {
    let mut last_err = None;
    for attempt in 0..20 {
        match PostgresSimple::connect(build_pg_config(base, db_name)).await {
            Ok(pg) => {
                let mut init_sql = String::from("SELECT setseed(0.42);");
                if statement_timeout_ms > 0 {
                    init_sql.push_str(&format!("SET statement_timeout = {};", statement_timeout_ms));
                }
                if let Some(schema) = schema_name {
                    init_sql.push_str(&format!("SET search_path TO \"{schema}\", public;"));
                }
                let _ = pg.client().simple_query(&init_sql).await;
                return Ok(pg);
            }
            Err(e) => {
                last_err = Some(e);
                if attempt < 19 {
                    tokio::time::sleep(Duration::from_millis(150)).await;
                }
            }
        }
    }
    Err(last_err.unwrap())
}

pub(crate) fn compact_sql_preview(sql: &str) -> String {
    let joined: String = sql.split_whitespace().collect::<Vec<_>>().join(" ");
    if joined.chars().count() > 120 {
        let truncated: String = joined.chars().take(117).collect();
        format!("{truncated}...")
    } else {
        joined
    }
}

pub(crate) fn extract_pg_err_summary(err: &tokio_postgres::Error) -> (String, String) {
    let code = err
        .code()
        .map(|c| c.code().to_string())
        .unwrap_or_else(|| "CLIENT".to_string());
    let msg = if let Some(db_err) = err.as_db_error() {
        db_err.message().to_string()
    } else {
        err.to_string()
    };
    (code, msg)
}

/// Guard against exponential AST expansion bombs in PostgreSQL's `transformAExprBetween`
/// (e.g. 30+ chained `BETWEEN ... BETWEEN` in DuckDB fuzzer tests, which expand to 2^30 AST nodes
/// during parse analysis before PG's `statement_timeout` can interrupt).
fn is_pg_ast_bomb(sql: &str) -> bool {
    let upper = sql.to_ascii_uppercase();
    let total_between = upper.matches(" BETWEEN ").count();
    if total_between < 18 {
        return false;
    }
    let window_between = upper.matches("ROWS BETWEEN ").count()
        + upper.matches("RANGE BETWEEN ").count()
        + upper.matches("GROUPS BETWEEN ").count();
    total_between.saturating_sub(window_between) >= 18
}

fn normalize_rows_for_label(
    mut rows: Vec<Vec<String>>,
    sort_mode: Option<SortMode>,
) -> Vec<Vec<String>> {
    match sort_mode {
        Some(SortMode::RowSort) => {
            rows.sort_unstable();
            rows
        }
        Some(SortMode::ValueSort) => {
            let mut vals: Vec<Vec<String>> = rows
                .into_iter()
                .flat_map(|r| r.into_iter())
                .map(|v| vec![v])
                .collect();
            vals.sort_unstable();
            vals
        }
        _ => rows,
    }
}

pub(crate) async fn run_sql_with_watchdog(
    conn: &mut PostgresSimple,
    sql: &str,
    test_file: &Path,
    timeout_ms: u64,
) -> std::result::Result<DBOutput<sqllogictest::DefaultColumnType>, (String, String)> {
    if is_pg_ast_bomb(sql) {
        return Err((
            "54001".to_string(),
            "skipped exponential chained BETWEEN AST bomb (>=18 nested BETWEENs)".to_string(),
        ));
    }

    if let Some(copy_res) = try_execute_client_copy_from(conn, sql, test_file).await {
        return copy_res;
    }

    if timeout_ms == 0 {
        return conn.run(sql).await.map_err(|e| extract_pg_err_summary(&e));
    }

    let cancel_tok = conn.client().cancel_token();
    let hard_deadline = Duration::from_millis(timeout_ms + 1000);
    match tokio::time::timeout(hard_deadline, conn.run(sql)).await {
        Ok(Ok(out)) => Ok(out),
        Ok(Err(e)) => Err(extract_pg_err_summary(&e)),
        Err(_) => {
            let _ = cancel_tok.cancel_query(tokio_postgres::NoTls).await;
            Err((
                "57014".to_string(),
                format!("statement exceeded hard watchdog timeout ({} ms)", timeout_ms),
            ))
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_single_step(
    conn: &mut PostgresSimple,
    step: &IngestStep,
    test_file: &Path,
    schema_name: &str,
    enable_shim: bool,
    timeout_ms: u64,
    stats: &mut FileIngestStats,
    label_results: &mut HashMap<String, Vec<Vec<String>>>,
) {
    let sql_to_run = match prepare_sql(&step.sql, enable_shim) {
        ShimDecision::NoOp(_) => {
            stats.shim_noops += 1;
            return;
        }
        ShimDecision::Execute(s) => s,
    };

    let res = run_sql_with_watchdog(conn, &sql_to_run, test_file, timeout_ms).await;
    match (res, step.expect) {
        (Ok(output), StepExpect::Ok) => {
            match step.kind {
                StepKind::Statement => stats.statements_ok += 1,
                StepKind::Query => stats.queries_ok += 1,
            }
            if let (Some(label), DBOutput::Rows { rows, .. }) = (&step.query_label, output) {
                let norm = normalize_rows_for_label(rows, step.sort_mode);
                if let Some(prev) = label_results.get(label) {
                    if prev != &norm {
                        stats.label_equivalence_mismatches += 1;
                    }
                } else {
                    label_results.insert(label.clone(), norm);
                }
            }
        }
        (Ok(_), StepExpect::Maybe) => {
            stats.maybe_ok += 1;
        }
        (Ok(_), StepExpect::Error) => {
            match step.kind {
                StepKind::Statement => stats.statements_ok += 1,
                StepKind::Query => stats.queries_ok += 1,
            }
            stats.unexpected_ok_on_error += 1;
        }
        (Err((code, _)), StepExpect::Error) => {
            stats.expected_errors_ok += 1;
            if code == "25P02" {
                let _ = conn
                    .run(&format!(
                        "ROLLBACK; SET search_path TO \"{schema_name}\", public;"
                    ))
                    .await;
            }
        }
        (Err((code, _)), StepExpect::Maybe) => {
            stats.maybe_ok += 1;
            if code == "25P02" {
                let _ = conn
                    .run(&format!(
                        "ROLLBACK; SET search_path TO \"{schema_name}\", public;"
                    ))
                    .await;
            }
        }
        (Err((mut code, mut msg)), StepExpect::Ok) => {
            if code == "25P02" {
                let _ = conn
                    .run(&format!(
                        "ROLLBACK; SET search_path TO \"{schema_name}\", public;"
                    ))
                    .await;
                match run_sql_with_watchdog(conn, &sql_to_run, test_file, timeout_ms).await {
                    Ok(_) => {
                        match step.kind {
                            StepKind::Statement => stats.statements_ok += 1,
                            StepKind::Query => stats.queries_ok += 1,
                        }
                        return;
                    }
                    Err((c2, m2)) => {
                        code = c2;
                        msg = m2;
                    }
                }
            }

            match step.kind {
                StepKind::Statement => stats.pg_rejected_statements += 1,
                StepKind::Query => stats.pg_rejected_queries += 1,
            }
            *stats.sqlstate_counts.entry(code.clone()).or_insert(0) += 1;
            if stats.failure_samples.len() < 8 {
                stats.failure_samples.push(FailureSample {
                    loc: step.loc.clone(),
                    sqlstate: code,
                    message: msg,
                    sql_preview: compact_sql_preview(&step.sql),
                });
            }
        }
    }
}

async fn ingest_one_file(
    path: PathBuf,
    workspace_db: String,
    db_config: DBConfig,
    ingest_cfg: IngestConfig,
    cancel: CancellationToken,
) -> FileIngestStats {
    let start = Instant::now();
    let path_str = path.to_string_lossy().to_string();
    let mut stats = FileIngestStats {
        file_path: path_str,
        ..Default::default()
    };

    if cancel.is_cancelled() {
        stats.skipped_file_reason = Some("cancelled".to_string());
        return stats;
    }

    let temp_dir = match TempDir::new() {
        Ok(d) => d,
        Err(e) => {
            stats.parse_error = Some(format!("failed to create tempdir: {e}"));
            return stats;
        }
    };

    let parsed = match parse_corpus_file(&path, ingest_cfg.dialect, temp_dir.path()) {
        Ok(p) => p,
        Err(e) => {
            stats.parse_error = Some(e.to_string());
            stats.duration = start.elapsed();
            return stats;
        }
    };

    stats.dialect = parsed.dialect.as_str().to_string();
    stats.mode_skipped = parsed.mode_skipped_steps;

    if let Some(reason) = parsed.skip_reason {
        stats.skipped_file_reason = Some(reason);
        stats.duration = start.elapsed();
        return stats;
    }

    if parsed.actions.is_empty() {
        stats.duration = start.elapsed();
        return stats;
    }

    let rand_suffix: String = rand::distributions::Alphanumeric
        .sample_string(&mut rand::thread_rng(), 10)
        .to_lowercase();
    let base_schema = format!("slt_s_{rand_suffix}");

    let mut default_conn = match connect_pg_with_schema(
        &db_config,
        &workspace_db,
        None,
        ingest_cfg.statement_timeout_ms,
    )
    .await
    {
        Ok(c) => c,
        Err(e) => {
            stats.parse_error = Some(format!("PG connect error: {e}"));
            return stats;
        }
    };

    if let Err(e) = default_conn
        .run(&format!(
            "CREATE SCHEMA \"{base_schema}\"; SET search_path TO \"{base_schema}\", public;"
        ))
        .await
    {
        stats.parse_error = Some(format!("CREATE SCHEMA failed: {e}"));
        default_conn.shutdown().await;
        return stats;
    }

    let mut conns: HashMap<String, (PostgresSimple, String)> = HashMap::new();
    let mut created_schemas: Vec<String> = vec![base_schema.clone()];
    let mut label_results: HashMap<String, Vec<Vec<String>>> = HashMap::new();
    conns.insert("default".to_string(), (default_conn, base_schema.clone()));

    for action in parsed.actions {
        if cancel.is_cancelled() {
            break;
        }
        match action {
            IngestAction::Sleep(dur) => {
                tokio::time::sleep(dur.min(Duration::from_millis(50))).await;
            }
            IngestAction::ResetLabel { label } => {
                label_results.remove(&label);
            }
            IngestAction::Reconnect { connection } => {
                if let Some((mut old, _)) = conns.remove(&connection) {
                    old.shutdown().await;
                }
            }
            IngestAction::Step(step) => {
                let conn_key = if step.connection.is_empty() {
                    "default".to_string()
                } else {
                    step.connection.clone()
                };

                if !conns.contains_key(&conn_key) {
                    let target_schema = if let Some((named_db_alias, _)) = conn_key.split_once(':')
                    {
                        format!(
                            "{base_schema}_{}",
                            named_db_alias
                                .chars()
                                .filter(|c| c.is_ascii_alphanumeric())
                                .collect::<String>()
                                .to_lowercase()
                        )
                    } else {
                        base_schema.clone()
                    };

                    match connect_pg_with_schema(
                        &db_config,
                        &workspace_db,
                        None,
                        ingest_cfg.statement_timeout_ms,
                    )
                    .await
                    {
                        Ok(mut c) => {
                            if !created_schemas.contains(&target_schema) {
                                let _ = c
                                    .run(&format!(
                                        "CREATE SCHEMA IF NOT EXISTS \"{target_schema}\";"
                                    ))
                                    .await;
                                created_schemas.push(target_schema.clone());
                            }
                            let _ = c
                                .run(&format!("SET search_path TO \"{target_schema}\", public;"))
                                .await;
                            conns.insert(conn_key.clone(), (c, target_schema));
                        }
                        Err(_) => continue,
                    }
                }

                let (conn, active_schema) = conns.get_mut(&conn_key).unwrap();
                execute_single_step(
                    conn,
                    &step,
                    &path,
                    active_schema,
                    ingest_cfg.enable_shim,
                    ingest_cfg.statement_timeout_ms,
                    &mut stats,
                    &mut label_results,
                )
                .await;
            }
            IngestAction::ConcurrentBatch { threads, .. } => {
                let mut handles = Vec::with_capacity(threads.len());
                for thread_steps in threads {
                    let cfg_clone = db_config.clone();
                    let ws_db = workspace_db.clone();
                    let schema_clone = base_schema.clone();
                    let path_clone = path.clone();
                    let timeout_ms = ingest_cfg.statement_timeout_ms;
                    let shim_on = ingest_cfg.enable_shim;
                    handles.push(tokio::spawn(async move {
                        let mut local_stats = FileIngestStats::default();
                        let mut local_labels = HashMap::new();
                        if let Ok(mut c) = connect_pg_with_schema(
                            &cfg_clone,
                            &ws_db,
                            Some(&schema_clone),
                            timeout_ms,
                        )
                        .await
                        {
                            for s in &thread_steps {
                                execute_single_step(
                                    &mut c,
                                    s,
                                    &path_clone,
                                    &schema_clone,
                                    shim_on,
                                    timeout_ms,
                                    &mut local_stats,
                                    &mut local_labels,
                                )
                                .await;
                            }
                            c.shutdown().await;
                        }
                        local_stats
                    }));
                }
                for h in handles {
                    if let Ok(sub) = h.await {
                        stats.statements_ok += sub.statements_ok;
                        stats.queries_ok += sub.queries_ok;
                        stats.expected_errors_ok += sub.expected_errors_ok;
                        stats.maybe_ok += sub.maybe_ok;
                        stats.shim_noops += sub.shim_noops;
                        stats.pg_rejected_statements += sub.pg_rejected_statements;
                        stats.pg_rejected_queries += sub.pg_rejected_queries;
                        for (k, v) in sub.sqlstate_counts {
                            *stats.sqlstate_counts.entry(k).or_insert(0) += v;
                        }
                        for sample in sub.failure_samples {
                            if stats.failure_samples.len() < 8 {
                                stats.failure_samples.push(sample);
                            }
                        }
                    }
                }
            }
        }
    }

    for (_, (mut c, _)) in conns {
        let _ = c.run("ROLLBACK;").await;
        c.shutdown().await;
    }

    if let Ok(mut cleanup_conn) =
        connect_pg_with_schema(&db_config, &workspace_db, None, 10_000).await
    {
        for s in created_schemas {
            let _ = cleanup_conn
                .run(&format!("DROP SCHEMA IF EXISTS \"{s}\" CASCADE;"))
                .await;
        }
        cleanup_conn.shutdown().await;
    }

    stats.duration = start.elapsed();
    if ingest_cfg.verbose {
        let status_badge = if let Some(r) = &stats.skipped_file_reason {
            style(format!("[SKIP: {r}]")).dim().to_string()
        } else if let Some(pe) = &stats.parse_error {
            style(format!("[PARSE ERR: {pe}]")).red().bold().to_string()
        } else if stats.is_fully_clean() {
            style(format!(
                "[100% PG OK: {}q/{}s]",
                stats.queries_ok, stats.statements_ok
            ))
            .green()
            .bold()
            .to_string()
        } else {
            style(format!(
                "[PARTIAL: {} ok / {} rej]",
                stats.total_absorbed(),
                stats.pg_rejected_queries + stats.pg_rejected_statements
            ))
            .yellow()
            .to_string()
        };
        println!(
            "{:<68} .. {} ({} ms)",
            stats.file_path,
            status_badge,
            stats.duration.as_millis()
        );
    }

    stats
}

pub async fn run_corpus_ingest(
    files: Vec<PathBuf>,
    db_config: DBConfig,
    ingest_cfg: IngestConfig,
    cancel: CancellationToken,
) -> Result<()> {
    let total_files = files.len();
    eprintln!(
        "{} Starting PostgreSQL corpus ingestion across {} files (jobs={}, dialect={:?}, pg_shim={})...",
        style("[INGEST]").cyan().bold(),
        total_files,
        ingest_cfg.jobs,
        ingest_cfg.dialect,
        ingest_cfg.enable_shim
    );

    let start = Instant::now();
    let jobs = ingest_cfg.jobs.max(1);

    let run_id: String = rand::distributions::Alphanumeric
        .sample_string(&mut rand::thread_rng(), 8)
        .to_lowercase();
    let workspace_db = format!("slt_ingest_ws_{run_id}");

    let mut admin_conn = connect_pg_with_schema(&db_config, &db_config.db, None, 30_000).await?;
    admin_conn
        .run(&format!("CREATE DATABASE \"{workspace_db}\";"))
        .await?;

    if ingest_cfg.enable_shim {
        let mut ws_conn = connect_pg_with_schema(&db_config, &workspace_db, None, 30_000).await?;
        ws_conn.run(PG_COMPAT_PRELUDE_SQL).await?;
        ws_conn.shutdown().await;
    }

    let mut stream = futures::stream::iter(files.into_iter().map(|path| {
        let cfg = db_config.clone();
        let icfg = ingest_cfg.clone();
        let ws = workspace_db.clone();
        let cancel_tok = cancel.clone();
        async move { ingest_one_file(path, ws, cfg, icfg, cancel_tok).await }
    }))
    .buffer_unordered(jobs);

    let mut results = Vec::with_capacity(total_files);
    let mut done = 0usize;
    while let Some(file_stat) = stream.next().await {
        done += 1;
        if !ingest_cfg.verbose && (done % 25 == 0 || done == total_files) {
            eprint!("\r  Processed {done}/{total_files} files...");
        }
        results.push(file_stat);
    }
    if !ingest_cfg.verbose && total_files > 0 {
        eprintln!();
    }

    let _ = admin_conn
        .run(&format!(
            "DROP DATABASE IF EXISTS \"{workspace_db}\" WITH (FORCE);"
        ))
        .await;
    admin_conn.shutdown().await;

    print_ingest_summary(&results, start.elapsed());
    Ok(())
}

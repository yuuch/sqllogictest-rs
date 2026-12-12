/// PostgreSQL compatibility prelude and lightweight statement normalization for absorbing
/// external corpora (DuckDB, DataFusion, RisingWave, SQLite) into vanilla PostgreSQL without
/// modifying upstream test files.

pub const PG_COMPAT_PRELUDE_SQL: &str = r#"
CREATE OR REPLACE FUNCTION pg_temp_compat_shim_install() RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    -- Case-insensitive `NOCASE` collation used by DuckDB join/string tests (graceful no-op if ICU disabled)
    BEGIN
        CREATE COLLATION IF NOT EXISTS public.nocase (
            provider = icu,
            locale = 'und-u-ks-level2',
            deterministic = false
        );
    EXCEPTION WHEN OTHERS THEN
        NULL;
    END;

    -- Half-open DuckDB `range(...)` table/SRF shims: [0, stop), [start, stop), [start, stop, step)
    CREATE OR REPLACE FUNCTION public.range(stop_val bigint)
    RETURNS TABLE("range" bigint) LANGUAGE sql IMMUTABLE AS $f$
        SELECT g FROM generate_series(0::bigint, stop_val - 1, 1::bigint) AS g WHERE stop_val > 0;
    $f$;

    CREATE OR REPLACE FUNCTION public.range(start_val bigint, stop_val bigint)
    RETURNS TABLE("range" bigint) LANGUAGE sql IMMUTABLE AS $f$
        SELECT g FROM generate_series(start_val, stop_val - 1, 1::bigint) AS g WHERE stop_val > start_val;
    $f$;

    CREATE OR REPLACE FUNCTION public.range(start_val bigint, stop_val bigint, step_val bigint)
    RETURNS TABLE("range" bigint) LANGUAGE sql IMMUTABLE AS $f$
        SELECT g
        FROM generate_series(
            start_val,
            CASE
                WHEN step_val > 0 THEN stop_val - 1
                WHEN step_val < 0 THEN stop_val + 1
                ELSE start_val - 1
            END,
            CASE WHEN step_val = 0 THEN 1 ELSE step_val END
        ) AS g
        WHERE (step_val > 0 AND stop_val > start_val)
           OR (step_val < 0 AND stop_val < start_val);
    $f$;

    -- Timestamp / Timestamptz half-open `range(start, stop, interval)`
    CREATE OR REPLACE FUNCTION public.range(start_val timestamp, stop_val timestamp, step_val interval)
    RETURNS TABLE("range" timestamp) LANGUAGE sql IMMUTABLE AS $f$
        SELECT g
        FROM generate_series(start_val, stop_val, step_val) AS g
        WHERE (step_val > interval '0 seconds' AND g < stop_val)
           OR (step_val < interval '0 seconds' AND g > stop_val);
    $f$;

    CREATE OR REPLACE FUNCTION public.range(start_val timestamptz, stop_val timestamptz, step_val interval)
    RETURNS TABLE("range" timestamptz) LANGUAGE sql IMMUTABLE AS $f$
        SELECT g
        FROM generate_series(start_val, stop_val, step_val) AS g
        WHERE (step_val > interval '0 seconds' AND g < stop_val)
           OR (step_val < interval '0 seconds' AND g > stop_val);
    $f$;

    -- Disjoint `unnest(anynonarray)` passthrough so DuckDB `SELECT unnest(range(N))` works without
    -- conflicting with `pg_catalog.unnest(anyarray)`
    CREATE OR REPLACE FUNCTION public.unnest(val anynonarray)
    RETURNS anynonarray LANGUAGE sql IMMUTABLE AS $f$
        SELECT val;
    $f$;

    -- DuckDB interval constructors frequently used in data-generation DDL
    CREATE OR REPLACE FUNCTION public.to_years(v bigint) RETURNS interval LANGUAGE sql IMMUTABLE AS $f$
        SELECT make_interval(years => v::int);
    $f$;
    CREATE OR REPLACE FUNCTION public.to_months(v bigint) RETURNS interval LANGUAGE sql IMMUTABLE AS $f$
        SELECT make_interval(months => v::int);
    $f$;
    CREATE OR REPLACE FUNCTION public.to_days(v bigint) RETURNS interval LANGUAGE sql IMMUTABLE AS $f$
        SELECT make_interval(days => v::int);
    $f$;
    CREATE OR REPLACE FUNCTION public.to_hours(v bigint) RETURNS interval LANGUAGE sql IMMUTABLE AS $f$
        SELECT make_interval(hours => v::int);
    $f$;
    CREATE OR REPLACE FUNCTION public.to_minutes(v bigint) RETURNS interval LANGUAGE sql IMMUTABLE AS $f$
        SELECT make_interval(mins => v::int);
    $f$;
    CREATE OR REPLACE FUNCTION public.to_seconds(v double precision) RETURNS interval LANGUAGE sql IMMUTABLE AS $f$
        SELECT make_interval(secs => v);
    $f$;
    CREATE OR REPLACE FUNCTION public.to_milliseconds(v double precision) RETURNS interval LANGUAGE sql IMMUTABLE AS $f$
        SELECT make_interval(secs => v / 1000.0);
    $f$;
    CREATE OR REPLACE FUNCTION public.to_microseconds(v bigint) RETURNS interval LANGUAGE sql IMMUTABLE AS $f$
        SELECT make_interval(secs => (v::double precision) / 1000000.0);
    $f$;

    -- DataFusion / DuckDB scalar helpers (`arrow_typeof`, `typeof`, `isnan`, `log2`)
    CREATE OR REPLACE FUNCTION public.arrow_typeof(val anyelement) RETURNS text LANGUAGE sql IMMUTABLE AS $f$
        SELECT pg_typeof(val)::text;
    $f$;
    CREATE OR REPLACE FUNCTION public.arrow_typeof(val text) RETURNS text LANGUAGE sql IMMUTABLE AS $f$
        SELECT 'text'::text;
    $f$;
    CREATE OR REPLACE FUNCTION public.typeof(val anyelement) RETURNS text LANGUAGE sql IMMUTABLE AS $f$
        SELECT pg_typeof(val)::text;
    $f$;
    CREATE OR REPLACE FUNCTION public.typeof(val text) RETURNS text LANGUAGE sql IMMUTABLE AS $f$
        SELECT 'text'::text;
    $f$;
    CREATE OR REPLACE FUNCTION public.isnan(val double precision) RETURNS boolean LANGUAGE sql IMMUTABLE AS $f$
        SELECT val = 'NaN'::double precision;
    $f$;
    CREATE OR REPLACE FUNCTION public.log2(val double precision) RETURNS double precision LANGUAGE sql IMMUTABLE AS $f$
        SELECT ln(val) / ln(2.0::double precision);
    $f$;
END;
$$;
SELECT pg_temp_compat_shim_install();
DROP FUNCTION pg_temp_compat_shim_install();
"#;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShimDecision {
    /// Statement is a vendor-specific pragma or session knob that should be treated as a clean no-op.
    NoOp(&'static str),
    /// Execute the (possibly type-normalized) SQL on PostgreSQL.
    Execute(String),
}

/// Check if a statement is a DuckDB / DataFusion / RisingWave session pragma or knob that has no
/// equivalent in PostgreSQL and would otherwise abort or pollute absorption metrics.
fn is_vendor_noop(trimmed: &str) -> Option<&'static str> {
    let lower = trimmed.to_ascii_lowercase();
    let first = lower.split_whitespace().next().unwrap_or("");
    if first == "pragma" {
        return Some("PRAGMA");
    }
    if first == "show" && lower.contains("datafusion.") {
        return Some("SHOW datafusion.*");
    }
    if first == "set" || first == "reset" {
        // DataFusion: `SET datafusion.execution.batch_size = ...` / `RESET datafusion...`
        if lower.contains("datafusion.") {
            return Some("SET/RESET datafusion.*");
        }
        // RisingWave session knobs
        if lower.contains("rw_")
            || lower.contains("streaming_")
            || lower.contains("batch_parallelism")
            || lower.contains("query_mode")
            || lower.contains("visibility_mode")
            || lower.contains("backfill_")
        {
            return Some("SET/RESET risingwave.*");
        }
        // DuckDB-specific session settings frequently placed at top of `.test` files
        let duckdb_knobs = [
            "default_null_order",
            "threads",
            "memory_limit",
            "max_memory",
            "temp_directory",
            "explain_output",
            "enable_profiling",
            "profiling_mode",
            "profiling_output",
            "preserve_insertion_order",
            "scalar_subquery_error_on_multiple_rows",
            "ieee_floating_point_ops",
            "old_implicit_casting",
            "integer_division",
            "ordered_aggregate_threshold",
            "perfect_ht_threshold",
            "force_compression",
            "checkpoint_threshold",
            "wal_autocheckpoint",
            "debug_",
            "prefer_range_joins",
            "disabled_optimizers",
            "enable_external_access",
            "allow_persistent_secrets",
            "secret_directory",
        ];
        for knob in duckdb_knobs {
            if lower.contains(knob) {
                return Some("SET/RESET duckdb.*");
            }
        }
    }
    if first == "flush" {
        // RisingWave `FLUSH;` barrier command
        return Some("RisingWave FLUSH");
    }
    None
}

/// Rewrite DataFusion `CREATE TABLE t(a INT, b TEXT) AS VALUES ...` or `CREATE TABLE t(a INT) AS SELECT ...`
/// into PostgreSQL-valid `CREATE TABLE t(a, b) AS VALUES ...`?
/// Wait: In PG, `CREATE TABLE t(a, b) AS VALUES (1, 'x')` does NOT allow column types in the column list!
/// Look at DataFusion's `subquery.slt` we just inspected:
/// `CREATE TABLE t0(t0_id INT, t0_name TEXT, t0_int INT) AS VALUES (11, 'o', 6), ...;`
/// In DataFusion, almost EVERY file starts with `CREATE TABLE t(col TYPE, ...) AS VALUES ...`!
/// In PostgreSQL, `CREATE TABLE t(col INT) AS VALUES ...` fails with `42601: syntax error at or near "INT"`!
/// Converting `CREATE TABLE name (col1 TYPE1, col2 TYPE2) AS <query>` into two statements:
/// `CREATE TABLE name (col1 TYPE1, col2 TYPE2); INSERT INTO name <query>;`
/// preserves exact column types (and constraints like `PRIMARY KEY`) AND works 100% natively in PostgreSQL!
fn rewrite_typed_ctas(sql: &str) -> Option<String> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let lower = trimmed.to_ascii_lowercase();
    if !lower.starts_with("create table ") && !lower.starts_with("create temp table ") && !lower.starts_with("create temporary table ") {
        return None;
    }

    // Find opening paren of column list before any `AS`
    let open_paren = trimmed.find('(')?;
    let prefix_before_paren = trimmed[..open_paren].to_ascii_lowercase();
    if prefix_before_paren.split_whitespace().any(|w| w == "as") {
        return None;
    }

    // Match balanced closing paren for the column definition list
    let bytes = trimmed.as_bytes();
    let mut depth = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    let mut close_paren = None;
    for (i, &b) in bytes.iter().enumerate().skip(open_paren) {
        if b == b'\'' && !in_double {
            in_single = !in_single;
        } else if b == b'"' && !in_single {
            in_double = !in_double;
        } else if !in_single && !in_double {
            if b == b'(' {
                depth += 1;
            } else if b == b')' {
                depth -= 1;
                if depth == 0 {
                    close_paren = Some(i);
                    break;
                }
            }
        }
    }
    let close_idx = close_paren?;
    let col_defs = trimmed[open_paren + 1..close_idx].trim();
    let rest = trimmed[close_idx + 1..].trim();

    // Must start with `AS ` or `AS(` (case-insensitive)
    let rest_lower = rest.to_ascii_lowercase();
    let query_part = if let Some(stripped) = rest_lower.strip_prefix("as") {
        if stripped.starts_with(char::is_whitespace) || stripped.starts_with('(') {
            rest[2..].trim()
        } else {
            return None;
        }
    } else {
        return None;
    };

    // Check if `col_defs` actually specifies column types (has whitespace inside at least one top-level comma item,
    // unlike PG's valid `CREATE TABLE t(a, b) AS ...` which only has bare identifiers).
    let has_types = col_defs
        .split(',')
        .any(|item| item.split_whitespace().count() >= 2);
    if !has_types {
        return None;
    }

    // Extract table name from `CREATE [TEMP|TEMPORARY] TABLE [IF NOT EXISTS] <table_name>`
    let create_header = trimmed[..open_paren].trim();
    let header_tokens: Vec<&str> = create_header.split_whitespace().collect();
    let table_name = *header_tokens.last()?;

    Some(format!(
        "{create_header} ({col_defs}); INSERT INTO {table_name} {query_part};"
    ))
}

/// Token-aware lightweight type alias normalization outside single/double quotes:
/// - `STRING` -> `TEXT`
/// - `TINYINT` / `UTINYINT` -> `SMALLINT`
/// - `USMALLINT` -> `INTEGER`
/// - `UINTEGER` / `UINT` -> `BIGINT`
/// - `UBIGINT` / `HUGEINT` / `UHUGEINT` -> `NUMERIC(38, 0)`
/// - `FLOAT4` / `FLOAT8` kept as-is; bare `DOUBLE` not followed by `PRECISION` -> `DOUBLE PRECISION`
/// - `DATETIME` -> `TIMESTAMP`
/// - `BLOB` -> `BYTEA`
fn normalize_type_tokens(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len() + 16);
    let chars: Vec<char> = sql.chars().collect();
    let n = chars.len();
    let mut i = 0;
    let mut in_single = false;
    let mut in_double = false;
    let mut in_line_comment = false;

    while i < n {
        let c = chars[i];

        if in_line_comment {
            out.push(c);
            if c == '\n' {
                in_line_comment = false;
            }
            i += 1;
            continue;
        }

        if !in_single && !in_double && c == '-' && i + 1 < n && chars[i + 1] == '-' {
            in_line_comment = true;
            out.push('-');
            out.push('-');
            i += 2;
            continue;
        }

        if c == '\'' && !in_double {
            in_single = !in_single;
            out.push(c);
            i += 1;
            continue;
        }
        if c == '"' && !in_single {
            in_double = !in_double;
            out.push(c);
            i += 1;
            continue;
        }

        if !in_single && !in_double && (c.is_ascii_alphabetic() || c == '_') {
            let start = i;
            while i < n && (chars[i].is_ascii_alphanumeric() || chars[i] == '_') {
                i += 1;
            }
            let word: String = chars[start..i].iter().collect();
            let upper = word.to_ascii_uppercase();

            // Check if preceded by `.` (e.g. `tbl.string` column access) -> do not touch!
            let prev_non_space = chars[..start].iter().rev().copied().find(|ch| *ch == '.');
            let immediately_after_dot = start > 0 && chars[start - 1] == '.';
            let _ = prev_non_space;
            if immediately_after_dot {
                out.push_str(&word);
                continue;
            }

            // Look ahead at next word (for `DOUBLE PRECISION`) and next non-space char (skip function calls `string(...)`)
            let mut j = i;
            while j < n && chars[j].is_ascii_whitespace() {
                j += 1;
            }
            let next_char = chars.get(j).copied();

            match upper.as_str() {
                "DOUBLE" => {
                    // Check if next word is `PRECISION`
                    let mut k = j;
                    while k < n && (chars[k].is_ascii_alphanumeric() || chars[k] == '_') {
                        k += 1;
                    }
                    let next_word: String = chars[j..k].iter().collect();
                    if next_word.eq_ignore_ascii_case("PRECISION") || next_char == Some('(') {
                        out.push_str(&word);
                    } else {
                        out.push_str("DOUBLE PRECISION");
                    }
                }
                "TINYINT" | "UTINYINT" if next_char != Some('(') => {
                    out.push_str("SMALLINT");
                }
                "USMALLINT" if next_char != Some('(') => {
                    out.push_str("INTEGER");
                }
                "UINTEGER" | "UINT" if next_char != Some('(') => {
                    out.push_str("BIGINT");
                }
                "UBIGINT" | "HUGEINT" | "UHUGEINT" if next_char != Some('(') => {
                    out.push_str("NUMERIC(38, 0)");
                }
                "STRING" if next_char != Some('(') => {
                    out.push_str("TEXT");
                }
                "DATETIME" if next_char != Some('(') => {
                    out.push_str("TIMESTAMP");
                }
                "BLOB" if next_char != Some('(') => {
                    out.push_str("BYTEA");
                }
                _ => out.push_str(&word),
            }
            continue;
        }

        out.push(c);
        i += 1;
    }

    out
}

pub fn prepare_sql(sql: &str, enable_shim: bool) -> ShimDecision {
    let trimmed = sql.trim();
    if trimmed.is_empty() {
        return ShimDecision::NoOp("empty");
    }
    if !enable_shim {
        return ShimDecision::Execute(sql.to_string());
    }
    if let Some(reason) = is_vendor_noop(trimmed) {
        return ShimDecision::NoOp(reason);
    }

    let ctas_expanded = rewrite_typed_ctas(trimmed).unwrap_or_else(|| sql.to_string());
    let normalized = normalize_type_tokens(&ctas_expanded);
    ShimDecision::Execute(normalized)
}

/// Detect `COPY <table_or_cols> FROM '<local_file>' [options...]` and rewrite it to
/// `(stdin_sql, local_file_path_str)` so the client can stream local CSV/TSV files via `COPY ... FROM STDIN`.
pub fn parse_client_copy_from(sql: &str) -> Option<(String, String)> {
    let trimmed = sql.trim_start();
    let lower = trimmed.to_ascii_lowercase();
    if !lower.starts_with("copy ") && !lower.starts_with("copy\n") && !lower.starts_with("copy\t") {
        return None;
    }
    let after_copy = trimmed[4..].trim_start();
    if after_copy.starts_with('(') {
        return None;
    }

    let bytes = trimmed.as_bytes();
    let n = bytes.len();
    let mut i = 4;
    let mut in_double = false;
    let mut paren_depth = 0usize;

    while i < n {
        let b = bytes[i];
        if b == b'"' {
            in_double = !in_double;
            i += 1;
            continue;
        }
        if !in_double {
            if b == b'(' {
                paren_depth += 1;
                i += 1;
                continue;
            }
            if b == b')' {
                paren_depth = paren_depth.saturating_sub(1);
                i += 1;
                continue;
            }
            if paren_depth == 0 && b.is_ascii_alphabetic() {
                let start = i;
                while i < n && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                let word = &trimmed[start..i];
                if word.eq_ignore_ascii_case("from") {
                    let mut j = i;
                    while j < n && bytes[j].is_ascii_whitespace() {
                        j += 1;
                    }
                    if j < n && bytes[j] == b'\'' {
                        let path_start = j + 1;
                        let mut k = path_start;
                        while k < n && bytes[k] != b'\'' {
                            k += 1;
                        }
                        if k < n && bytes[k] == b'\'' {
                            let file_str = trimmed[path_start..k].to_string();
                            let stdin_sql =
                                format!("{}STDIN{}", &trimmed[..j], &trimmed[k + 1..]);
                            return Some((stdin_sql, file_str));
                        }
                    }
                    return None;
                }
                continue;
            }
        }
        i += 1;
    }
    None
}

/// Resolve a relative file path referenced in a `.slt` / `.test` `COPY ... FROM '...'` command.
pub fn resolve_corpus_data_file(
    test_file: &std::path::Path,
    raw_file: &str,
) -> Option<std::path::PathBuf> {
    let direct = std::path::PathBuf::from(raw_file);
    if direct.is_file() {
        return Some(direct);
    }

    if let Some(parent) = test_file.parent() {
        let rel_parent = parent.join(raw_file);
        if rel_parent.is_file() {
            return Some(rel_parent);
        }
    }

    let test_str = test_file.to_string_lossy();
    for marker in ["/datafusion/sqllogictest/", "datafusion/sqllogictest/"] {
        if let Some(idx) = test_str.find(marker) {
            let base = std::path::Path::new(&test_str[..idx + marker.len()]);
            let candidate = base.join(raw_file);
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    for marker in ["/duckdb/test/", "duckdb/test/"] {
        if let Some(idx) = test_str.find(marker) {
            let root_len = if marker.starts_with('/') {
                idx + "/duckdb/".len()
            } else {
                idx + "duckdb/".len()
            };
            let base = std::path::Path::new(&test_str[..root_len]);
            let candidate = base.join(raw_file);
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }

    None
}

/// Execute `COPY ... FROM '<local_file>' ...` by streaming file bytes over `COPY ... FROM STDIN`.
/// Returns `Some(Ok(StatementComplete(0)))` if handled as a client COPY, `Some(Err((code, msg)))` if file/copy failed,
/// or `None` if `sql` is not a `COPY ... FROM '<file>'` statement.
pub async fn try_execute_client_copy_from(
    conn: &sqllogictest_engines::postgres::PostgresSimple,
    sql: &str,
    test_file: &std::path::Path,
) -> Option<
    std::result::Result<
        sqllogictest::DBOutput<sqllogictest::DefaultColumnType>,
        (String, String),
    >,
> {
    use futures::SinkExt;

    let (stdin_sql, raw_path) = parse_client_copy_from(sql)?;
    let Some(resolved) = resolve_corpus_data_file(test_file, &raw_path) else {
        return Some(Err((
            "58P01".to_string(),
            format!("client COPY file not found: {raw_path}"),
        )));
    };

    let data = match tokio::fs::read(&resolved).await {
        Ok(b) => b,
        Err(e) => {
            return Some(Err((
                "58P01".to_string(),
                format!("failed reading {}: {e}", resolved.display()),
            )));
        }
    };

    let sink = match conn.client().copy_in(&stdin_sql).await {
        Ok(s) => s,
        Err(e) => {
            let code = e
                .code()
                .map(|c| c.code().to_string())
                .unwrap_or_else(|| "CLIENT".to_string());
            let msg = e
                .as_db_error()
                .map(|d| d.message().to_string())
                .unwrap_or_else(|| e.to_string());
            return Some(Err((code, msg)));
        }
    };

    futures::pin_mut!(sink);
    if let Err(e) = sink.send(bytes::Bytes::from(data)).await {
        let code = e
            .code()
            .map(|c| c.code().to_string())
            .unwrap_or_else(|| "CLIENT".to_string());
        return Some(Err((code, e.to_string())));
    }
    if let Err(e) = sink.close().await {
        let code = e
            .code()
            .map(|c| c.code().to_string())
            .unwrap_or_else(|| "CLIENT".to_string());
        let msg = e
            .as_db_error()
            .map(|d| d.message().to_string())
            .unwrap_or_else(|| e.to_string());
        return Some(Err((code, msg)));
    }

    Some(Ok(sqllogictest::DBOutput::StatementComplete(0)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_client_copy_from() {
        let sql = "COPY aggregate_test_100_by_sql\n    FROM '../../testing/data/csv/aggregate_test_100.csv'\n    DELIMITER ','\n    CSV HEADER;";
        let (stdin_sql, path) = parse_client_copy_from(sql).expect("should parse COPY FROM");
        assert_eq!(path, "../../testing/data/csv/aggregate_test_100.csv");
        assert_eq!(
            stdin_sql,
            "COPY aggregate_test_100_by_sql\n    FROM STDIN\n    DELIMITER ','\n    CSV HEADER;"
        );
        assert!(parse_client_copy_from("COPY (SELECT 1) TO 'foo.csv';").is_none());
        assert!(parse_client_copy_from("COPY tbl FROM STDIN;").is_none());
    }

    #[test]
    fn test_rewrite_datafusion_typed_ctas() {
        let sql = "CREATE TABLE t0(t0_id INT, t0_name TEXT, t0_int INT) AS VALUES (11, 'o', 6), (22, 'p', 7);";
        let ShimDecision::Execute(out) = prepare_sql(sql, true) else {
            panic!("expected execute");
        };
        assert_eq!(
            out,
            "CREATE TABLE t0 (t0_id INT, t0_name TEXT, t0_int INT); INSERT INTO t0 VALUES (11, 'o', 6), (22, 'p', 7);"
        );
    }

    #[test]
    fn test_double_and_duckdb_types() {
        let sql = "CREATE TABLE t (a TINYINT, b DOUBLE, c DOUBLE PRECISION, d HUGEINT, e STRING);";
        let ShimDecision::Execute(out) = prepare_sql(sql, true) else {
            panic!("expected execute");
        };
        assert_eq!(
            out,
            "CREATE TABLE t (a SMALLINT, b DOUBLE PRECISION, c DOUBLE PRECISION, d NUMERIC(38, 0), e TEXT);"
        );
    }

    #[test]
    fn test_vendor_noops() {
        assert_eq!(
            prepare_sql("PRAGMA enable_verification;", true),
            ShimDecision::NoOp("PRAGMA")
        );
        assert_eq!(
            prepare_sql("SET datafusion.execution.batch_size = 2;", true),
            ShimDecision::NoOp("SET/RESET datafusion.*")
        );
        assert_eq!(
            prepare_sql("SET default_null_order='nulls_first';", true),
            ShimDecision::NoOp("SET/RESET duckdb.*")
        );
    }
}

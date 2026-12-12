use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use anyhow::{bail, Result};
use sqllogictest::SortMode;

use super::{IngestAction, IngestStep, ParsedCorpusFile, ResolvedDialect, StepExpect, StepKind};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CompOp {
    Eq,
    Ne,
    Gt,
    Ge,
    Lt,
    Le,
}

#[derive(Clone, Debug)]
struct LoopCond {
    var: String,
    op: CompOp,
    val: String,
    skip_if: bool,
}

#[derive(Clone, Debug)]
enum AstNode {
    Statement {
        line: usize,
        expect: StepExpect,
        connection: String,
        sql: String,
        conds: Vec<LoopCond>,
    },
    Query {
        line: usize,
        col_count: usize,
        sort_mode: Option<SortMode>,
        connection: String,
        query_label: Option<String>,
        sql: String,
        conds: Vec<LoopCond>,
    },
    Loop {
        line: usize,
        var: String,
        start: i64,
        end: i64,
        is_parallel: bool,
        body: Vec<AstNode>,
    },
    Foreach {
        line: usize,
        var: String,
        tokens: Vec<String>,
        is_parallel: bool,
        body: Vec<AstNode>,
    },
    Continue {
        conds: Vec<LoopCond>,
    },
    Reconnect,
    ResetLabel {
        label: String,
    },
    Sleep {
        dur: Duration,
        conds: Vec<LoopCond>,
    },
}

fn empty_or_comment(line: &str) -> bool {
    line.is_empty() || line.starts_with('#')
}

fn parse_sort_mode(s: &str) -> Option<SortMode> {
    match s {
        "nosort" => Some(SortMode::NoSort),
        "rowsort" => Some(SortMode::RowSort),
        "valuesort" => Some(SortMode::ValueSort),
        _ => None,
    }
}

/// Check DuckDB `require <param>`: allow platform/arch/ram checks, skip DuckDB-specific extension files cleanly.
fn check_require(params: &[&str]) -> Option<String> {
    if params.is_empty() {
        return Some("require (empty)".to_string());
    }
    let p = params[0].to_lowercase();
    match p.as_str() {
        "64bit"
        | "notwindows"
        | "notmingw"
        | "notmusl"
        | "longdouble"
        | "strinline"
        | "noforcestorage"
        | "no_force_storage"
        | "nothreadsan"
        | "notdebug"
        | "skip_reload"
        | "no_alternative_verify"
        | "no_latest_storage"
        | "no_vector_verification"
        | "no_extension_autoloading"
        | "allow_unsigned_extensions"
        | "ram"
        | "disk_space"
        | "vector_size" => None,
        "windows" | "mingw" => Some(format!("require {p}")),
        "linux" if cfg!(not(target_os = "linux")) => Some("require linux".to_string()),
        "linux" => None,
        // Everything else in DuckDB `require <ext>` is either a DuckDB extension (`parquet`, `json`, `tpch`, `icu`, `httpfs`, `spatial`, ...)
        // or exact DuckDB internal block/vector size assertion.
        other => Some(format!("require {other}")),
    }
}

/// Try parsing loop variable condition expressions like `i=2`, `threadid<>0 && i>=5`.
fn try_parse_loop_conditions(expr: &str, skip_if: bool) -> Option<Vec<LoopCond>> {
    if !expr.contains(['=', '>', '<']) {
        return None;
    }
    let mut out = Vec::new();
    for part in expr.split("&&") {
        let part = part.trim();
        let ops = [
            ("<>", CompOp::Ne),
            (">=", CompOp::Ge),
            ("<=", CompOp::Le),
            (">", CompOp::Gt),
            ("<", CompOp::Lt),
            ("=", CompOp::Eq),
        ];
        let mut matched = None;
        for (sym, op) in ops {
            if let Some(idx) = part.find(sym) {
                let lhs = part[..idx].trim().to_string();
                let rhs = part[idx + sym.len()..].trim().to_string();
                matched = Some((lhs, op, rhs));
                break;
            }
        }
        let (var, op, val) = matched?;
        out.push(LoopCond {
            var,
            op,
            val,
            skip_if,
        });
    }
    Some(out)
}

/// Expand DuckDB `foreach` presets (`<signed>`, `<unsigned>`, `<integral>`, `<numeric>`, `<alltypes>`, `<compression>`, `!exclude`),
/// matching `LoopCommand::ForEachTokenReplace` in DuckDB's `sqllogic_command.cpp`.
fn expand_foreach_tokens(raw_tokens: &[String]) -> Vec<String> {
    let mut result: Vec<String> = Vec::new();
    for token in raw_tokens {
        if token.is_empty() {
            continue;
        }
        let lower = token.trim().to_lowercase();
        if let Some(stripped) = token.strip_prefix('!') {
            if let Some(pos) = result.iter().position(|x| x.eq_ignore_ascii_case(stripped)) {
                result.remove(pos);
                continue;
            }
        }
        let is_compression = lower == "<compression>";
        let is_all = lower == "<alltypes>";
        let is_numeric = is_all || lower == "<numeric>";
        let is_integral = is_numeric || lower == "<integral>";
        let is_signed = is_integral || lower == "<signed>";
        let is_unsigned = is_integral || lower == "<unsigned>";
        let is_all_types_col = lower == "<all_types_columns>";

        let mut expanded = false;
        if is_signed {
            for t in ["tinyint", "smallint", "integer", "bigint", "hugeint"] {
                result.push(t.to_string());
            }
            expanded = true;
        }
        if is_unsigned {
            for t in ["utinyint", "usmallint", "uinteger", "ubigint", "uhugeint"] {
                result.push(t.to_string());
            }
            expanded = true;
        }
        if is_numeric {
            for t in ["float", "double"] {
                result.push(t.to_string());
            }
            expanded = true;
        }
        if is_all {
            for t in ["bool", "interval", "varchar"] {
                result.push(t.to_string());
            }
            expanded = true;
        }
        if is_compression {
            for t in [
                "none",
                "uncompressed",
                "rle",
                "bitpacking",
                "dictionary",
                "fsst",
                "dict_fsst",
                "alp",
                "alprd",
            ] {
                result.push(t.to_string());
            }
            expanded = true;
        }
        if is_all_types_col {
            for t in [
                "bool",
                "tinyint",
                "smallint",
                "int",
                "bigint",
                "hugeint",
                "uhugeint",
                "utinyint",
                "usmallint",
                "uint",
                "ubigint",
                "date",
                "time",
                "timestamp",
                "float",
                "double",
                "uuid",
                "interval",
                "varchar",
                "blob",
                "bit",
            ] {
                result.push(t.to_string());
            }
            expanded = true;
        }
        if !expanded {
            result.push(token.clone());
        }
    }
    result
}

fn replace_vars(mut sql: String, env_vars: &BTreeMap<String, String>) -> String {
    for (k, v) in env_vars {
        let pat1 = format!("${{{k}}}");
        if sql.contains(&pat1) {
            sql = sql.replace(&pat1, v);
        }
        let pat2 = format!("{{{k}}}");
        if sql.contains(&pat2) {
            sql = sql.replace(&pat2, v);
        }
    }
    if let Some(td) = env_vars.get("TEST_DIR") {
        if sql.contains("__TEST_DIR__") {
            sql = sql.replace("__TEST_DIR__", td);
        }
    }
    sql
}

fn replace_single_loop_var(mut text: String, var: &str, val: &str) -> String {
    let deprecated = format!("${{{var}}}");
    if text.contains(&deprecated) {
        text = text.replace(&deprecated, val);
    }
    let modern = format!("{{{var}}}");
    if text.contains(&modern) {
        text = text.replace(&modern, val);
    }
    text
}

fn apply_loop_var(text: String, var_spec: &str, val_spec: &str) -> String {
    if var_spec.contains(',') {
        let names: Vec<&str> = var_spec.split(',').collect();
        let vals: Vec<&str> = val_spec.split(',').collect();
        if names.len() == vals.len() {
            let mut cur = text;
            for (n, v) in names.into_iter().zip(vals.into_iter()) {
                cur = replace_single_loop_var(cur, n.trim(), v.trim());
            }
            return cur;
        }
    }
    replace_single_loop_var(text, var_spec, val_spec)
}

#[derive(Clone, Debug)]
struct ActiveLoopVar {
    name: String,
    value: String,
}

fn eval_loop_conds(conds: &[LoopCond], active_loops: &[ActiveLoopVar]) -> bool {
    if conds.is_empty() {
        return true;
    }
    for cond in conds {
        let mut found_val: Option<&str> = None;
        for lv in active_loops.iter().rev() {
            if lv.name.eq_ignore_ascii_case(&cond.var) {
                found_val = Some(&lv.value);
                break;
            }
        }
        let Some(cur_val) = found_val else {
            return true;
        };
        let holds = match cond.op {
            CompOp::Eq => cur_val == cond.val,
            CompOp::Ne => cur_val != cond.val,
            CompOp::Gt | CompOp::Ge | CompOp::Lt | CompOp::Le => {
                if let (Ok(a), Ok(b)) = (cur_val.parse::<i64>(), cond.val.parse::<i64>()) {
                    match cond.op {
                        CompOp::Gt => a > b,
                        CompOp::Ge => a >= b,
                        CompOp::Lt => a < b,
                        CompOp::Le => a <= b,
                        _ => unreachable!(),
                    }
                } else {
                    false
                }
            }
        };
        if holds && cond.skip_if {
            return false;
        }
        if !holds && !cond.skip_if {
            return false;
        }
    }
    true
}

fn expand_nodes(
    file_name: &str,
    nodes: &[AstNode],
    env_vars: &BTreeMap<String, String>,
    active_loops: &mut Vec<ActiveLoopVar>,
    out_actions: &mut Vec<IngestAction>,
) -> bool {
    // Returns `true` if a `continue` triggered in the innermost loop.
    for node in nodes {
        match node {
            AstNode::Continue { conds } => {
                if eval_loop_conds(conds, active_loops) {
                    return true;
                }
            }
            AstNode::Statement {
                line,
                expect,
                connection,
                sql,
                conds,
            } => {
                if !eval_loop_conds(conds, active_loops) {
                    continue;
                }
                let mut expanded_sql = sql.clone();
                for lv in active_loops.iter() {
                    expanded_sql = apply_loop_var(expanded_sql, &lv.name, &lv.value);
                }
                expanded_sql = replace_vars(expanded_sql, env_vars);
                out_actions.push(IngestAction::Step(IngestStep {
                    loc: format!("{file_name}:{line}"),
                    connection: connection.clone(),
                    kind: StepKind::Statement,
                    expect: *expect,
                    sql: expanded_sql,
                    sort_mode: None,
                    query_label: None,
                    expected_col_count: None,
                }));
            }
            AstNode::Query {
                line,
                col_count,
                sort_mode,
                connection,
                query_label,
                sql,
                conds,
            } => {
                if !eval_loop_conds(conds, active_loops) {
                    continue;
                }
                let mut expanded_sql = sql.clone();
                for lv in active_loops.iter() {
                    expanded_sql = apply_loop_var(expanded_sql, &lv.name, &lv.value);
                }
                expanded_sql = replace_vars(expanded_sql, env_vars);
                out_actions.push(IngestAction::Step(IngestStep {
                    loc: format!("{file_name}:{line}"),
                    connection: connection.clone(),
                    kind: StepKind::Query,
                    expect: StepExpect::Ok,
                    sql: expanded_sql,
                    sort_mode: *sort_mode,
                    query_label: query_label.clone(),
                    expected_col_count: Some(*col_count),
                }));
            }
            AstNode::Loop {
                line,
                var,
                start,
                end,
                is_parallel,
                body,
            } => {
                if *is_parallel {
                    let mut threads = Vec::new();
                    let mut idx = *start;
                    while idx < *end {
                        active_loops.push(ActiveLoopVar {
                            name: var.clone(),
                            value: idx.to_string(),
                        });
                        let mut thread_actions = Vec::new();
                        let _ =
                            expand_nodes(file_name, body, env_vars, active_loops, &mut thread_actions);
                        active_loops.pop();
                        let steps: Vec<IngestStep> = thread_actions
                            .into_iter()
                            .filter_map(|a| match a {
                                IngestAction::Step(s) => Some(s),
                                _ => None,
                            })
                            .collect();
                        if !steps.is_empty() {
                            threads.push(steps);
                        }
                        idx += 1;
                    }
                    if !threads.is_empty() {
                        out_actions.push(IngestAction::ConcurrentBatch {
                            loc: format!("{file_name}:{line}"),
                            threads,
                        });
                    }
                } else {
                    let mut idx = *start;
                    while idx < *end {
                        active_loops.push(ActiveLoopVar {
                            name: var.clone(),
                            value: idx.to_string(),
                        });
                        let _ = expand_nodes(file_name, body, env_vars, active_loops, out_actions);
                        active_loops.pop();
                        idx += 1;
                    }
                }
            }
            AstNode::Foreach {
                line,
                var,
                tokens,
                is_parallel,
                body,
            } => {
                let expanded_tokens = expand_foreach_tokens(tokens);
                if *is_parallel {
                    let mut threads = Vec::new();
                    for tok in expanded_tokens {
                        let tok_val = replace_vars(tok, env_vars);
                        active_loops.push(ActiveLoopVar {
                            name: var.clone(),
                            value: tok_val,
                        });
                        let mut thread_actions = Vec::new();
                        let _ =
                            expand_nodes(file_name, body, env_vars, active_loops, &mut thread_actions);
                        active_loops.pop();
                        let steps: Vec<IngestStep> = thread_actions
                            .into_iter()
                            .filter_map(|a| match a {
                                IngestAction::Step(s) => Some(s),
                                _ => None,
                            })
                            .collect();
                        if !steps.is_empty() {
                            threads.push(steps);
                        }
                    }
                    if !threads.is_empty() {
                        out_actions.push(IngestAction::ConcurrentBatch {
                            loc: format!("{file_name}:{line}"),
                            threads,
                        });
                    }
                } else {
                    for tok in expanded_tokens {
                        let tok_val = replace_vars(tok, env_vars);
                        active_loops.push(ActiveLoopVar {
                            name: var.clone(),
                            value: tok_val,
                        });
                        let _ = expand_nodes(file_name, body, env_vars, active_loops, out_actions);
                        active_loops.pop();
                    }
                }
            }
            AstNode::Reconnect => {
                out_actions.push(IngestAction::Reconnect {
                    connection: "default".to_string(),
                });
            }
            AstNode::ResetLabel { label } => {
                out_actions.push(IngestAction::ResetLabel {
                    label: label.clone(),
                });
            }
            AstNode::Sleep { dur, conds } => {
                if eval_loop_conds(conds, active_loops) {
                    out_actions.push(IngestAction::Sleep(*dur));
                }
            }
        }
    }
    false
}

enum LoopFrame {
    Loop {
        line: usize,
        var: String,
        start: i64,
        end: i64,
        is_parallel: bool,
        body: Vec<AstNode>,
    },
    Foreach {
        line: usize,
        var: String,
        tokens: Vec<String>,
        is_parallel: bool,
        body: Vec<AstNode>,
    },
}

fn push_ast_node(root: &mut Vec<AstNode>, stack: &mut [LoopFrame], node: AstNode) {
    if let Some(top) = stack.last_mut() {
        match top {
            LoopFrame::Loop { body, .. } | LoopFrame::Foreach { body, .. } => body.push(node),
        }
    } else {
        root.push(node);
    }
}

/// Parse a DuckDB `.test` / `.test_slow` file following `SQLLogicParser` + `SQLLogicTestRunner::ExecuteScript`
/// semantics from `duckdb/test/sqlite/sqllogic_parser.cpp`.
pub fn parse_duckdb_file(
    path: &Path,
    content: &str,
    test_dir: &Path,
) -> Result<ParsedCorpusFile> {
    let file_name = path.to_string_lossy().to_string();
    let lines: Vec<&str> = content.lines().collect();
    let mut cur = 0usize;
    let mut seen_statement = false;
    let mut skip_level = 0usize;
    let mut mode_skipped_steps = 0usize;

    let mut env_vars = BTreeMap::new();
    let td_str = test_dir.to_string_lossy().to_string();
    env_vars.insert("TEST_DIR".to_string(), td_str.clone());
    env_vars.insert("TEMP_DIR".to_string(), td_str);

    // Infer DuckDB repository root if path contains `/duckdb/test/` so `{WORKING_DIRECTORY}` / `data/...` work
    if let Some(idx) = file_name.find("/duckdb/test/") {
        let root = &file_name[..idx + "/duckdb".len()];
        env_vars.insert("WORKING_DIRECTORY".to_string(), root.to_string());
        env_vars.insert("DATA_DIR".to_string(), format!("{root}/data"));
    }

    let mut root_nodes: Vec<AstNode> = Vec::new();
    let mut loop_stack: Vec<LoopFrame> = Vec::new();

    let next_statement = |cur: &mut usize, seen: &mut bool| -> bool {
        if *seen {
            while *cur < lines.len() && !empty_or_comment(lines[*cur]) {
                *cur += 1;
            }
        }
        *seen = true;
        while *cur < lines.len() && empty_or_comment(lines[*cur]) {
            *cur += 1;
        }
        *cur < lines.len()
    };

    while next_statement(&mut cur, &mut seen_statement) {
        let mut tokens: Vec<&str> = lines[cur].split_whitespace().collect();
        if tokens.is_empty() {
            continue;
        }

        // Handle leading `skipif` / `onlyif` modifiers
        let mut loop_conds: Vec<LoopCond> = Vec::new();
        let mut skip_record = false;
        while matches!(tokens.first().copied(), Some("skipif" | "onlyif")) {
            let is_skip = tokens[0] == "skipif";
            if tokens.len() < 2 {
                bail!("{file_name}:{}: skipif/onlyif missing argument", cur + 1);
            }
            let cond_arg = tokens[1];
            if let Some(mut parsed) = try_parse_loop_conditions(cond_arg, is_skip) {
                loop_conds.append(&mut parsed);
            } else {
                let sys = cond_arg.to_lowercase();
                // For PG ingestion, we treat `postgresql` / `postgres` (and `duckdb` if `onlyif duckdb`) appropriately:
                // Wait: in DuckDB's own tests, `onlyif duckdb` or `skipif sqlite` means "run on DuckDB",
                // whereas `skipif duckdb` means "skip on DuckDB". Since we want to absorb DuckDB cases into PG:
                // treat `postgresql`, `postgres`, and `duckdb` as active unless `skipif postgresql`/`skipif postgres`.
                let is_our_sys = matches!(sys.as_str(), "postgres" | "postgresql" | "duckdb");
                if sys == "duckdb" && is_skip {
                    // `skipif duckdb` in a DuckDB test means it's disabled in DuckDB too
                    skip_record = true;
                    break;
                }
                if (sys == "postgres" || sys == "postgresql") && is_skip {
                    skip_record = true;
                    break;
                }
                if !is_skip && !is_our_sys {
                    skip_record = true;
                    break;
                }
            }
            cur += 1;
            if cur >= lines.len() || empty_or_comment(lines[cur]) {
                skip_record = true;
                break;
            }
            tokens = lines[cur].split_whitespace().collect();
        }
        if skip_record {
            continue;
        }

        let cmd = tokens[0];
        let params = &tokens[1..];
        let cmd_line = cur + 1;

        if skip_level > 0 && cmd != "mode" {
            if cmd == "statement" || cmd == "query" {
                mode_skipped_steps += 1;
                // Advance past SQL and `----` result block so we don't misparse expected result lines as commands!
                cur += 1;
                while cur < lines.len() && !empty_or_comment(lines[cur]) && lines[cur] != "----" {
                    cur += 1;
                }
                if cur < lines.len() && lines[cur] == "----" {
                    cur += 1;
                    while cur < lines.len() && !lines[cur].is_empty() {
                        cur += 1;
                    }
                }
            }
            continue;
        }

        match cmd {
            "halt" => break,
            "mode" => {
                if let Some(&m) = params.first() {
                    if m == "skip" {
                        skip_level += 1;
                    } else if m == "unskip" {
                        skip_level = skip_level.saturating_sub(1);
                    }
                }
            }
            "require" => {
                if let Some(reason) = check_require(params) {
                    return Ok(ParsedCorpusFile {
                        path: path.to_path_buf(),
                        dialect: ResolvedDialect::Duckdb,
                        skip_reason: Some(reason),
                        actions: Vec::new(),
                        mode_skipped_steps,
                    });
                }
            }
            "require-env" => {
                let var = params.first().copied().unwrap_or("");
                if std::env::var(var).is_err() && !env_vars.contains_key(var) {
                    return Ok(ParsedCorpusFile {
                        path: path.to_path_buf(),
                        dialect: ResolvedDialect::Duckdb,
                        skip_reason: Some(format!("require-env {var}")),
                        actions: Vec::new(),
                        mode_skipped_steps,
                    });
                }
            }
            "require-env-not" => {
                if let Some(&var) = params.first() {
                    if std::env::var(var).is_ok() {
                        return Ok(ParsedCorpusFile {
                            path: path.to_path_buf(),
                            dialect: ResolvedDialect::Duckdb,
                            skip_reason: Some(format!("require-env-not {var}")),
                            actions: Vec::new(),
                            mode_skipped_steps,
                        });
                    }
                }
            }
            "test-env" => {
                if params.len() >= 2 {
                    let val = std::env::var(params[0]).unwrap_or_else(|_| params[1].to_string());
                    env_vars.insert(params[0].to_string(), val);
                }
            }
            "load" | "restart" | "unzip" => {
                // Embedded DuckDB storage file format / WAL reload directives
                return Ok(ParsedCorpusFile {
                    path: path.to_path_buf(),
                    dialect: ResolvedDialect::Duckdb,
                    skip_reason: Some(format!("duckdb storage directive `{cmd}`")),
                    actions: Vec::new(),
                    mode_skipped_steps,
                });
            }
            "include" => {
                if let Some(&inc_rel) = params.first() {
                    let inc_resolved = replace_vars(inc_rel.to_string(), &env_vars);
                    let inc_path = if Path::new(&inc_resolved).is_absolute() {
                        Path::new(&inc_resolved).to_path_buf()
                    } else if let Some(wd) = env_vars.get("WORKING_DIRECTORY") {
                        let candidate = Path::new(wd).join(&inc_resolved);
                        if candidate.exists() {
                            candidate
                        } else {
                            path.parent().unwrap_or(Path::new(".")).join(&inc_resolved)
                        }
                    } else {
                        path.parent().unwrap_or(Path::new(".")).join(&inc_resolved)
                    };
                    if !inc_path.exists() {
                        return Ok(ParsedCorpusFile {
                            path: path.to_path_buf(),
                            dialect: ResolvedDialect::Duckdb,
                            skip_reason: Some(format!("missing include {}", inc_rel)),
                            actions: Vec::new(),
                            mode_skipped_steps,
                        });
                    }
                    let inc_raw = fs_err::read_to_string(&inc_path)?;
                    let inc_clean = inc_raw.replace("\r\n", "\n");
                    let inc_parsed = parse_duckdb_file(&inc_path, &inc_clean, test_dir)?;
                    if let Some(reason) = inc_parsed.skip_reason {
                        return Ok(ParsedCorpusFile {
                            path: path.to_path_buf(),
                            dialect: ResolvedDialect::Duckdb,
                            skip_reason: Some(format!("included file skipped: {reason}")),
                            actions: Vec::new(),
                            mode_skipped_steps,
                        });
                    }
                    // Convert included actions into AstNodes if at top-level
                    for act in inc_parsed.actions {
                        if let IngestAction::Step(s) = act {
                            match s.kind {
                                StepKind::Statement => push_ast_node(
                                    &mut root_nodes,
                                    &mut loop_stack,
                                    AstNode::Statement {
                                        line: cmd_line,
                                        expect: s.expect,
                                        connection: s.connection,
                                        sql: s.sql,
                                        conds: Vec::new(),
                                    },
                                ),
                                StepKind::Query => push_ast_node(
                                    &mut root_nodes,
                                    &mut loop_stack,
                                    AstNode::Query {
                                        line: cmd_line,
                                        col_count: s.expected_col_count.unwrap_or(1),
                                        sort_mode: s.sort_mode,
                                        connection: s.connection,
                                        query_label: s.query_label,
                                        sql: s.sql,
                                        conds: Vec::new(),
                                    },
                                ),
                            }
                        }
                    }
                }
            }
            "set" => {
                if params.first().copied() == Some("variable") && params.len() >= 3 {
                    env_vars.insert(params[1].to_string(), params[2].to_string());
                } else if params.first().copied() == Some("seed") && params.len() >= 2 {
                    push_ast_node(
                        &mut root_nodes,
                        &mut loop_stack,
                        AstNode::Statement {
                            line: cmd_line,
                            expect: StepExpect::Maybe,
                            connection: "default".to_string(),
                            sql: format!("SELECT setseed({});", params[1]),
                            conds: Vec::new(),
                        },
                    );
                }
            }
            "reset" => {
                if params.len() >= 2 && params[0].eq_ignore_ascii_case("label") {
                    push_ast_node(
                        &mut root_nodes,
                        &mut loop_stack,
                        AstNode::ResetLabel {
                            label: params[1].to_string(),
                        },
                    );
                }
            }
            "hash-threshold" | "tags" => {}
            "reconnect" => {
                push_ast_node(&mut root_nodes, &mut loop_stack, AstNode::Reconnect);
            }
            "sleep" => {
                if params.len() >= 2 {
                    if let Ok(n) = params[0].parse::<u64>() {
                        let dur = match params[1] {
                            "second" | "seconds" | "sec" => Duration::from_secs(n),
                            "millisecond" | "milliseconds" | "milli" => Duration::from_millis(n),
                            "microsecond" | "microseconds" | "micro" => Duration::from_micros(n),
                            "nanosecond" | "nanoseconds" | "nano" => Duration::from_nanos(n),
                            _ => Duration::from_millis(0),
                        };
                        push_ast_node(
                            &mut root_nodes,
                            &mut loop_stack,
                            AstNode::Sleep {
                                dur,
                                conds: loop_conds,
                            },
                        );
                    }
                }
            }
            "continue" => {
                push_ast_node(
                    &mut root_nodes,
                    &mut loop_stack,
                    AstNode::Continue { conds: loop_conds },
                );
            }
            "loop" | "concurrentloop" => {
                if params.len() < 3 {
                    bail!("{file_name}:{cmd_line}: loop requires <var> <start> <end>");
                }
                let var = params[0].to_string();
                let start: i64 = params[1].parse()?;
                let end: i64 = params[2].parse()?;
                loop_stack.push(LoopFrame::Loop {
                    line: cmd_line,
                    var,
                    start,
                    end,
                    is_parallel: cmd == "concurrentloop",
                    body: Vec::new(),
                });
            }
            "foreach" | "concurrentforeach" => {
                if params.len() < 2 {
                    bail!("{file_name}:{cmd_line}: foreach requires <var> <tokens...>");
                }
                let var = params[0].to_string();
                let toks: Vec<String> = params[1..].iter().map(|s| (*s).to_string()).collect();
                loop_stack.push(LoopFrame::Foreach {
                    line: cmd_line,
                    var,
                    tokens: toks,
                    is_parallel: cmd == "concurrentforeach",
                    body: Vec::new(),
                });
            }
            "endloop" => {
                let Some(frame) = loop_stack.pop() else {
                    bail!("{file_name}:{cmd_line}: endloop without active loop");
                };
                let node = match frame {
                    LoopFrame::Loop {
                        line,
                        var,
                        start,
                        end,
                        is_parallel,
                        body,
                    } => AstNode::Loop {
                        line,
                        var,
                        start,
                        end,
                        is_parallel,
                        body,
                    },
                    LoopFrame::Foreach {
                        line,
                        var,
                        tokens,
                        is_parallel,
                        body,
                    } => AstNode::Foreach {
                        line,
                        var,
                        tokens,
                        is_parallel,
                        body,
                    },
                };
                push_ast_node(&mut root_nodes, &mut loop_stack, node);
            }
            "statement" => {
                if params.is_empty() {
                    bail!("{file_name}:{cmd_line}: statement missing status");
                }
                let expect = match params[0] {
                    "ok" | "debug" => StepExpect::Ok,
                    "error" => StepExpect::Error,
                    "maybe" => StepExpect::Maybe,
                    "debug_skip" => {
                        skip_level += 1;
                        StepExpect::Maybe
                    }
                    other => bail!("{file_name}:{cmd_line}: unknown statement status `{other}`"),
                };
                let connection = params
                    .get(1)
                    .map(|s| (*s).to_string())
                    .unwrap_or_else(|| "default".to_string());

                let sql_line = cur + 2;
                cur += 1;
                let mut sql = String::new();
                let mut first = true;
                while cur < lines.len() && !empty_or_comment(lines[cur]) && lines[cur] != "----" {
                    if !first {
                        sql.push('\n');
                    }
                    sql.push_str(lines[cur]);
                    first = false;
                    cur += 1;
                }
                // Consume optional `----` expected error block until single blank line!
                if cur < lines.len() && lines[cur] == "----" {
                    cur += 1;
                    while cur < lines.len() && !lines[cur].is_empty() {
                        cur += 1;
                    }
                }

                push_ast_node(
                    &mut root_nodes,
                    &mut loop_stack,
                    AstNode::Statement {
                        line: sql_line,
                        expect,
                        connection,
                        sql,
                        conds: loop_conds,
                    },
                );
            }
            "query" => {
                if params.is_empty() {
                    bail!("{file_name}:{cmd_line}: query missing column type string");
                }
                let col_count = params[0].chars().count();
                let mut sort_mode = None;
                let mut connection = "default".to_string();
                if let Some(&p1) = params.get(1) {
                    if let Some(sm) = parse_sort_mode(p1) {
                        sort_mode = Some(sm);
                    } else {
                        connection = p1.to_string();
                    }
                }
                let query_label = params.get(2).map(|s| (*s).to_string());

                let sql_line = cur + 2;
                cur += 1;
                let mut sql = String::new();
                let mut first = true;
                while cur < lines.len() && !empty_or_comment(lines[cur]) && lines[cur] != "----" {
                    if !first {
                        sql.push('\n');
                    }
                    sql.push_str(lines[cur]);
                    first = false;
                    cur += 1;
                }
                // Consume `----` expected result block until single blank line!
                if cur < lines.len() && lines[cur] == "----" {
                    cur += 1;
                    while cur < lines.len() && !lines[cur].is_empty() {
                        cur += 1;
                    }
                }

                push_ast_node(
                    &mut root_nodes,
                    &mut loop_stack,
                    AstNode::Query {
                        line: sql_line,
                        col_count,
                        sort_mode,
                        connection,
                        query_label,
                        sql,
                        conds: loop_conds,
                    },
                );
            }
            other => {
                // Unknown single-line or vendor directive -> return descriptive parse error
                bail!("{file_name}:{cmd_line}: unrecognized directive `{other}`");
            }
        }
    }

    if !loop_stack.is_empty() {
        bail!("{file_name}: missing `endloop` at EOF");
    }

    let mut actions = Vec::new();
    let mut active_loops = Vec::new();
    let _ = expand_nodes(
        &file_name,
        &root_nodes,
        &env_vars,
        &mut active_loops,
        &mut actions,
    );

    Ok(ParsedCorpusFile {
        path: path.to_path_buf(),
        dialect: ResolvedDialect::Duckdb,
        skip_reason: None,
        actions,
        mode_skipped_steps,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_duckdb_loop_foreach_and_single_blank_error() {
        let script = r#"
# name: test/sql/sample.test
# group: [sample]

statement ok
PRAGMA enable_verification

statement error
SELECT * FROM missing_tbl;
----
Catalog Error: Table with name missing_tbl does not exist!

loop i 0 3

query I
SELECT {i} + 1;
----
1

endloop

foreach type <signed> !hugeint

statement ok con1
CREATE TABLE t_{type} (x {type});

endloop
"#;
        let parsed =
            parse_duckdb_file(Path::new("sample.test"), script, Path::new("/tmp")).unwrap();
        assert!(parsed.skip_reason.is_none());
        // 1 pragma + 1 error + 3 loop queries + 4 foreach statements = 9 steps
        assert_eq!(parsed.actions.len(), 9);
    }
}

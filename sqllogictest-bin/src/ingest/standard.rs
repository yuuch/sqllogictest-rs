use std::collections::HashSet;
use std::path::Path;

use anyhow::{Context, Result};
use sqllogictest::{
    Condition, Connection, Control, DefaultColumnType, QueryExpect, Record, StatementExpect,
};

use super::{IngestAction, IngestStep, ParsedCorpusFile, ResolvedDialect, StepExpect, StepKind};

/// Strip trailing inline `# ...` comments on directive lines (`onlyif`, `skipif`, `statement`, `query`, `hash-threshold`, `halt`)
/// so that original SQLite sqllogictest files (e.g. `onlyif sqlite # empty RHS`) parse cleanly with `sqllogictest::parse_with_name`
/// without modifying the upstream corpus on disk.
fn preprocess_sqlite_directives(content: &str) -> String {
    let mut out = String::with_capacity(content.len());
    for line in content.lines() {
        let trimmed = line.trim_start();
        let first = trimmed.split_whitespace().next().unwrap_or("");
        if matches!(
            first,
            "onlyif" | "skipif" | "hash-threshold" | "halt" | "subtest"
        ) {
            if let Some(hash_idx) = line.find('#') {
                out.push_str(line[..hash_idx].trim_end());
                out.push('\n');
                continue;
            }
        }
        out.push_str(line);
        out.push('\n');
    }
    out
}

fn should_skip_conditions(conditions: &[Condition], active_labels: &HashSet<&str>) -> bool {
    for cond in conditions {
        match cond {
            Condition::OnlyIf { label } => {
                if !active_labels.contains(label.to_lowercase().as_str()) {
                    return true;
                }
            }
            Condition::SkipIf { label } => {
                if active_labels.contains(label.to_lowercase().as_str()) {
                    return true;
                }
            }
        }
    }
    false
}

fn conn_to_name(conn: &Connection) -> String {
    match conn {
        Connection::Default => "default".to_string(),
        Connection::Named(n) => n.clone(),
    }
}

pub fn parse_standard_file(
    path: &Path,
    content: &str,
    dialect: ResolvedDialect,
    is_sqlite: bool,
) -> Result<ParsedCorpusFile> {
    let name = path.to_string_lossy().to_string();
    let prepared = if is_sqlite {
        preprocess_sqlite_directives(content)
    } else {
        content.to_string()
    };

    let records = match sqllogictest::parse_with_name::<DefaultColumnType>(&prepared, name.clone())
    {
        Ok(r) => r,
        Err(e) => {
            // If a `.slt` file contains `include` directives, try `parse_file` directly if no inline comment rewrite was needed
            if !is_sqlite {
                sqllogictest::parse_file::<DefaultColumnType>(path)
                    .with_context(|| format!("failed to parse standard slt {}: {e}", name))?
            } else {
                return Err(anyhow::anyhow!(
                    "failed to parse sqlite slt {}: {e}",
                    name
                ));
            }
        }
    };

    // If standard file had `include` records when parsed from string, re-parse via `parse_file` so includes are expanded
    let has_unexpanded_include = records.iter().any(|r| matches!(r, Record::Include { .. }));
    let records = if has_unexpanded_include && !is_sqlite {
        match sqllogictest::parse_file::<DefaultColumnType>(path) {
            Ok(r) => r,
            Err(e) => {
                let msg = e.to_string();
                if msg.contains("no files found for include") || msg.contains("no such file") {
                    return Ok(ParsedCorpusFile {
                        path: path.to_path_buf(),
                        dialect,
                        skip_reason: Some(format!("missing external include ({})", e.kind())),
                        actions: Vec::new(),
                        mode_skipped_steps: 0,
                    });
                }
                return Err(e).with_context(|| format!("failed to expand includes in {}", name));
            }
        }
    } else {
        records
    };

    let active_labels: HashSet<&str> = ["postgres", "postgresql"].into_iter().collect();
    let mut actions = Vec::new();
    let mut file_sort_mode = None;
    let mut skipped_by_cond = 0usize;

    for record in records {
        match record {
            Record::Halt { .. } => break,
            Record::Control(Control::SortMode(m)) => {
                file_sort_mode = Some(m);
            }
            Record::Sleep { duration, .. } => {
                actions.push(IngestAction::Sleep(duration));
            }
            Record::Statement {
                loc,
                conditions,
                connection,
                sql,
                expected,
                ..
            } => {
                if should_skip_conditions(&conditions, &active_labels) {
                    skipped_by_cond += 1;
                    continue;
                }
                let expect = match expected {
                    StatementExpect::Ok | StatementExpect::Count(_) => StepExpect::Ok,
                    StatementExpect::Error(_) => StepExpect::Error,
                };
                actions.push(IngestAction::Step(IngestStep {
                    loc: loc.to_string(),
                    connection: conn_to_name(&connection),
                    kind: StepKind::Statement,
                    expect,
                    sql,
                    sort_mode: None,
                    query_label: None,
                    expected_col_count: None,
                }));
            }
            Record::Query {
                loc,
                conditions,
                connection,
                sql,
                expected,
                ..
            } => {
                if should_skip_conditions(&conditions, &active_labels) {
                    skipped_by_cond += 1;
                    continue;
                }
                match expected {
                    QueryExpect::Error(_) => {
                        actions.push(IngestAction::Step(IngestStep {
                            loc: loc.to_string(),
                            connection: conn_to_name(&connection),
                            kind: StepKind::Query,
                            expect: StepExpect::Error,
                            sql,
                            sort_mode: None,
                            query_label: None,
                            expected_col_count: None,
                        }));
                    }
                    QueryExpect::Results {
                        types,
                        sort_mode,
                        label,
                        ..
                    } => {
                        actions.push(IngestAction::Step(IngestStep {
                            loc: loc.to_string(),
                            connection: conn_to_name(&connection),
                            kind: StepKind::Query,
                            expect: StepExpect::Ok,
                            sql,
                            sort_mode: sort_mode.or(file_sort_mode),
                            query_label: label,
                            expected_col_count: if types.is_empty() {
                                None
                            } else {
                                Some(types.len())
                            },
                        }));
                    }
                }
            }
            Record::Let {
                loc,
                conditions,
                connection,
                sql,
                ..
            } => {
                if should_skip_conditions(&conditions, &active_labels) {
                    skipped_by_cond += 1;
                    continue;
                }
                actions.push(IngestAction::Step(IngestStep {
                    loc: loc.to_string(),
                    connection: conn_to_name(&connection),
                    kind: StepKind::Query,
                    expect: StepExpect::Ok,
                    sql,
                    sort_mode: None,
                    query_label: None,
                    expected_col_count: None,
                }));
            }
            // Intentionally ignore `Record::System` so upstream shell hooks never mutate local host state
            _ => {}
        }
    }

    Ok(ParsedCorpusFile {
        path: path.to_path_buf(),
        dialect,
        skip_reason: None,
        actions,
        mode_skipped_steps: skipped_by_cond,
    })
}

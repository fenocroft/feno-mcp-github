//! Portable WP-18 contract; keep in sync across GitHub, Forgejo and GitLab.
use serde_json::{Value, json};

fn schema(field: &str) -> Value {
    match field {
        "number" | "limit" | "max_bytes" | "tail_lines" | "line" => {
            json!({"type":"integer","minimum":1})
        }
        "include_comments" | "include_files" | "failed_only" | "draft" => json!({"type":"boolean"}),
        "labels" => json!({"type":"array","items":{"type":"string"}}),
        "event" => json!({"type":"string","enum":["COMMENT","APPROVE","REQUEST_CHANGES"]}),
        "inline_comments" => json!({"type":"array","items":object("path line body")}),
        _ => json!({"type":"string"}),
    }
}

fn object(fields: &str) -> Value {
    let mut properties = json!({});
    let mut required = Vec::new();
    for field in fields.split_ascii_whitespace() {
        if !field.ends_with('?') {
            required.push(field);
        }
        let key = field.trim_end_matches('?');
        properties[key] = schema(key);
    }
    json!({"type":"object","properties":properties,"required":required,"additionalProperties":false})
}

pub fn tools() -> Vec<Value> {
    [
        (
            "get_issue",
            true,
            "Read an issue.",
            "repo number include_comments?",
        ),
        (
            "search_issues",
            true,
            "Find up to 30 issues.",
            "repo? query? state? labels? assignee? limit?",
        ),
        (
            "get_pr",
            true,
            "Read a pull request.",
            "repo number include_files?",
        ),
        (
            "get_pr_diff",
            true,
            "Unified diff; request lockfiles explicitly.",
            "repo number path_glob? max_bytes?",
        ),
        (
            "get_ci_logs",
            true,
            "Tail failing CI jobs.",
            "repo ref_or_run_id failed_only? tail_lines?",
        ),
        (
            "post_comment",
            false,
            "Comment on issue or PR.",
            "repo number body",
        ),
        (
            "create_or_update_pr",
            false,
            "Upsert PR by head and base.",
            "repo head base title body draft?",
        ),
        (
            "submit_pr_review",
            false,
            "Review a specific commit.",
            "repo number commit_sha event body inline_comments?",
        ),
    ]
    .into_iter()
    .map(|(name, read, description, fields)| {
        json!({
            "name":name, "description":description, "inputSchema":object(fields),
            "annotations":{"readOnlyHint":read}
        })
    })
    .collect()
}

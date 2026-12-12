use std::{fmt::Write, sync::LazyLock};

use anyhow::{Context, Result, bail, ensure};
use reqwest::{Method, StatusCode};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::api::{ApiStatus, GitHub, Repo, array, clip, string};

#[derive(Deserialize)]
struct Item {
    repo: String,
    number: u64,
}

impl Item {
    fn repo(&self) -> Result<Repo<'_>> {
        ensure!(self.number > 0, "number must be positive");
        Repo::parse(&self.repo)
    }
}

#[derive(Deserialize)]
struct Issue {
    #[serde(flatten)]
    item: Item,
    #[serde(default)]
    include_comments: bool,
}

#[derive(Deserialize)]
struct Pull {
    #[serde(flatten)]
    item: Item,
    #[serde(default)]
    include_files: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Search {
    repo: Option<String>,
    query: Option<String>,
    state: Option<String>,
    #[serde(default)]
    labels: Vec<String>,
    assignee: Option<String>,
    limit: Option<usize>,
}

#[derive(Deserialize)]
struct Comment {
    #[serde(flatten)]
    item: Item,
    body: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Upsert {
    repo: String,
    head: String,
    base: String,
    title: String,
    body: String,
    draft: Option<bool>,
}

#[derive(Deserialize)]
struct Review {
    #[serde(flatten)]
    item: Item,
    commit_sha: String,
    event: ReviewEvent,
    body: String,
    #[serde(default)]
    inline_comments: Vec<InlineComment>,
}

#[derive(Deserialize, serde::Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum ReviewEvent {
    Comment,
    Approve,
    RequestChanges,
}

#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct InlineComment {
    path: String,
    line: u64,
    body: String,
}

impl GitHub {
    pub async fn call_tool(&self, name: &str, arguments: Value) -> Result<Value> {
        ensure!(arguments.is_object(), "tool arguments must be an object");
        match name {
            "get_issue" => self.issue(args(arguments)?).await,
            "search_issues" => self.search(args(arguments)?).await,
            "get_pr" => self.pull(args(arguments)?).await,
            "get_pr_diff" => self.diff(args(arguments)?).await,
            "get_ci_logs" => self.ci(args(arguments)?).await,
            "post_comment" => self.comment(args(arguments)?).await,
            "create_or_update_pr" => self.upsert(args(arguments)?).await,
            "submit_pr_review" => self.review(args(arguments)?).await,
            _ => bail!("unknown GitHub tool"),
        }
    }

    async fn issue(&self, input: Issue) -> Result<Value> {
        let repo = input.item.repo()?;
        let number = input.item.number.to_string();
        let issue = self.repo_json(&repo, &["issues", &number]).await?;
        let mut output = format!(
            "# #{} {}\n\nState: {} · Author: {} · Updated: {}\nLabels: {}\nAssignees: {}\n\n{}\n",
            number,
            cell(string(&issue, "title")),
            cell(string(&issue, "state")),
            cell(string(&issue["user"], "login")),
            cell(string(&issue, "updated_at")),
            list_field(&issue["labels"], "name"),
            list_field(&issue["assignees"], "login"),
            markdown(string(&issue, "body"), 8_000)
        );
        if input.include_comments {
            let count = issue["comments"].as_u64().unwrap_or(10);
            // GitHub issue comments are ordered by ascending ID; the Issue count gives
            // the last page and whether the ten newest comments span two pages.
            let last = count.div_ceil(100).max(1);
            let first = count.saturating_sub(10) / 100 + 1;
            let page = first.to_string();
            let mut latest = self
                .get(
                    &repo.path(&["issues", &number, "comments"]),
                    &[("per_page", "100"), ("page", &page)],
                )
                .await?;
            if last != first {
                let end = self
                    .get(
                        &repo.path(&["issues", &number, "comments"]),
                        &[("per_page", "100"), ("page", &last.to_string())],
                    )
                    .await?;
                latest
                    .as_array_mut()
                    .context("expected GitHub comments")?
                    .extend_from_slice(array(&end)?);
            }
            let comments = array(&latest)?;
            output.push_str("\n## Latest comments\n");
            for comment in &comments[comments.len().saturating_sub(10)..] {
                let _ = writeln!(
                    output,
                    "\n**{}** · {}\n{}\n",
                    cell(string(&comment["user"], "login")),
                    cell(string(comment, "created_at")),
                    markdown(string(comment, "body"), 1_500)
                );
            }
        }
        Ok(output.into())
    }

    async fn search(&self, input: Search) -> Result<Value> {
        let limit = input.limit.unwrap_or(20).min(30);
        ensure!(limit > 0, "limit must be positive");
        let repo = input.repo.as_deref().map(Repo::parse).transpose()?;
        let mut query = String::from("is:issue");
        if let Some(query_text) = &input.query {
            bounded(query_text, 256, "query", true)?;
            // Keep raw GitHub text search syntax (including quoted phrases). Place
            // it last so an unmatched quote cannot absorb structured qualifiers.
        }
        if let Some(repo) = &repo {
            let _ = write!(query, " repo:{}", repo.slug());
        }
        if let Some(state) = &input.state {
            match state.as_str() {
                "open" | "closed" => {
                    let _ = write!(query, " state:{state}");
                }
                "all" => {}
                _ => bail!("state must be open, closed or all"),
            }
        }
        ensure!(input.labels.len() <= 20, "too many labels");
        for label in &input.labels {
            qualifier(&mut query, "label", label)?;
        }
        if let Some(assignee) = &input.assignee {
            qualifier(&mut query, "assignee", assignee)?;
        }
        if let Some(query_text) = &input.query {
            query.push(' ');
            query.push_str(query_text);
        }
        let result = self
            .get(
                &["search".into(), "issues".into()],
                &[
                    ("q", &query),
                    ("per_page", &limit.to_string()),
                    ("sort", "updated"),
                    ("order", "desc"),
                ],
            )
            .await?;
        let mut output =
            String::from("| # | State | Labels | Title | Updated |\n|---|---|---|---|---|\n");
        let repository_path = repo
            .as_ref()
            .map(|repo| self.url(&repo.path(&[])))
            .transpose()?;
        for issue in array(&result["items"])?
            .iter()
            .filter(|issue| {
                issue["pull_request"].is_null()
                    && repository_path.as_ref().is_none_or(|expected| {
                        reqwest::Url::parse(string(issue, "repository_url")).is_ok_and(|actual| {
                            actual.origin() == expected.origin()
                                && actual.path().eq_ignore_ascii_case(expected.path())
                        })
                    })
            })
            .take(limit)
        {
            let _ = writeln!(
                output,
                "| #{} | {} | {} | {} | {} |",
                issue["number"].as_u64().unwrap_or_default(),
                cell(string(issue, "state")),
                list_field(&issue["labels"], "name"),
                cell(string(issue, "title")),
                cell(string(issue, "updated_at")),
            );
        }
        if result["incomplete_results"].as_bool() == Some(true) {
            output.push_str("\nGitHub reported incomplete search results.");
        }
        Ok(output.into())
    }

    async fn pull(&self, input: Pull) -> Result<Value> {
        let repo = input.item.repo()?;
        let number = input.item.number.to_string();
        let pull = self.repo_json(&repo, &["pulls", &number]).await?;
        let reviews_path = repo.path(&["pulls", &number, "reviews"]);
        let comments_path = repo.path(&["pulls", &number, "comments"]);
        let (reviews, comments) = tokio::try_join!(
            self.get(&reviews_path, &[("per_page", "100")]),
            self.get(&comments_path, &[("per_page", "30"), ("direction", "desc")]),
        )?;
        let mut output = format!(
            "# #{} {}\n\nAuthor: {} · State: {} · Draft: {} · Mergeability: {}\nBase: `{}` `{}` · Head: `{}` `{}`\nChanged files: {}\n\n{}\n",
            number,
            cell(string(&pull, "title")),
            cell(string(&pull["user"], "login")),
            cell(string(&pull, "state")),
            pull["draft"],
            pull["mergeable"]
                .as_bool()
                .map_or("unknown", |value| if value {
                    "mergeable"
                } else {
                    "conflicting"
                }),
            cell(string(&pull["base"], "ref")),
            cell(string(&pull["base"], "sha")),
            cell(string(&pull["head"], "ref")),
            cell(string(&pull["head"], "sha")),
            pull["changed_files"].as_u64().unwrap_or_default(),
            markdown(string(&pull, "body"), 6_000),
        );
        output.push_str("\n## Reviews\n");
        let reviews = array(&reviews)?;
        let mut reviewers = std::collections::HashSet::new();
        for review in reviews
            .iter()
            .rev()
            .filter(|review| {
                let login = string(&review["user"], "login");
                !login.is_empty()
                    && string(review, "state") != "COMMENTED"
                    && reviewers.insert(login)
            })
            .take(20)
        {
            let _ = writeln!(
                output,
                "- {}: {}",
                cell(string(&review["user"], "login")),
                cell(string(review, "state"))
            );
        }
        for review in reviews
            .iter()
            .rev()
            .filter(|review| !string(review, "body").is_empty())
            .take(8)
        {
            let _ = writeln!(
                output,
                "- {} ({}): {}",
                cell(string(&review["user"], "login")),
                cell(string(review, "state")),
                markdown(string(review, "body"), 900)
            );
        }
        output.push_str("\n## Inline review threads (latest comments)\n");
        let mut threads = std::collections::BTreeMap::new();
        let comments = array(&comments)?;
        for comment in comments.iter().rev() {
            let root = comment["in_reply_to_id"]
                .as_u64()
                .or(comment["id"].as_u64());
            threads.entry(root).or_insert_with(Vec::new).push(comment);
        }
        for (root, thread) in threads {
            let location = thread[0];
            let line = location["line"]
                .as_u64()
                .or(location["original_line"].as_u64());
            let _ = writeln!(
                output,
                "- `{}`:{} (thread {})",
                cell(string(location, "path")),
                line.map_or("-".into(), |line| line.to_string()),
                root.unwrap_or_default()
            );
            for comment in thread {
                let _ = writeln!(
                    output,
                    "  - {}: {}",
                    cell(string(&comment["user"], "login")),
                    markdown(string(comment, "body"), 900)
                );
            }
        }
        if input.include_files {
            let files = self
                .get(
                    &repo.path(&["pulls", &number, "files"]),
                    &[("per_page", "100")],
                )
                .await?;
            output.push_str("\n## Changed files\n");
            for file in array(&files)?.iter().take(100) {
                let _ = writeln!(
                    output,
                    "- `{}` ({}, +{}/-{})",
                    cell(string(file, "filename")),
                    cell(string(file, "status")),
                    file["additions"].as_u64().unwrap_or_default(),
                    file["deletions"].as_u64().unwrap_or_default()
                );
            }
            if pull["changed_files"].as_u64().unwrap_or_default() > 100 {
                output.push_str("- Additional changed files omitted.\n");
            }
        }
        Ok(clip(&output, 48 * 1024).to_owned().into())
    }

    async fn comment(&self, input: Comment) -> Result<Value> {
        let repo = input.item.repo()?;
        bounded(&input.body, 65_536, "body", false)?;
        let url = self.url(&repo.path(&["issues", &input.item.number.to_string(), "comments"]))?;
        let result = self
            .json(Method::POST, url, Some(&json!({"body": input.body})))
            .await?;
        Ok(receipt(&result))
    }

    async fn upsert(&self, input: Upsert) -> Result<Value> {
        let repo = Repo::parse(&input.repo)?;
        let (owner, branch) = input
            .head
            .split_once(':')
            .unwrap_or((repo.owner, &input.head));
        Repo::parse(&format!("{owner}/{}", repo.name))?;
        git_ref(branch)?;
        git_ref(&input.base)?;
        bounded(&input.title, 256, "title", false)?;
        bounded(&input.body, 65_536, "body", true)?;
        let _write_lock = self.writes.lock().await;
        let head = format!("{owner}:{branch}");
        let existing = self.open_pull(&repo, &head, &input.base).await?;
        let pull = if let Some(existing) = existing {
            existing
        } else {
            let url = self.url(&repo.path(&["pulls"]))?;
            let body = json!({
                "head": input.head, "base": input.base, "title": input.title,
                "body": input.body, "draft": input.draft.unwrap_or(false)
            });
            match self.json(Method::POST, url, Some(&body)).await {
                Ok(pull) => return Ok(receipt(&pull)),
                Err(err)
                    if err
                        .downcast_ref::<ApiStatus>()
                        .is_some_and(|status| status.0 == StatusCode::UNPROCESSABLE_ENTITY) =>
                {
                    // Another client may have created the same PR after our lookup.
                    self.open_pull(&repo, &head, &input.base)
                        .await?
                        .ok_or(err)?
                }
                Err(err) => return Err(err),
            }
        };

        let number = pull["number"]
            .as_u64()
            .context("missing GitHub pull request number")?
            .to_string();
        let mut result = pull.clone();
        if string(&pull, "title") != input.title || string(&pull, "body") != input.body {
            let url = self.url(&repo.path(&["pulls", &number]))?;
            let body = json!({"title": input.title, "body": input.body});
            result = self.json(Method::PATCH, url, Some(&body)).await?;
        }
        if let Some(draft) = input.draft
            && result["draft"].as_bool().or(pull["draft"].as_bool()) != Some(draft)
        {
            let node = result["node_id"]
                .as_str()
                .or(pull["node_id"].as_str())
                .context("missing GitHub pull request node ID")?;
            let operation = if draft {
                "convertPullRequestToDraft"
            } else {
                "markPullRequestReadyForReview"
            };
            let document = format!(
                "mutation($id: ID!) {{ {operation}(input: {{pullRequestId: $id}}) {{ pullRequest {{ isDraft }} }} }}"
            );
            let changed = self
                .graphql(&json!({"query": document, "variables": {"id": node}}))
                .await?;
            ensure!(
                changed["data"][operation]["pullRequest"]["isDraft"].as_bool() == Some(draft),
                "GitHub did not confirm the pull request draft change"
            );
            result["draft"] = draft.into();
        }
        Ok(receipt(&result))
    }

    async fn open_pull(&self, repo: &Repo<'_>, head: &str, base: &str) -> Result<Option<Value>> {
        let list = self
            .get(
                &repo.path(&["pulls"]),
                &[
                    ("head", head),
                    ("base", base),
                    ("state", "open"),
                    ("per_page", "2"),
                ],
            )
            .await?;
        let pulls = array(&list)?;
        ensure!(
            pulls.len() <= 1,
            "multiple open pull requests match head and base"
        );
        Ok(pulls.first().cloned())
    }

    async fn review(&self, input: Review) -> Result<Value> {
        let repo = input.item.repo()?;
        ensure!(
            input.commit_sha.len() == 40 && input.commit_sha.bytes().all(|b| b.is_ascii_hexdigit()),
            "commit_sha must be a full 40-character SHA"
        );
        bounded(&input.body, 65_536, "body", true)?;
        ensure!(
            input.inline_comments.len() <= 50,
            "too many inline comments"
        );
        let mut comments = Vec::new();
        for comment in &input.inline_comments {
            bounded(&comment.path, 1024, "path", false)?;
            bounded(&comment.body, 16_384, "inline comment body", false)?;
            ensure!(
                comment.line > 0
                    && !comment.path.chars().any(char::is_control)
                    && comment
                        .path
                        .split('/')
                        .all(|part| !matches!(part, "" | "." | "..")),
                "inline comment needs a repository-relative path and positive line number"
            );
            comments.push(json!({
                "path": comment.path, "line": comment.line, "side": "RIGHT", "body": comment.body
            }));
        }
        ensure!(
            matches!(input.event, ReviewEvent::Approve) || !input.body.trim().is_empty(),
            "body is required for COMMENT and REQUEST_CHANGES reviews"
        );
        let url = self.url(&repo.path(&["pulls", &input.item.number.to_string(), "reviews"]))?;
        let body = json!({
            "commit_id": input.commit_sha, "event": input.event,
            "body": input.body, "comments": comments
        });
        Ok(receipt(&self.json(Method::POST, url, Some(&body)).await?))
    }
}

pub(crate) fn args<T: serde::de::DeserializeOwned>(value: Value) -> Result<T> {
    serde_json::from_value(value)
        .map_err(|_| anyhow::anyhow!("invalid tool arguments; check the input schema"))
}

pub(crate) fn bounded(text: &str, max: usize, key: &str, empty: bool) -> Result<()> {
    ensure!(
        text.len() <= max && (empty || !text.trim().is_empty()) && !text.contains('\0'),
        "invalid {key}"
    );
    Ok(())
}

pub(crate) fn git_ref(name: &str) -> Result<()> {
    bounded(name, 1024, "branch", false)?;
    ensure!(
        name != "@"
            && !name.contains("..")
            && !name.contains("@{")
            && !name.ends_with('.')
            && !name
                .bytes()
                .any(|byte| byte.is_ascii_control() || b" ~^:?*[\\\"".contains(&byte))
            && name
                .split('/')
                .all(|part| !part.is_empty() && !part.starts_with('.') && !part.ends_with(".lock")),
        "invalid branch"
    );
    Ok(())
}

fn qualifier(query: &mut String, key: &str, value: &str) -> Result<()> {
    bounded(value, 100, key, false)?;
    ensure!(
        !value
            .chars()
            .any(|c| c.is_control() || matches!(c, '"' | '\\')),
        "invalid {key}"
    );
    let _ = write!(query, " {key}:\"{value}\"");
    Ok(())
}

fn receipt(result: &Value) -> Value {
    let mut output = json!({"id": result["id"], "url": result["html_url"]});
    for key in ["number", "state", "draft"] {
        if let Some(value) = result.get(key) {
            output[key] = value.clone();
        }
    }
    output
}

fn list_field(values: &Value, key: &str) -> String {
    values
        .as_array()
        .into_iter()
        .flatten()
        .take(20)
        .map(|value| cell(string(value, key)))
        .collect::<Vec<_>>()
        .join(", ")
}

pub(crate) fn cell(value: &str) -> String {
    markdown(value, 250)
        .replace(['\n', '\r'], " ")
        .replace('|', "\\|")
}

fn markdown(value: &str, max: usize) -> String {
    static HTML: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(r"(?is)<!--.*?(?:-->|$)|</?[a-z][a-z0-9-]*(?:\s[^<>]*?)?/?>").unwrap()
    });
    let cleaned = HTML.replace_all(clip(value, max.saturating_mul(4)), "");
    clip(&cleaned, max).to_owned()
}

use std::{
    collections::VecDeque,
    fmt::Write,
    io::{Cursor, Read},
};

use anyhow::{Context, Result, ensure};
use reqwest::StatusCode;
use serde::Deserialize;
use serde_json::Value;
use time::{Duration, OffsetDateTime, format_description::well_known::Rfc3339};
use vte::{Parser, Perform};
use zip::ZipArchive;

use crate::{
    api::{ApiStatus, CONTENT_LIMIT, GitHub, Repo, array, clip, id, string},
    tools::{bounded, cell, git_ref},
};

const OUTPUT_LIMIT: usize = 48 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Ci {
    repo: String,
    ref_or_run_id: String,
    failed_only: Option<bool>,
    tail_lines: Option<usize>,
}

impl GitHub {
    pub(crate) async fn ci(&self, input: Ci) -> Result<Value> {
        let repo = Repo::parse(&input.repo)?;
        let failed_only = input.failed_only.unwrap_or(true);
        let tail_lines = input.tail_lines.unwrap_or(250).min(1_000);
        ensure!(tail_lines > 0, "tail_lines must be positive");
        let runs = self.find_runs(&repo, &input.ref_or_run_id).await?;
        let mut output = String::new();
        let mut checked_jobs = 0;
        for run in runs
            .iter()
            .filter(|run| !failed_only || string(run, "conclusion").is_empty() || failed_job(run))
            .take(5)
        {
            let run_id = id(run)?;
            let jobs = if let Some(attempt) = run["run_attempt"].as_u64() {
                self.get(
                    &repo.path(&[
                        "actions",
                        "runs",
                        &run_id,
                        "attempts",
                        &attempt.to_string(),
                        "jobs",
                    ]),
                    &[("per_page", "100")],
                )
                .await?
            } else {
                self.get(
                    &repo.path(&["actions", "runs", &run_id, "jobs"]),
                    &[("per_page", "100"), ("filter", "latest")],
                )
                .await?
            };
            let mut archive = None;
            let mut archive_requested = false;
            let jobs = array(&jobs["jobs"])?;
            for job in jobs {
                if failed_only && !failed_job(job) {
                    continue;
                }
                if checked_jobs >= 12 || output.len() >= OUTPUT_LIMIT - 512 {
                    output.push_str("\n[additional CI logs omitted]\n");
                    return Ok(clip(&output, OUTPUT_LIMIT).to_owned().into());
                }
                let job_id = id(job)?;
                let _ = writeln!(
                    output,
                    "\n## {} / {} (run {run_id}, job {job_id})",
                    cell(string(run, "name")),
                    cell(string(job, "name"))
                );
                let bytes = (OUTPUT_LIMIT - 256)
                    .saturating_sub(output.len())
                    .min(12 * 1024);
                let steps = job["steps"].as_array().map_or(&[][..], Vec::as_slice);
                let job_name = log_file_component(string(job, "name"));
                let unique_name = jobs
                    .iter()
                    .filter(|other| log_file_component(string(other, "name")) == job_name)
                    .take(2)
                    .count()
                    == 1;
                if failed_only && steps.len() > 1 && steps.iter().any(failed_job) && unique_name {
                    if !archive_requested {
                        archive_requested = true;
                        archive = self.run_archive(&repo, run, &run_id).await.ok();
                    }
                    if let Some(archive) = &mut archive
                        && let Some(log) = exact_step_log(archive, job, steps)
                    {
                        output.push_str(&log_tail(
                            &strip_controls(&log),
                            job,
                            false,
                            tail_lines,
                            bytes,
                        ));
                        checked_jobs += 1;
                        continue;
                    }
                }
                let url = self.url(&repo.path(&["actions", "jobs", &job_id, "logs"]))?;
                let log = match self.action_log(url, "text/plain").await {
                    Ok(log) => log,
                    Err(error) => {
                        let _ = writeln!(output, "[job logs unavailable: {error}]");
                        checked_jobs += 1;
                        continue;
                    }
                };
                let log = strip_controls(&String::from_utf8_lossy(&log));
                let tail = log_tail(&log, job, failed_only, tail_lines, bytes);
                if tail.is_empty() {
                    output.push_str(
                        "[failing step could not be isolated in the available job log]\n",
                    );
                } else {
                    output.push_str(&tail);
                }
                checked_jobs += 1;
            }
        }
        if output.is_empty() {
            output.push_str(if failed_only {
                "No failing GitHub Actions jobs found."
            } else {
                "No GitHub Actions jobs found."
            });
        }
        Ok(output.into())
    }

    async fn run_archive(&self, repo: &Repo<'_>, run: &Value, id: &str) -> Result<LogArchive> {
        let path = if let Some(attempt) = run["run_attempt"].as_u64() {
            repo.path(&[
                "actions",
                "runs",
                id,
                "attempts",
                &attempt.to_string(),
                "logs",
            ])
        } else {
            repo.path(&["actions", "runs", id, "logs"])
        };
        let bytes = self.action_log(self.url(&path)?, "application/zip").await?;
        Ok(ZipArchive::new(Cursor::new(bytes))?)
    }

    async fn find_runs(&self, repo: &Repo<'_>, reference: &str) -> Result<Vec<Value>> {
        bounded(reference, 1024, "ref_or_run_id", false)?;
        let explicit_pr = reference
            .strip_prefix('#')
            .or_else(|| reference.strip_prefix("pr/"))
            .or_else(|| {
                reference.strip_prefix("refs/pull/").and_then(|value| {
                    value
                        .strip_suffix("/head")
                        .or_else(|| value.strip_suffix("/merge"))
                })
            });
        let lookup = explicit_pr.unwrap_or(reference.strip_prefix("run/").unwrap_or(reference));
        let is_number = !lookup.is_empty() && lookup.bytes().all(|byte| byte.is_ascii_digit());
        if explicit_pr.is_some() || reference.starts_with("run/") {
            ensure!(is_number, "invalid PR number or workflow run ID");
        }
        if is_number && explicit_pr.is_none() {
            match self.repo_json(repo, &["actions", "runs", lookup]).await {
                Ok(run) => return Ok(vec![run]),
                Err(error)
                    if !reference.starts_with("run/")
                        && error
                            .downcast_ref::<ApiStatus>()
                            .is_some_and(|status| status.0 == StatusCode::NOT_FOUND) => {}
                Err(error) => return Err(error),
            }
        }
        let pull;
        let (key, value) = if explicit_pr.is_some() || is_number {
            pull = self.repo_json(repo, &["pulls", lookup]).await?;
            let sha = pull["head"]["sha"]
                .as_str()
                .context("missing PR head SHA")?;
            ensure!(!sha.is_empty(), "missing PR head SHA");
            ("head_sha", sha)
        } else if reference.len() == 40 && reference.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            ("head_sha", reference)
        } else {
            let branch = reference.strip_prefix("refs/heads/").unwrap_or(reference);
            git_ref(branch)?;
            ("branch", branch)
        };
        let result = self
            .get(
                &repo.path(&["actions", "runs"]),
                &[(key, value), ("per_page", "20")],
            )
            .await?;
        Ok(array(&result["workflow_runs"])?.to_vec())
    }
}

fn failed_job(job: &Value) -> bool {
    matches!(
        string(job, "conclusion"),
        "failure" | "timed_out" | "startup_failure" | "action_required"
    )
}

type LogArchive = ZipArchive<Cursor<Vec<u8>>>;

fn log_file_component(name: &str) -> String {
    name.replace(['/', '\\', ':', '*', '?', '"', '<', '>', '|'], "_")
}

fn exact_step_log(archive: &mut LogArchive, job: &Value, steps: &[Value]) -> Option<String> {
    let job_name = string(job, "name");
    if job_name.is_empty() {
        return None;
    }
    let safe_name = log_file_component(job_name);
    let mut output = Vec::new();
    for step in steps.iter().filter(|step| failed_job(step)) {
        let step_number = step["number"].as_u64()?;
        let step_name = string(step, "name");
        let safe_step = log_file_component(step_name);
        let path = {
            let mut matching = archive
                .file_names()
                .filter_map(|name| {
                    let name = name.ok()?;
                    let (folder, filename) = name.rsplit_once('/')?;
                    let (number, step) = filename.strip_suffix(".txt")?.split_once('_')?;
                    ((folder == job_name || folder == safe_name)
                        && (step == step_name || step == safe_step))
                        .then(|| (number.parse::<u64>().ok(), name.to_string()))
                })
                .collect::<Vec<_>>();
            // The archived step number can differ across runners. Require
            // its title to match so a successful neighbor cannot be selected.
            if matching.len() > 1 {
                matching.retain(|(number, _)| *number == Some(step_number));
            }
            let [(_, path)] = matching.as_slice() else {
                return None;
            };
            (*path).to_owned()
        };
        let mut file = archive.by_name(&path).ok()?;
        let remaining = CONTENT_LIMIT.saturating_sub(output.len());
        if !file.is_file() || file.size() >= remaining as u64 {
            return None;
        }
        // Bound actual decompressed bytes independently of ZIP metadata.
        (&mut file)
            .take(remaining as u64)
            .read_to_end(&mut output)
            .ok()?;
        if output.len() >= CONTENT_LIMIT {
            return None;
        }
        if !output.ends_with(b"\n") {
            output.push(b'\n');
        }
    }
    Some(String::from_utf8_lossy(&output).into_owned())
}

#[derive(Default)]
struct LogText(String);

impl Perform for LogText {
    fn print(&mut self, character: char) {
        self.0.push(character);
    }

    fn execute(&mut self, byte: u8) {
        if matches!(byte, b'\n' | b'\r' | b'\t') {
            self.0.push(byte as char);
        }
    }
}

fn strip_controls(log: &str) -> String {
    let mut output = LogText::default();
    Parser::new().advance(&mut output, log.as_bytes());
    output.0
}

fn timestamp(text: &str) -> Option<OffsetDateTime> {
    OffsetDateTime::parse(text, &Rfc3339).ok()
}

fn log_tail(log: &str, job: &Value, failed_only: bool, lines: usize, bytes: usize) -> String {
    let all = job["steps"].as_array().map_or(&[][..], Vec::as_slice);
    let windows: Vec<_> = all
        .iter()
        .enumerate()
        .filter(|(_, step)| failed_job(step))
        .filter_map(|(index, step)| {
            let mut start = timestamp(string(step, "started_at"))?;
            let prior_end = all[..index]
                .iter()
                .rev()
                .find_map(|prior| timestamp(string(prior, "completed_at")));
            if prior_end.is_some_and(|prior| prior.unix_timestamp() == start.unix_timestamp()) {
                start = start.checked_add(Duration::SECOND)?;
            }
            let end = all[index + 1..]
                .iter()
                .find_map(|next| timestamp(string(next, "started_at")));
            let completed = timestamp(string(step, "completed_at"));
            Some((start, end, completed))
        })
        .collect();
    // Some runners return a job-level failure without any step records. A
    // known single failed step also cannot be confused with a successful step.
    let whole_log = !failed_only || all.is_empty() || (all.len() == 1 && failed_job(&all[0]));
    let mut tail = VecDeque::new();
    let mut previous_in_step = false;
    let mut length = 0;
    for line in log.lines() {
        let (time, text) = line
            .split_once(' ')
            .and_then(|(prefix, text)| timestamp(prefix).map(|time| (Some(time), text)))
            .unwrap_or((None, line));
        if let Some(time) = time {
            previous_in_step = windows.iter().any(|(start, end, completed)| {
                time >= *start
                    && end.is_none_or(|end| time < end)
                    && completed.is_none_or(|done| time.unix_timestamp() <= done.unix_timestamp())
            });
        }
        if !whole_log && !previous_in_step {
            continue;
        }
        let mut start = text.len().saturating_sub(bytes.saturating_sub(1));
        while !text.is_char_boundary(start) {
            start += 1;
        }
        let text = &text[start..];
        tail.push_back(text);
        length += text.len() + 1;
        while tail.len() > lines || length > bytes {
            length -= tail.pop_front().expect("tail has at least one line").len() + 1;
        }
    }
    let mut output = String::with_capacity(length);
    for line in tail {
        let _ = writeln!(output, "{line}");
    }
    output
}

#[cfg(test)]
mod tests {
    use super::log_tail;
    use serde_json::json;

    #[test]
    fn failing_step_window_compares_offsets_and_fractional_seconds() {
        let job = json!({"steps": [
            {"conclusion": "success", "completed_at": "2026-01-01T01:00:01+01:00"},
            {"conclusion": "failure", "started_at": "2026-01-01T00:00:01Z", "completed_at": "2026-01-01T00:00:03Z"},
            {"conclusion": "success", "started_at": "2026-01-01T01:00:03.5+01:00"}
        ]});
        let log = concat!(
            "2026-01-01T00:00:01.9Z ambiguous previous step\n",
            "2026-01-01T00:00:02Z failure starts\n",
            "2026-01-01T00:00:03.499Z final failure line\n",
            "2026-01-01T00:00:03.5Z next step starts\n",
        );
        assert_eq!(
            log_tail(log, &job, true, 10, 1024),
            "failure starts\nfinal failure line\n"
        );
    }
}

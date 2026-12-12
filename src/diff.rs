use std::fmt::Write;

use anyhow::{Context, Result, ensure};
use globset::{GlobBuilder, GlobMatcher};
use reqwest::{Method, header::HeaderMap};
use serde::Deserialize;
use serde_json::Value;

use crate::{
    api::{CONTENT_LIMIT, GitHub, Repo, clip, text_response},
    tools::bounded,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Diff {
    repo: String,
    number: u64,
    path_glob: Option<String>,
    max_bytes: Option<usize>,
}

impl GitHub {
    pub(crate) async fn diff(&self, input: Diff) -> Result<Value> {
        let repo = Repo::parse(&input.repo)?;
        ensure!(input.number > 0, "number must be positive");
        let glob = input
            .path_glob
            .as_deref()
            .map(|pattern| {
                bounded(pattern, 1024, "path_glob", false)?;
                Ok::<_, anyhow::Error>(
                    GlobBuilder::new(pattern)
                        .literal_separator(true)
                        .build()
                        .context("invalid path_glob")?
                        .compile_matcher(),
                )
            })
            .transpose()?;
        let limit = input.max_bytes.unwrap_or(24 * 1024).min(128 * 1024);
        ensure!(limit > 0, "max_bytes must be positive");
        let url = self.url(&repo.path(&["pulls", &input.number.to_string()]))?;
        let response = self
            .send(
                Method::GET,
                url,
                "application/vnd.github.diff",
                HeaderMap::new(),
                None,
            )
            .await?;
        let diff = text_response(response, CONTENT_LIMIT).await?;
        Ok(filter(&diff, glob.as_ref(), limit).into())
    }
}

fn filter(diff: &str, glob: Option<&GlobMatcher>, limit: usize) -> String {
    let mut notes = String::new();
    let mut patches = String::new();
    let mut oversized = false;
    let lines: Vec<_> = diff.split_inclusive('\n').collect();
    let mut starts = lines
        .iter()
        .enumerate()
        .filter_map(|(index, line)| line.starts_with("diff --git ").then_some(index))
        .chain(std::iter::once(lines.len()))
        .peekable();
    while let Some(start) = starts.next() {
        let Some(&end) = starts.peek() else { break };
        let section = &lines[start..end];
        let header = section[0].trim_end_matches(['\r', '\n']);
        let Some((mut old, mut new)) = header_paths(header) else {
            continue;
        };
        // The marker names also disambiguate unquoted filenames containing " b/".
        for line in section
            .iter()
            .skip(1)
            .take_while(|line| !line.starts_with("@@"))
        {
            let line = line.trim_end_matches(['\r', '\n']);
            if let Some(path) = line.strip_prefix("--- ") {
                if path != "/dev/null" {
                    old = decode_path(path, "a/");
                }
            } else if let Some(path) = line.strip_prefix("+++ ")
                && path != "/dev/null"
            {
                new = decode_path(path, "b/");
            } else if let Some(path) = line
                .strip_prefix("rename from ")
                .or_else(|| line.strip_prefix("copy from "))
            {
                old = decode_path(path, "");
            } else if let Some(path) = line
                .strip_prefix("rename to ")
                .or_else(|| line.strip_prefix("copy to "))
            {
                new = decode_path(path, "");
            }
        }
        if glob.is_some_and(|glob| !glob.is_match(&old) && !glob.is_match(&new)) {
            continue;
        }
        if glob.is_none()
            && let Some(lock) = [&new, &old].into_iter().find(|path| is_lockfile(path))
        {
            if notes.len() < limit {
                let (mut added, mut removed) = (0, 0);
                let mut hunk = false;
                for line in section {
                    hunk |= line.starts_with("@@");
                    added += usize::from(hunk && line.starts_with('+'));
                    removed += usize::from(hunk && line.starts_with('-'));
                }
                let lock = clip(lock, 512);
                let display = lock.replace(['\r', '\n'], "\\n");
                let _ = writeln!(
                    notes,
                    "[omitted lockfile {display} (+{added}/-{removed}); pass path_glob={lock:?} to view]"
                );
            } else {
                oversized = true;
            }
            continue;
        }
        if oversized {
            // Keep scanning for lockfile notes after the output budget is used.
            continue;
        }
        for line in section {
            if patches.len() + line.len() > limit {
                oversized = true;
                break;
            }
            patches.push_str(line);
        }
    }
    if notes.is_empty() && patches.is_empty() && !oversized {
        return clip("[no matching changes]", limit).to_owned();
    }
    let marker = "\n[diff truncated]\n";
    let mut result = notes;
    result.push_str(&patches);
    if oversized || result.len() > limit {
        let available = limit.saturating_sub(marker.len());
        result.truncate(result.floor_char_boundary(available.min(result.len())));
        result.push_str(clip(marker, limit - result.len()));
    }
    result
}

fn is_lockfile(path: &str) -> bool {
    matches!(
        path.rsplit('/').next().unwrap_or_default(),
        "Cargo.lock"
            | "package-lock.json"
            | "npm-shrinkwrap.json"
            | "pnpm-lock.yaml"
            | "yarn.lock"
            | "bun.lock"
            | "bun.lockb"
            | "Gemfile.lock"
            | "composer.lock"
            | "poetry.lock"
            | "uv.lock"
            | "Pipfile.lock"
            | "go.sum"
            | "flake.lock"
            | "mix.lock"
            | "pubspec.lock"
            | "Package.resolved"
    )
}

fn header_paths(header: &str) -> Option<(String, String)> {
    let paths = header.strip_prefix("diff --git ")?;
    if paths.starts_with('"') {
        let end = quoted_end(paths)?;
        return Some((
            decode_path(&paths[..end], "a/"),
            decode_path(paths[end..].trim_start(), "b/"),
        ));
    }
    let mut candidates = paths
        .match_indices(" b/")
        .chain(paths.match_indices(" \"b/"));
    let fallback = candidates.clone().next()?;
    let (index, _) = candidates
        .find(|(index, _)| {
            decode_path(&paths[..*index], "a/") == decode_path(&paths[*index + 1..], "b/")
        })
        .unwrap_or(fallback);
    Some((
        decode_path(&paths[..index], "a/"),
        decode_path(&paths[index + 1..], "b/"),
    ))
}

fn quoted_end(value: &str) -> Option<usize> {
    let mut escaped = false;
    for (index, byte) in value.bytes().enumerate().skip(1) {
        if !escaped && byte == b'"' {
            return Some(index + 1);
        }
        escaped = !escaped && byte == b'\\';
    }
    None
}

fn decode_path(value: &str, prefix: &str) -> String {
    let Some(quoted) = value
        .strip_prefix('"')
        .and_then(|text| text.strip_suffix('"'))
    else {
        let path = value.split('\t').next().unwrap_or(value);
        return path.strip_prefix(prefix).unwrap_or(path).to_owned();
    };
    let mut bytes = quoted.bytes().peekable();
    let mut path = Vec::new();
    while let Some(byte) = bytes.next() {
        if byte != b'\\' {
            path.push(byte);
            continue;
        }
        match bytes.next() {
            Some(first @ b'0'..=b'3') => {
                let mut code = first - b'0';
                for _ in 0..2 {
                    if matches!(bytes.peek(), Some(b'0'..=b'7')) {
                        code = code * 8 + (bytes.next().unwrap() - b'0');
                    }
                }
                path.push(code);
            }
            Some(b't') => path.push(b'\t'),
            Some(b'n') => path.push(b'\n'),
            Some(b'r') => path.push(b'\r'),
            Some(other) => path.push(other),
            None => path.push(b'\\'),
        }
    }
    let path = String::from_utf8_lossy(&path);
    path.strip_prefix(prefix).unwrap_or(&path).to_owned()
}

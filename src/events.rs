use std::{
    collections::{BTreeMap, HashMap, HashSet},
    time::{Duration, UNIX_EPOCH},
};

use anyhow::{Context, Result};
use feno_plugin_sdk::events::{
    CursorCodec, EventDescriptor, EventOccurrence, EventsPollPage, McpEventDeliveryMode,
    Sep3415Error, Sep3415EventSource, now_ms,
};
use reqwest::{
    Method, StatusCode, Url,
    header::{
        ETAG, HeaderMap, HeaderValue, IF_MODIFIED_SINCE, IF_NONE_MATCH, LAST_MODIFIED, LINK,
        RETRY_AFTER,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::sync::Mutex;

use crate::{
    api::{GitHub, JSON, Repo, array, clip, json_response, string},
    tools::bounded,
};

const FEEDS: [(&str, &str, &[&str]); 5] = [
    ("issue.labeled", "An issue receives a label.", &["label"]),
    ("issue.assigned", "An issue is assigned.", &["assignee"]),
    (
        "pull_request.updated",
        "A PR opens, changes head, or becomes ready.",
        &["base_branch", "ignore_drafts"],
    ),
    (
        "pull_request.review_submitted",
        "A PR review is submitted.",
        &["author", "state"],
    ),
    (
        "workflow_run.completed",
        "An Actions workflow run attempt completes.",
        &["workflow", "branch", "head_sha", "conclusion"],
    ),
];
const REPLAY_WINDOW_MS: u64 = 24 * 60 * 60 * 1000;
const MAX_SEEN: usize = 200;
const CACHE_BYTES: usize = 32 * 1024 * 1024;

type EventResult<T> = Result<T, Sep3415Error>;

#[derive(Clone, Copy, PartialEq)]
enum Feed {
    Labeled,
    Assigned,
    Pulls,
    Reviews,
    Workflow,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Filters {
    repo: String,
    label: Option<String>,
    assignee: Option<String>,
    base_branch: Option<String>,
    ignore_drafts: Option<bool>,
    author: Option<String>,
    state: Option<String>,
    workflow: Option<String>,
    branch: Option<String>,
    head_sha: Option<String>,
    conclusion: Option<String>,
}

impl Filters {
    fn parse(args: &Value, fields: &[&str]) -> EventResult<Self> {
        let fail = || Sep3415Error::invalid_params("invalid GitHub event filters");
        let object = args.as_object().ok_or_else(fail)?;
        for (key, value) in object {
            if key != "repo" && !fields.contains(&key.as_str()) {
                return Err(fail());
            }
            if key == "ignore_drafts" {
                if !value.is_boolean() {
                    return Err(fail());
                }
            } else if !value.as_str().is_some_and(|value| {
                !value.chars().any(char::is_control) && bounded(value, 256, key, false).is_ok()
            }) {
                return Err(fail());
            }
        }
        let mut filters: Self = serde_json::from_value(args.clone()).map_err(|_| fail())?;
        Repo::parse(&filters.repo).map_err(|_| fail())?;
        filters.repo.make_ascii_lowercase();
        for value in [
            &mut filters.label,
            &mut filters.assignee,
            &mut filters.author,
            &mut filters.state,
            &mut filters.head_sha,
            &mut filters.conclusion,
        ]
        .into_iter()
        .flatten()
        {
            value.make_ascii_lowercase();
        }
        Ok(filters)
    }
}

pub(crate) struct PollState {
    codec: CursorCodec,
    cache: Mutex<Cache>,
}

impl PollState {
    pub(crate) fn new(key: &[u8]) -> Result<Self> {
        Ok(Self {
            codec: CursorCodec::new(key)?,
            cache: Mutex::default(),
        })
    }
}

#[derive(Default)]
struct Cache {
    pages: HashMap<Url, CachedPage>,
    blocked_until_ms: u64,
}

struct CachedPage {
    etag: Option<HeaderValue>,
    modified: Option<HeaderValue>,
    entries: Vec<Value>,
    has_next: bool,
    poll_ms: u64,
    checked_ms: u64,
    refresh_ms: Option<u64>,
    bytes: usize,
}

struct Batch {
    entries: Vec<Value>,
    has_next: bool,
    poll_ms: u64,
}

enum Fetch {
    Batch(Batch),
    Wait(u64),
}

#[derive(Default, Serialize, Deserialize)]
struct Watermark {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    seen: Vec<(u64, u64, u32)>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pulls: BTreeMap<u64, (String, bool)>,
    #[serde(default)]
    last_poll_ms: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pending_bootstrap: bool,
}

#[feno_plugin_sdk::async_trait]
impl Sep3415EventSource for GitHub {
    fn descriptors(&self) -> Vec<EventDescriptor> {
        FEEDS.iter().map(|(name, description, fields)| {
            let mut properties = json!({"repo": {"type": "string"}});
            for field in *fields {
                properties[*field] = json!({"type": if *field == "ignore_drafts" { "boolean" } else { "string" }});
            }
            EventDescriptor {
                name: (*name).into(),
                description: (*description).into(),
                input_schema: json!({
                    "type": "object", "properties": properties,
                    "required": ["repo"], "additionalProperties": false
                }),
                delivery: vec![McpEventDeliveryMode::Poll, McpEventDeliveryMode::Push],
            }
        }).collect()
    }

    async fn poll_events(
        &self,
        event_name: &str,
        arguments: &Value,
        cursor: Option<&str>,
        max_age_ms: Option<u64>,
        limit: usize,
    ) -> EventResult<EventsPollPage> {
        let Some(index) = FEEDS.iter().position(|(name, _, _)| *name == event_name) else {
            return Err(Sep3415Error::invalid_params("unknown GitHub event"));
        };
        let feed = [
            Feed::Labeled,
            Feed::Assigned,
            Feed::Pulls,
            Feed::Reviews,
            Feed::Workflow,
        ][index];
        let filters = Filters::parse(arguments, FEEDS[index].2)?;
        let scope =
            serde_json::to_vec(&(event_name, &filters)).context("unable to encode event scope")?;
        let codec = self.events.codec.scoped(scope);
        let now = now_ms();
        let (mut floor, mut watermark) = if let Some(cursor) = cursor {
            let decoded = codec.decode(cursor)?;
            let watermark =
                serde_json::from_str(&decoded.last_id).map_err(|_| Sep3415Error::InvalidCursor)?;
            (decoded.ts_ms, watermark)
        } else {
            (now, Watermark::default())
        };
        let bootstrap = cursor.is_none() || watermark.pending_bootstrap;
        let repo = Repo::parse(&filters.repo)?;
        let batch = match self.fetch_feed(feed, &repo, &filters).await? {
            Fetch::Wait(wait) => {
                let cursor = if let Some(cursor) = cursor {
                    cursor.to_owned()
                } else {
                    watermark.pending_bootstrap = true;
                    codec.encode(
                        floor,
                        &serde_json::to_string(&watermark)
                            .context("unable to encode pending bootstrap")?,
                    )?
                };
                return Ok(EventsPollPage {
                    cursor: Some(cursor),
                    next_poll_ms: Some(wait),
                    ..Default::default()
                });
            }
            Fetch::Batch(batch) => batch,
        };
        if bootstrap {
            // GitHub often rounds timestamps to whole seconds. Keep that
            // second eligible and record already-visible entries below.
            floor = now / 1_000 * 1_000;
            watermark.pending_bootstrap = false;
        }
        let request = PollRequest {
            feed,
            filters: &filters,
            name: event_name,
            codec: &codec,
            floor,
            now,
            bootstrap,
            max_age_ms,
            limit: limit.clamp(1, 100),
        };
        if feed == Feed::Pulls {
            poll_pulls(request, watermark, batch)
        } else {
            poll_log(request, watermark, batch)
        }
    }
}

struct PollRequest<'a> {
    feed: Feed,
    filters: &'a Filters,
    name: &'a str,
    codec: &'a CursorCodec,
    floor: u64,
    now: u64,
    bootstrap: bool,
    max_age_ms: Option<u64>,
    limit: usize,
}

impl PollRequest<'_> {
    fn cursor(&self, floor: u64, watermark: &Watermark) -> EventResult<String> {
        let last_id =
            serde_json::to_string(watermark).context("unable to encode GitHub watermark")?;
        self.codec.encode(floor, &last_id)
    }

    fn occurrence(&self, id: &str, timestamp: &str, data: Value) -> EventOccurrence {
        EventOccurrence {
            event_id: format!("github:{}:{}:{id}", self.filters.repo, self.name),
            name: self.name.into(),
            timestamp: timestamp.into(),
            data,
            cursor: None,
        }
    }
}

impl GitHub {
    async fn fetch_feed(&self, feed: Feed, repo: &Repo<'_>, filters: &Filters) -> Result<Fetch> {
        let (path, interval) = match feed {
            Feed::Labeled | Feed::Assigned => (repo.path(&["issues", "events"]), 30_000),
            Feed::Pulls => (repo.path(&["pulls"]), 30_000),
            Feed::Reviews => (repo.path(&["events"]), 60_000),
            Feed::Workflow => (repo.path(&["actions", "runs"]), 15_000),
        };
        let mut cache = self.events.cache.lock().await;
        let mut batch = Batch {
            entries: Vec::new(),
            has_next: false,
            poll_ms: interval,
        };
        for page in 1..=if feed == Feed::Pulls { 1 } else { 3 } {
            let now = now_ms();
            if cache.blocked_until_ms > now {
                return Ok(Fetch::Wait(cache.blocked_until_ms - now));
            }
            let mut url = self.url(&path)?;
            {
                let mut query = url.query_pairs_mut();
                query.append_pair("per_page", "100");
                if page > 1 {
                    query.append_pair("page", &page.to_string());
                }
                match feed {
                    Feed::Pulls => {
                        query.extend_pairs([
                            ("state", "all"),
                            ("sort", "updated"),
                            ("direction", "desc"),
                        ]);
                        if let Some(base) = &filters.base_branch {
                            query.append_pair("base", base);
                        }
                    }
                    Feed::Workflow => {
                        query.append_pair("status", "completed");
                        if let Some(branch) = &filters.branch {
                            query.append_pair("branch", branch);
                        }
                        if let Some(sha) = &filters.head_sha {
                            query.append_pair("head_sha", sha);
                        }
                    }
                    _ => {}
                }
            }
            let mut headers = HeaderMap::new();
            if let Some(cached) = cache.pages.get(&url) {
                if let Some(refresh) = cached.refresh_ms
                    && refresh > now
                {
                    batch.poll_ms = batch.poll_ms.max(refresh - now);
                    batch.has_next = cached.has_next;
                    batch.entries.extend_from_slice(&cached.entries);
                    if batch.has_next {
                        continue;
                    }
                    break;
                }
                if let Some(etag) = &cached.etag {
                    headers.insert(IF_NONE_MATCH, etag.clone());
                }
                if let Some(modified) = &cached.modified {
                    headers.insert(IF_MODIFIED_SINCE, modified.clone());
                }
            }
            let response = self
                .send(Method::GET, url.clone(), JSON, headers, None)
                .await?;
            let status = response.status();
            let headers = response.headers();
            let backoff = retry_delay(headers, status, now);
            if let Some(delay) = backoff {
                cache.blocked_until_ms = now.saturating_add(delay);
                batch.poll_ms = batch.poll_ms.max(delay);
                if !status.is_success() && status != StatusCode::NOT_MODIFIED {
                    return Ok(Fetch::Wait(delay));
                }
            }
            let upstream_interval =
                seconds(headers, "x-poll-interval").map(|seconds| seconds.saturating_mul(1000));
            if status == StatusCode::NOT_MODIFIED {
                let cached = cache
                    .pages
                    .get_mut(&url)
                    .context("unexpected 304 from GitHub")?;
                if let Some(interval) = upstream_interval {
                    cached.poll_ms = interval;
                    cached.refresh_ms = Some(now.saturating_add(interval));
                } else {
                    cached.refresh_ms = None;
                }
                cached.checked_ms = now;
                batch.poll_ms = batch.poll_ms.max(cached.poll_ms);
                batch.has_next = cached.has_next;
                batch.entries.extend_from_slice(&cached.entries);
            } else {
                let etag = headers.get(ETAG).cloned();
                let modified = headers.get(LAST_MODIFIED).cloned();
                batch.has_next = headers.get_all(LINK).iter().any(|value| {
                    value.to_str().is_ok_and(|value| {
                        value.split(',').any(|link| link.contains("rel=\"next\""))
                    })
                });
                let body = json_response(response).await?;
                let entries = if feed == Feed::Workflow {
                    array(&body["workflow_runs"])?
                } else {
                    array(&body)?
                };
                let entries: Vec<_> = entries
                    .iter()
                    .take(100)
                    .map(|entry| compact_entry(feed, entry))
                    .collect();
                batch.entries.extend_from_slice(&entries);
                let poll_ms = upstream_interval.unwrap_or(interval);
                batch.poll_ms = batch.poll_ms.max(poll_ms);
                if etag.is_some() || modified.is_some() {
                    let bytes = serde_json::to_vec(&entries)?.len();
                    cache.pages.insert(
                        url,
                        CachedPage {
                            etag,
                            modified,
                            entries,
                            has_next: batch.has_next,
                            poll_ms,
                            checked_ms: now,
                            bytes,
                            refresh_ms: upstream_interval
                                .map(|interval| now.saturating_add(interval)),
                        },
                    );
                    while cache.pages.len() > 128
                        || cache.pages.values().map(|page| page.bytes).sum::<usize>() > CACHE_BYTES
                    {
                        let oldest = cache
                            .pages
                            .iter()
                            .min_by_key(|(_, page)| page.checked_ms)
                            .map(|(url, _)| url.clone())
                            .expect("cache is nonempty");
                        cache.pages.remove(&oldest);
                    }
                } else {
                    cache.pages.remove(&url);
                }
            }
            if !batch.has_next {
                break;
            }
        }
        Ok(Fetch::Batch(batch))
    }
}

fn compact_entry(feed: Feed, entry: &Value) -> Value {
    let text = |object: &Value, key: &str| clip(string(object, key), 1024).to_owned();
    match feed {
        Feed::Labeled | Feed::Assigned => json!({
            "id": entry["id"], "created_at": text(entry, "created_at"),
            "action": text(entry, "event"), "number": entry["issue"]["number"],
            "label": text(&entry["label"], "name"), "assignee": text(&entry["assignee"], "login"),
            "is_pr": !entry["issue"]["pull_request"].is_null(), "title": text(&entry["issue"], "title"),
            "url": text(&entry["issue"], "html_url"), "author": text(&entry["actor"], "login"),
        }),
        Feed::Reviews => {
            let payload = &entry["payload"];
            let review = &payload["review"];
            let pr = &payload["pull_request"];
            let author = review["user"]["login"]
                .as_str()
                .unwrap_or_else(|| string(&entry["actor"], "login"));
            json!({
                "id": entry["id"], "type": text(entry, "type"), "action": text(payload, "action"),
                "created_at": text(entry, "created_at"), "review_id": review["id"],
                "number": pr["number"], "author": clip(author, 256), "state": text(review, "state"),
                "commit_sha": text(review, "commit_id"), "url": text(review, "html_url"),
                "submitted_at": text(review, "submitted_at"),
            })
        }
        Feed::Pulls => json!({
            "number": entry["number"], "created_at": text(entry, "created_at"),
            "updated_at": text(entry, "updated_at"), "draft": entry["draft"],
            "head_sha": text(&entry["head"], "sha"), "head_branch": text(&entry["head"], "ref"),
            "base_branch": text(&entry["base"], "ref"), "title": text(entry, "title"),
            "author": text(&entry["user"], "login"), "url": text(entry, "html_url"),
        }),
        Feed::Workflow => json!({
            "id": entry["id"], "attempt": entry["run_attempt"], "workflow_id": entry["workflow_id"],
            "workflow": text(entry, "name"), "path": text(entry, "path"),
            "status": text(entry, "status"), "conclusion": text(entry, "conclusion"),
            "branch": text(entry, "head_branch"), "head_sha": text(entry, "head_sha"),
            "updated_at": text(entry, "updated_at"), "completed_at": text(entry, "completed_at"),
            "url": text(entry, "html_url"),
        }),
    }
}

fn poll_log(
    request: PollRequest<'_>,
    mut watermark: Watermark,
    batch: Batch,
) -> EventResult<EventsPollPage> {
    if request.bootstrap {
        watermark.last_poll_ms = request.now;
        watermark.seen = batch
            .entries
            .iter()
            .filter(|entry| matches_log(request.feed, request.filters, entry))
            .filter_map(|entry| log_record(event_timestamp(request.feed, entry), entry))
            .filter(|record| record.0 >= request.floor)
            .take(MAX_SEEN)
            .collect();
        return Ok(EventsPollPage {
            next_poll_ms: Some(batch.poll_ms),
            ..EventsPollPage::bootstrap(request.cursor(request.floor, &watermark)?)
        });
    }
    let age = request
        .max_age_ms
        .unwrap_or(REPLAY_WINDOW_MS)
        .min(REPLAY_WINDOW_MS);
    let floor = request.floor.max(request.now.saturating_sub(age));
    watermark.seen.retain(|record| record.0 >= floor);
    let mut seen: HashSet<_> = watermark
        .seen
        .iter()
        .map(|record| (record.1, record.2))
        .collect();
    let mut oldest = None;
    let mut candidates = Vec::new();
    for entry in batch.entries {
        let timestamp = event_timestamp(request.feed, &entry);
        let Some(time) = date_ms(timestamp) else {
            continue;
        };
        oldest = Some(oldest.map_or(time, |previous: u64| previous.min(time)));
        if time >= floor
            && matches_log(request.feed, request.filters, &entry)
            && let Some((_, id, attempt)) = log_record(timestamp, &entry)
            && seen.insert((id, attempt))
        {
            let key = if request.feed == Feed::Workflow {
                format!("{id}:{attempt}")
            } else {
                id.to_string()
            };
            let timestamp = timestamp.to_owned();
            let mut data = entry;
            data["repo"] = request.filters.repo.clone().into();
            match request.feed {
                Feed::Workflow => {
                    data["run_id"] = id.into();
                    data["run_attempt"] = attempt.into();
                    data["head_branch"] = data["branch"].clone();
                }
                Feed::Reviews => data["pr_number"] = data["number"].clone(),
                _ => data["issue_number"] = data["number"].clone(),
            }
            candidates.push((
                (time, id, attempt),
                request.occurrence(&key, &timestamp, data),
            ));
        }
    }
    candidates.sort_by_key(|candidate| candidate.0);
    let has_more = candidates.len() > request.limit;
    let mut truncated = (batch.has_next && oldest.is_none_or(|time| time > floor))
        || (floor > request.floor && watermark.last_poll_ms != 0 && watermark.last_poll_ms < floor);
    let mut floor = floor;
    let mut events = Vec::new();
    for (record, mut event) in candidates.into_iter().take(request.limit) {
        watermark.seen.push(record);
        if watermark.seen.len() > MAX_SEEN {
            watermark.seen.sort_unstable();
            let oldest_time = watermark.seen[0].0;
            // A full cursor can age out a second containing unseen IDs.
            // Report that possible gap rather than replaying evicted IDs.
            let next_time = watermark.seen[1].0;
            truncated |= oldest_time == next_time;
            floor = floor.max(if oldest_time == next_time {
                oldest_time.saturating_add(1)
            } else {
                next_time
            });
            watermark.seen.retain(|record| record.0 >= floor);
        }
        event.cursor = Some(request.cursor(floor, &watermark)?);
        events.push(event);
    }
    if !has_more {
        watermark.last_poll_ms = request.now;
    }
    Ok(EventsPollPage {
        cursor: Some(request.cursor(floor, &watermark)?),
        events,
        has_more,
        truncated,
        next_poll_ms: (!has_more).then_some(batch.poll_ms),
    })
}

fn poll_pulls(
    request: PollRequest<'_>,
    mut watermark: Watermark,
    mut batch: Batch,
) -> EventResult<EventsPollPage> {
    let floor = request.floor;
    let allowed_age = request
        .now
        .saturating_sub(request.max_age_ms.unwrap_or(REPLAY_WINDOW_MS));
    let previous_poll = watermark.last_poll_ms;
    let mut visible = HashSet::new();
    batch.entries.retain(|entry| {
        entry["number"]
            .as_u64()
            .is_some_and(|number| visible.insert(number))
    });
    watermark.pulls.retain(|number, _| visible.contains(number));
    batch.entries.reverse();
    let mut events = Vec::new();
    let mut has_more = false;
    let mut oldest = None;
    for entry in batch.entries {
        let number = entry["number"].as_u64().expect("validated PR number");
        let sha = string(&entry, "head_sha");
        if sha.len() != 40 || !sha.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            continue;
        }
        let upstream_updated = string(&entry, "updated_at");
        let created = string(&entry, "created_at");
        let stamp = date_ms(upstream_updated).unwrap_or_default();
        oldest = Some(oldest.map_or(stamp, |previous: u64| previous.min(stamp)));
        let draft = entry["draft"].as_bool().unwrap_or_default();
        let tracked = watermark.pulls.get(&number).cloned();
        let mut actions = Vec::new();
        if !request.bootstrap
            && !(draft && request.filters.ignore_drafts.unwrap_or(false))
            && matches_exact(&request.filters.base_branch, string(&entry, "base_branch"))
        {
            if let Some((previous_sha, previous_draft)) = &tracked {
                if stamp >= allowed_age || previous_poll >= allowed_age {
                    // Some GHES versions leave updated_at unchanged on a head
                    // change. The observed transition is still newer than our snapshot.
                    let observed;
                    let updated = if stamp > previous_poll {
                        upstream_updated
                    } else {
                        observed = OffsetDateTime::from_unix_timestamp_nanos(
                            i128::from(request.now) * 1_000_000,
                        )
                        .expect("current timestamp is representable")
                        .format(&Rfc3339)
                        .expect("current timestamp can be formatted as RFC 3339");
                        &observed
                    };
                    if *previous_draft && !draft {
                        actions.push((
                            "ready_for_review",
                            updated.to_owned(),
                            (previous_sha.clone(), false),
                        ));
                    }
                    if previous_sha != sha {
                        actions.push(("synchronize", updated.to_owned(), (sha.to_owned(), draft)));
                    }
                }
            } else if date_ms(created).is_some_and(|time| {
                time >= floor.max(allowed_age).max(previous_poll / 1_000 * 1_000)
            }) {
                actions.push(("opened", created.to_owned(), (sha.to_owned(), draft)));
            }
        }
        for (action, timestamp, current) in actions {
            if events.len() >= request.limit {
                has_more = true;
                break;
            }
            watermark.pulls.insert(number, current);
            let mut data = entry.clone();
            data["repo"] = request.filters.repo.clone().into();
            data["pr_number"] = number.into();
            data["action"] = action.into();
            let old = tracked.as_ref().map_or("", |(old, _)| old);
            let revision = if stamp > previous_poll {
                stamp
            } else {
                previous_poll
            };
            let key = format!("{number}:{action}:{revision}:{old}:{sha}");
            let mut event = request.occurrence(&key, &timestamp, data);
            event.cursor = Some(request.cursor(floor, &watermark)?);
            events.push(event);
        }
        if has_more {
            break;
        }
        watermark.pulls.insert(number, (sha.to_owned(), draft));
    }
    let truncated = !request.bootstrap
        && ((batch.has_next && oldest.is_none_or(|time| time > previous_poll))
            || previous_poll < allowed_age);
    if !has_more {
        watermark.last_poll_ms = request.now;
    }
    Ok(EventsPollPage {
        cursor: Some(request.cursor(floor, &watermark)?),
        events,
        has_more,
        truncated,
        next_poll_ms: (!has_more).then_some(batch.poll_ms),
    })
}

fn numeric_id(value: &Value) -> Option<u64> {
    value.as_u64().or_else(|| value.as_str()?.parse().ok())
}

fn log_record(timestamp: &str, entry: &Value) -> Option<(u64, u64, u32)> {
    let attempt = entry["attempt"]
        .as_u64()
        .and_then(|n| u32::try_from(n).ok())
        .unwrap_or(1);
    Some((date_ms(timestamp)?, numeric_id(&entry["id"])?, attempt))
}

fn date_ms(value: &str) -> Option<u64> {
    OffsetDateTime::parse(value, &Rfc3339)
        .ok()?
        .unix_timestamp_nanos()
        .div_euclid(1_000_000)
        .try_into()
        .ok()
}

fn event_timestamp(feed: Feed, entry: &Value) -> &str {
    let (preferred, fallback) = match feed {
        Feed::Workflow => ("completed_at", "updated_at"),
        Feed::Reviews => ("submitted_at", "created_at"),
        _ => ("created_at", "created_at"),
    };
    let timestamp = string(entry, preferred);
    if timestamp.is_empty() {
        string(entry, fallback)
    } else {
        timestamp
    }
}

fn matches_exact(filter: &Option<String>, value: &str) -> bool {
    filter.as_deref().is_none_or(|expected| expected == value)
}

fn matches_folded(filter: &Option<String>, value: &str) -> bool {
    filter
        .as_deref()
        .is_none_or(|expected| expected.eq_ignore_ascii_case(value))
}

fn matches_log(feed: Feed, filters: &Filters, entry: &Value) -> bool {
    match feed {
        Feed::Labeled => {
            string(entry, "action") == "labeled"
                && entry["is_pr"] == false
                && entry["number"].is_number()
                && matches_folded(&filters.label, string(entry, "label"))
        }
        Feed::Assigned => {
            string(entry, "action") == "assigned"
                && entry["is_pr"] == false
                && entry["number"].is_number()
                && matches_folded(&filters.assignee, string(entry, "assignee"))
        }
        Feed::Reviews => {
            string(entry, "type") == "PullRequestReviewEvent"
                && matches!(string(entry, "action"), "created" | "submitted")
                && entry["number"].is_number()
                && matches_folded(&filters.author, string(entry, "author"))
                && matches_folded(&filters.state, string(entry, "state"))
        }
        Feed::Workflow => {
            string(entry, "status") == "completed"
                && matches_exact(&filters.branch, string(entry, "branch"))
                && matches_folded(&filters.head_sha, string(entry, "head_sha"))
                && matches_folded(&filters.conclusion, string(entry, "conclusion"))
                && filters.workflow.as_deref().is_none_or(|wanted| {
                    let path = string(entry, "path");
                    wanted.eq_ignore_ascii_case(string(entry, "workflow"))
                        || wanted.eq_ignore_ascii_case(path)
                        || path
                            .rsplit('/')
                            .next()
                            .is_some_and(|file| wanted.eq_ignore_ascii_case(file))
                        || wanted
                            .parse::<u64>()
                            .ok()
                            .is_some_and(|id| entry["workflow_id"].as_u64() == Some(id))
                })
        }
        Feed::Pulls => unreachable!(),
    }
}

fn seconds(headers: &HeaderMap, name: &str) -> Option<u64> {
    headers.get(name)?.to_str().ok()?.parse().ok()
}

fn retry_delay(headers: &HeaderMap, status: StatusCode, now: u64) -> Option<u64> {
    let primary_limit = seconds(headers, "x-ratelimit-remaining") == Some(0);
    let reset = (primary_limit || status == StatusCode::TOO_MANY_REQUESTS)
        .then(|| seconds(headers, "x-ratelimit-reset"))
        .flatten()
        .map(|time| time.saturating_mul(1000).saturating_sub(now));
    let retry = headers
        .get(RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| {
            value
                .parse::<u64>()
                .ok()
                .map(Duration::from_secs)
                .or_else(|| {
                    Some(
                        httpdate::parse_http_date(value)
                            .ok()?
                            .duration_since(UNIX_EPOCH + Duration::from_millis(now))
                            .unwrap_or_default(),
                    )
                })
        })
        .map(|duration| duration.as_millis().min(u64::MAX as u128) as u64);
    let rate_limited = primary_limit
        || status == StatusCode::TOO_MANY_REQUESTS
        || (matches!(
            status,
            StatusCode::FORBIDDEN | StatusCode::SERVICE_UNAVAILABLE
        ) && retry.is_some());
    rate_limited.then(|| {
        retry
            .into_iter()
            .chain(reset)
            .max()
            .unwrap_or(60_000)
            .max(1_000)
    })
}

#[cfg(test)]
mod tests {
    use super::date_ms;

    #[test]
    fn event_watermarks_use_utc_epoch_milliseconds() {
        assert_eq!(date_ms("1970-01-01T01:00:00.123456+01:00"), Some(123));
        assert_eq!(date_ms("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(date_ms("1969-12-31T23:59:59.999999Z"), None);
        assert_eq!(date_ms("1970-01-01T00:00:00"), None);
    }
}

use std::{
    io::{Cursor, Write},
    process::Command,
    sync::atomic::{AtomicUsize, Ordering},
};

use feno_mcp_github::GitHub;
use feno_plugin_sdk::{
    events::Sep3415EventSource,
    testing::{assert_token_budget, spawn_tools_events},
};
use serde_json::{Value, json};
use time::{Duration, OffsetDateTime, format_description::well_known::Rfc3339};
use wiremock::{
    Mock, MockServer, Request, Respond, ResponseTemplate,
    matchers::{body_json, header, method, path, query_param},
};
use zip::{ZipWriter, write::SimpleFileOptions};

const TOKEN: &str = "synthetic-github-test-credential";
const SHA: &str = "1111111111111111111111111111111111111111";
const NEW_SHA: &str = "2222222222222222222222222222222222222222";

fn plugin(server: &MockServer) -> GitHub {
    GitHub::new(&server.uri(), TOKEN).unwrap()
}

fn future_timestamp() -> String {
    (OffsetDateTime::now_utc() + Duration::seconds(2))
        .format(&Rfc3339)
        .unwrap()
}

async fn get(server: &MockServer, endpoint: &str, body: Value) {
    Mock::given(method("GET"))
        .and(path(endpoint))
        .and(header("authorization", format!("Bearer {TOKEN}").as_str()))
        .respond_with(ResponseTemplate::new(200).set_body_json(body))
        .mount(server)
        .await;
}

#[test]
fn tools_use_the_portable_contract_and_fit_the_budget() {
    let plugin = GitHub::new("https://api.github.com", TOKEN).unwrap();
    assert_token_budget(&plugin, 1100);
    let dump = Command::new(env!("CARGO_BIN_EXE_feno-mcp-github"))
        .arg("--tools-json")
        .env_clear()
        .output()
        .unwrap();
    assert!(dump.status.success());
    assert_eq!(
        serde_json::from_slice::<Vec<Value>>(&dump.stdout).unwrap(),
        feno_mcp_github::tools()
    );
    let names: Vec<_> = feno_mcp_github::tools()
        .into_iter()
        .map(|tool| {
            (
                tool["name"].as_str().unwrap().to_owned(),
                tool["annotations"]["readOnlyHint"].as_bool().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        names,
        [
            ("get_issue", true),
            ("search_issues", true),
            ("get_pr", true),
            ("get_pr_diff", true),
            ("get_ci_logs", true),
            ("post_comment", false),
            ("create_or_update_pr", false),
            ("submit_pr_review", false),
        ]
        .map(|(name, readonly)| (name.to_owned(), readonly))
    );
}

#[tokio::test]
async fn serves_mcp_tools_and_event_stream_over_stdio() {
    let server = MockServer::start().await;
    get(
        &server,
        "/repos/octo/project/issues/7",
        json!({"title":"Synthetic issue","body":"Rendered text"}),
    )
    .await;
    get(&server, "/repos/octo/project/issues/events", json!([])).await;
    let mut session = spawn_tools_events(plugin(&server));
    let info = session.initialize().await.unwrap();
    assert!(info["capabilities"]["extensions"]["io.modelcontextprotocol/events"].is_object());

    session
        .send(
            &json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{
                "name":"get_issue","arguments":{"repo":"octo/project","number":7}
            }}),
        )
        .await
        .unwrap();
    let response = session.recv().await.unwrap().unwrap();
    assert!(
        response["result"]["structuredContent"]["markdown"]
            .as_str()
            .unwrap()
            .contains("Rendered text")
    );

    session
        .send(&json!({"jsonrpc":"2.0","id":2,"method":"events/list"}))
        .await
        .unwrap();
    let listed = session.recv().await.unwrap().unwrap();
    assert_eq!(listed["result"]["events"].as_array().unwrap().len(), 5);

    session
        .send(
            &json!({"jsonrpc":"2.0","id":3,"method":"events/poll","params":{
                "name":"issue.assigned","arguments":{"repo":"octo/project"}
            }}),
        )
        .await
        .unwrap();
    let page = session.recv().await.unwrap().unwrap();
    assert_eq!(page["result"]["events"], json!([]));
    let cursor = page["result"]["cursor"].as_str().unwrap();

    session
        .send(
            &json!({"jsonrpc":"2.0","id":4,"method":"events/stream","params":{
                "name":"issue.assigned","arguments":{"repo":"octo/project"},"cursor":cursor
            }}),
        )
        .await
        .unwrap();
    let subscription = session.recv().await.unwrap().unwrap();
    assert_eq!(subscription["id"], 4);
    let heartbeat = tokio::time::timeout(std::time::Duration::from_secs(2), session.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(heartbeat["method"], "notifications/events/active");
    assert_eq!(heartbeat["params"]["cursor"], cursor);
    assert_eq!(
        heartbeat["params"]["subscriptionId"],
        subscription["result"]["subscriptionId"]
    );
    session.shutdown().await.unwrap();
}

#[tokio::test]
async fn polls_conditionally_deduplicates_and_honors_rate_limit_backoff() {
    struct Feed {
        calls: AtomicUsize,
        timestamp: String,
    }
    impl Respond for Feed {
        fn respond(&self, request: &Request) -> ResponseTemplate {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            let etag = request
                .headers
                .get("if-none-match")
                .map(|value| value.to_str().unwrap());
            match call {
                0 => {
                    assert!(etag.is_none());
                    ResponseTemplate::new(200)
                        .insert_header("etag", "\"first\"")
                        .set_body_json(json!([]))
                }
                1 => {
                    assert_eq!(etag, Some("\"first\""));
                    ResponseTemplate::new(304)
                }
                2 => {
                    assert_eq!(etag, Some("\"first\""));
                    ResponseTemplate::new(200)
                        .insert_header("etag", "\"second\"")
                        .set_body_json(json!([
                            {"id": 42, "event": "labeled", "created_at": self.timestamp,
                             "label":{"name":"bug"}, "issue":{"number":4}},
                            {"id": 43, "event": "labeled", "created_at": self.timestamp,
                             "label":{"name":"bug"}, "issue":{"number":5}},
                            {"id": 44, "event": "labeled", "created_at": self.timestamp,
                             "label":{"name":"feature"}, "issue":{"number":4}}
                        ]))
                }
                3 | 4 => {
                    assert_eq!(etag, Some("\"second\""));
                    ResponseTemplate::new(304)
                }
                5 => {
                    assert_eq!(etag, Some("\"second\""));
                    ResponseTemplate::new(429)
                        .insert_header("retry-after", "60")
                        .insert_header("x-ratelimit-remaining", "0")
                        .insert_header(
                            "x-ratelimit-reset",
                            (OffsetDateTime::now_utc().unix_timestamp() + 120)
                                .to_string()
                                .as_str(),
                        )
                }
                _ => panic!("poll did not preserve GitHub backoff"),
            }
        }
    }

    let server = MockServer::start().await;
    Mock::given(path("/repos/octo/project/issues/events"))
        .respond_with(Feed {
            calls: AtomicUsize::new(0),
            timestamp: future_timestamp(),
        })
        .expect(6)
        .mount(&server)
        .await;
    let plugin = plugin(&server);
    let filters = json!({"repo":"octo/project","label":"bug"});
    let bootstrap = plugin
        .poll_events("issue.labeled", &filters, None, None, 1)
        .await
        .unwrap();
    assert!(bootstrap.events.is_empty());
    let idle = plugin
        .poll_events(
            "issue.labeled",
            &filters,
            bootstrap.cursor.as_deref(),
            None,
            1,
        )
        .await
        .unwrap();
    assert!(idle.events.is_empty());
    assert!(idle.cursor.is_some());
    let first = plugin
        .poll_events("issue.labeled", &filters, idle.cursor.as_deref(), None, 1)
        .await
        .unwrap();
    assert!(first.has_more);
    assert_eq!(first.events[0].data["issue_number"], 4);
    let second = plugin
        .poll_events("issue.labeled", &filters, first.cursor.as_deref(), None, 1)
        .await
        .unwrap();
    assert!(!second.has_more);
    assert_eq!(second.events[0].data["issue_number"], 5);
    let idle = plugin
        .poll_events("issue.labeled", &filters, second.cursor.as_deref(), None, 1)
        .await
        .unwrap();
    assert!(idle.events.is_empty());
    assert!(
        plugin
            .poll_events(
                "issue.labeled",
                &json!({"repo":"octo/project","label":"other"}),
                idle.cursor.as_deref(),
                None,
                1
            )
            .await
            .is_err()
    );
    let limited = plugin
        .poll_events("issue.labeled", &filters, idle.cursor.as_deref(), None, 1)
        .await
        .unwrap();
    assert!(limited.events.is_empty());
    assert_eq!(limited.cursor, idle.cursor);
    assert!(limited.next_poll_ms.unwrap() >= 119_000);
    let held = plugin
        .poll_events(
            "issue.labeled",
            &filters,
            limited.cursor.as_deref(),
            None,
            1,
        )
        .await
        .unwrap();
    assert!(held.events.is_empty());
    assert_eq!(held.cursor, idle.cursor);
    assert!(held.next_poll_ms.unwrap() >= 118_000);
    server.verify().await;
}

#[tokio::test]
async fn detects_pr_synchronization_and_ready_for_review_from_snapshots() {
    let server = MockServer::start().await;
    let plugin = plugin(&server);
    let time = future_timestamp();
    let pull = |sha, draft| {
        json!({
            "number": 8, "created_at": "2025-01-01T00:00:00Z", "updated_at": time,
            "head": {"ref":"fix", "sha":sha}, "base":{"ref":"main"}, "draft":draft
        })
    };
    get(
        &server,
        "/repos/octo/project/pulls",
        json!([pull(SHA, true)]),
    )
    .await;
    let args = json!({"repo":"octo/project","base_branch":"main","ignore_drafts":true});
    let baseline = plugin
        .poll_events("pull_request.updated", &args, None, None, 1)
        .await
        .unwrap();
    assert!(baseline.events.is_empty());
    server.reset().await;
    get(
        &server,
        "/repos/octo/project/pulls",
        json!([pull(NEW_SHA, false)]),
    )
    .await;
    let ready = plugin
        .poll_events(
            "pull_request.updated",
            &args,
            baseline.cursor.as_deref(),
            None,
            1,
        )
        .await
        .unwrap();
    assert_eq!(ready.events[0].data["action"], "ready_for_review");
    assert_eq!(ready.events[0].data["pr_number"], 8);
    assert!(ready.has_more);
    let sync = plugin
        .poll_events(
            "pull_request.updated",
            &args,
            ready.events[0].cursor.as_deref(),
            None,
            1,
        )
        .await
        .unwrap();
    assert_eq!(sync.events[0].data["action"], "synchronize");
    assert_eq!(sync.events[0].data["head_sha"], NEW_SHA);
    assert!(!sync.has_more);
    let idle = plugin
        .poll_events(
            "pull_request.updated",
            &args,
            sync.cursor.as_deref(),
            None,
            1,
        )
        .await
        .unwrap();
    assert!(idle.events.is_empty());
}

#[tokio::test]
async fn emits_assignment_reviews_and_workflow_attempts_with_filters() {
    let server = MockServer::start().await;
    let plugin = plugin(&server);
    let time = future_timestamp();
    let tests = [
        (
            "/repos/octo/project/issues/events",
            "issue.assigned",
            json!({"repo":"octo/project","assignee":"alex"}),
            json!([]),
            json!([
                {"id":2,"event":"assigned","assignee":{"login":"alex"},"created_at":time,"issue":{"number":5}},
                {"id":3,"event":"assigned","assignee":{"login":"sam"},"created_at":time,"issue":{"number":5}},
                {"id":4,"event":"assigned","assignee":{"login":"alex"},"created_at":time,"issue":{"number":4,"pull_request":{}}}
            ]),
            "issue_number",
            json!(5),
        ),
        (
            "/repos/octo/project/events",
            "pull_request.review_submitted",
            json!({"repo":"octo/project","author":"alex","state":"APPROVED"}),
            json!([]),
            json!([
                {"id":"3","type":"PullRequestReviewEvent","created_at":time,"payload":{
                    "action":"created","pull_request":{"number":6},"review":{"user":{"login":"alex"},"state":"approved"}
                }},
                {"id":"4","type":"PullRequestReviewEvent","created_at":time,"payload":{
                    "action":"updated","pull_request":{"number":6},"review":{"user":{"login":"alex"},"state":"approved"}
                }}
            ]),
            "pr_number",
            json!(6),
        ),
        (
            "/repos/octo/project/actions/runs",
            "workflow_run.completed",
            json!({"repo":"octo/project","workflow":"ci.yml","branch":"fix","head_sha":SHA,"conclusion":"success"}),
            json!({"workflow_runs":[]}),
            json!({"workflow_runs":[
                {"id":3,"run_attempt":2,"name":"Checks","path":".github/workflows/ci.yml","status":"completed","conclusion":"success","head_branch":"fix","head_sha":SHA,"updated_at":time},
                {"id":4,"run_attempt":1,"name":"Checks","path":".github/workflows/ci.yml","status":"completed","conclusion":"failure","head_branch":"fix","head_sha":SHA,"updated_at":time}
            ]}),
            "run_attempt",
            json!(2),
        ),
    ];
    for (endpoint, name, filters, empty, populated, field, result) in tests {
        server.reset().await;
        get(&server, endpoint, empty).await;
        let baseline = plugin
            .poll_events(name, &filters, None, None, 10)
            .await
            .unwrap();
        assert!(baseline.events.is_empty());
        server.reset().await;
        get(&server, endpoint, populated).await;
        let page = plugin
            .poll_events(name, &filters, baseline.cursor.as_deref(), None, 10)
            .await
            .unwrap();
        assert_eq!(page.events.len(), 1, "{name}");
        assert_eq!(page.events[0].data[field], result);
    }
}

#[tokio::test]
async fn omits_lockfiles_and_filters_unified_diffs() {
    let server = MockServer::start().await;
    let lock_patch = format!(
        "diff --git a/Cargo.lock b/Cargo.lock\n--- a/Cargo.lock\n+++ b/Cargo.lock\n@@ -1,1900 +1,2100 @@\n{}{}",
        "-old lock entry\n".repeat(1900),
        "+new lock entry\n".repeat(2100)
    );
    let code_patch = format!(
        "diff --git a/src/lib.rs b/src/lib.rs\n--- a/src/lib.rs\n+++ b/src/lib.rs\n@@ -0,0 +1,20 @@\n{}",
        "+modified source\n".repeat(20)
    );
    Mock::given(path("/repos/octo/project/pulls/7"))
        .and(header("accept", "application/vnd.github.diff"))
        .respond_with(
            ResponseTemplate::new(200).set_body_string(format!("{lock_patch}{code_patch}")),
        )
        .mount(&server)
        .await;
    let plugin = plugin(&server);
    let diff = plugin
        .call_tool("get_pr_diff", json!({"repo":"octo/project","number":7}))
        .await
        .unwrap();
    let diff = diff.as_str().unwrap();
    assert!(diff.contains(
        "[omitted lockfile Cargo.lock (+2100/-1900); pass path_glob=\"Cargo.lock\" to view]"
    ));
    assert!(diff.contains(&code_patch));
    assert!(!diff.contains("lock entry"));
    let lock = plugin
        .call_tool(
            "get_pr_diff",
            json!({"repo":"octo/project","number":7,"path_glob":"Cargo.lock","max_bytes":140}),
        )
        .await
        .unwrap();
    let lock = lock.as_str().unwrap();
    assert!(lock.contains("diff --git a/Cargo.lock b/Cargo.lock"));
    assert!(lock.contains("truncated"));
    assert!(!lock.contains("src/lib.rs"));
    assert!(lock.len() <= 140);
}

#[tokio::test]
async fn extracts_only_failing_step_tails_from_actions_archive() {
    let server = MockServer::start().await;
    get(
        &server,
        "/repos/octo/project/actions/runs/500",
        json!({"id":500,"name":"Checks","conclusion":"failure","run_attempt":2}),
    )
    .await;
    get(
        &server,
        "/repos/octo/project/actions/runs/500/attempts/2/jobs",
        json!({"jobs":[
            {"id":9,"name":"test","conclusion":"success"},
            {"id":10,"name":"build","conclusion":"failure","steps":[
                {"number":1,"name":"Setup","conclusion":"success"},
                {"number":2,"name":"Build","conclusion":"failure"},
                {"number":3,"name":"Cleanup","conclusion":"success"}
            ]}
        ]}),
    )
    .await;
    let mut archive = ZipWriter::new(Cursor::new(Vec::new()));
    for (name, log) in [
        ("build/1_Setup.txt", "SECRET SUCCESS SETUP".to_owned()),
        (
            "build/2_Build.txt",
            (0..10_000)
                .map(|index| format!("\x1b[31mfailed line {index}\x1b[0m\n"))
                .collect(),
        ),
        ("build/3_Cleanup.txt", "SECRET SUCCESS CLEANUP".to_owned()),
    ] {
        archive
            .start_file(name, SimpleFileOptions::default())
            .unwrap();
        archive.write_all(log.as_bytes()).unwrap();
    }
    let archive = archive.finish().unwrap().into_inner();
    Mock::given(path("/repos/octo/project/actions/runs/500/attempts/2/logs"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(archive))
        .expect(1)
        .mount(&server)
        .await;
    let logs = plugin(&server)
        .call_tool(
            "get_ci_logs",
            json!({"repo":"octo/project","ref_or_run_id":"500","failed_only":true}),
        )
        .await
        .unwrap();
    let logs = logs.as_str().unwrap();
    assert!(logs.contains("failed line 9750") && logs.contains("failed line 9999"));
    assert!(!logs.contains("failed line 9749") && !logs.contains("SECRET SUCCESS"));
    assert!(!logs.contains('\x1b'));
    assert_eq!(
        logs.lines()
            .filter(|line| line.starts_with("failed line"))
            .count(),
        250
    );
    assert!(logs.len() < 12 * 1024);
}

#[tokio::test]
async fn refuses_api_redirects_and_downloads_same_origin_log_redirects_without_auth() {
    let target = MockServer::start().await;
    let server = MockServer::start().await;
    Mock::given(path("/repos/octo/project/issues/1"))
        .respond_with(ResponseTemplate::new(302).insert_header("location", target.uri().as_str()))
        .mount(&server)
        .await;
    let plugin = plugin(&server);
    assert!(
        plugin
            .call_tool("get_issue", json!({"repo":"octo/project","number":1}))
            .await
            .is_err()
    );
    assert!(target.received_requests().await.unwrap().is_empty());
    assert!(
        plugin
            .call_tool("get_issue", json!({"repo":"octo/../project","number":1}))
            .await
            .is_err()
    );
    get(
        &server,
        "/repos/octo/project/actions/runs/100",
        json!({"id":100,"conclusion":"failure"}),
    )
    .await;
    get(
        &server,
        "/repos/octo/project/actions/runs/100/jobs",
        json!({"jobs":[{"id":7,"conclusion":"failure"}]}),
    )
    .await;
    Mock::given(path("/repos/octo/project/actions/jobs/7/logs"))
        .and(header("authorization", format!("Bearer {TOKEN}").as_str()))
        .respond_with(
            ResponseTemplate::new(302).insert_header("location", "/signed-log?sig=synthetic"),
        )
        .mount(&server)
        .await;
    Mock::given(path("/signed-log"))
        .respond_with(ResponseTemplate::new(200).set_body_string("job runner failed"))
        .mount(&server)
        .await;
    let report = plugin
        .call_tool(
            "get_ci_logs",
            json!({"repo":"octo/project","ref_or_run_id":"100","tail_lines":1}),
        )
        .await
        .unwrap();
    assert!(report.as_str().unwrap().contains("job runner failed"));
    let requests = server.received_requests().await.unwrap();
    let download = requests
        .iter()
        .find(|request| request.url.path() == "/signed-log")
        .unwrap();
    assert!(!download.headers.contains_key("authorization"));
}

#[tokio::test]
async fn formats_reads_and_submits_atomic_review_and_issue_comment() {
    let server = MockServer::start().await;
    get(&server, "/repos/octo/project/issues/7", json!({
        "number":7,"title":"Report","state":"open","labels":[{"name":"bug"}],
        "assignees":[{"login":"alex","avatar_url":"avatar noise"}],"body":"<p>issue body</p><!--hidden-->","comments":1
    })).await;
    get(
        &server,
        "/repos/octo/project/issues/7/comments",
        json!([{"user":{"login":"sam"},"body":"latest comment"}]),
    )
    .await;
    let search = json!({"items":[
        {"number":7,"state":"open","title":"Report | title","repository_url":format!("{}/repos/octo/project", server.uri())},
        {"number":8,"state":"open","title":"not an issue","pull_request":{},"repository_url":format!("{}/repos/octo/project", server.uri())}
    ]});
    Mock::given(path("/search/issues"))
        .and(query_param(
            "q",
            "is:issue repo:octo/project state:open label:\"bug\" assignee:\"alex\" Report",
        ))
        .and(query_param("per_page", "30"))
        .respond_with(ResponseTemplate::new(200).set_body_json(search))
        .mount(&server)
        .await;
    get(&server, "/repos/octo/project/pulls/8", json!({
        "number":8,"title":"Fix","state":"open","user":{"login":"alex"},"draft":false,"mergeable":true,
        "base":{"ref":"main","sha":SHA},"head":{"ref":"fix","sha":NEW_SHA},"changed_files":1
    })).await;
    get(
        &server,
        "/repos/octo/project/pulls/8/files",
        json!([{"filename":"src/lib.rs","status":"modified","additions":2,"deletions":1}]),
    )
    .await;
    get(
        &server,
        "/repos/octo/project/pulls/8/reviews",
        json!([{"user":{"login":"sam"},"state":"APPROVED"}]),
    )
    .await;
    get(&server, "/repos/octo/project/pulls/8/comments", json!([
        {"id":3,"in_reply_to_id":2,"line":5,"path":"src/lib.rs","user":{"login":"alex"},"body":"the reply"},
        {"id":2,"line":5,"path":"src/lib.rs","user":{"login":"sam"},"body":"the thread"}
    ])).await;
    Mock::given(method("POST"))
        .and(path("/repos/octo/project/issues/7/comments"))
        .and(body_json(json!({"body":"hello"})))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({"id":100})))
        .expect(1)
        .mount(&server)
        .await;
    let suggestion = "```suggestion\nfixed();\n```";
    Mock::given(method("POST"))
        .and(path("/repos/octo/project/pulls/8/reviews"))
        .and(body_json(json!({
            "commit_id":NEW_SHA,"event":"REQUEST_CHANGES","body":"Please adjust",
            "comments":[{"path":"src/lib.rs","line":5,"side":"RIGHT","body":suggestion}]
        })))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"id":101,"state":"CHANGES_REQUESTED"})),
        )
        .expect(1)
        .mount(&server)
        .await;
    let plugin = plugin(&server);
    let issue = plugin
        .call_tool(
            "get_issue",
            json!({"repo":"octo/project","number":7,"include_comments":true}),
        )
        .await
        .unwrap();
    let issue = issue.as_str().unwrap();
    assert!(issue.contains("issue body") && issue.contains("latest comment"));
    assert!(!issue.contains("<p>") && !issue.contains("hidden") && !issue.contains("avatar noise"));
    let search = plugin.call_tool("search_issues", json!({"repo":"octo/project","query":"Report","state":"open","labels":["bug"],"assignee":"alex","limit":50})).await.unwrap();
    assert!(search.as_str().unwrap().contains(r"Report \| title"));
    assert!(!search.as_str().unwrap().contains("not an issue"));
    let pull = plugin
        .call_tool(
            "get_pr",
            json!({"repo":"octo/project","number":8,"include_files":true}),
        )
        .await
        .unwrap();
    let pull = pull.as_str().unwrap();
    for needle in [
        NEW_SHA,
        "APPROVED",
        "thread 2",
        "the reply",
        "(modified, +2/-1)",
    ] {
        assert!(pull.contains(needle), "{needle}");
    }
    let comment = plugin
        .call_tool(
            "post_comment",
            json!({"repo":"octo/project","number":7,"body":"hello"}),
        )
        .await
        .unwrap();
    assert_eq!(comment["id"], 100);
    let review = plugin.call_tool("submit_pr_review", json!({
        "repo":"octo/project","number":8,"commit_sha":NEW_SHA,"event":"REQUEST_CHANGES","body":"Please adjust",
        "inline_comments":[{"path":"src/lib.rs","line":5,"body":suggestion}]
    })).await.unwrap();
    assert_eq!(review["id"], 101);
}

#[tokio::test]
async fn updates_existing_enterprise_pr_and_uses_enterprise_graphql_path() {
    let server = MockServer::start().await;
    let plugin = GitHub::new(&format!("{}/api/v3/", server.uri()), TOKEN).unwrap();
    Mock::given(method("GET"))
        .and(path("/api/v3/repos/octo/project/pulls"))
        .and(query_param("head", "octo:fix/branch"))
        .and(query_param("base", "main"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([
            {"id":1,"number":8,"title":"old","body":"","draft":false,"node_id":"TEST_NODE"}
        ])))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("PATCH"))
        .and(path("/api/v3/repos/octo/project/pulls/8"))
        .and(body_json(json!({"title":"fix","body":"updated"})))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"id":1,"number":8,"draft":false,"node_id":"TEST_NODE"})),
        )
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/graphql"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data":{"convertPullRequestToDraft":{"pullRequest":{"isDraft":true}}}
        })))
        .expect(1)
        .mount(&server)
        .await;
    let result = plugin.call_tool("create_or_update_pr", json!({
        "repo":"octo/project","head":"fix/branch","base":"main","title":"fix","body":"updated","draft":true
    })).await.unwrap();
    assert_eq!(result["number"], 8);
    assert_eq!(result["draft"], true);
    let requests = server.received_requests().await.unwrap();
    assert!(
        !requests
            .iter()
            .any(|request| request.method == "POST" && request.url.path().ends_with("/pulls"))
    );
}

#[tokio::test]
async fn creates_one_pr_for_repeated_head_and_base() {
    struct Pulls {
        lookups: AtomicUsize,
        pull: Value,
    }
    impl Respond for Pulls {
        fn respond(&self, _: &Request) -> ResponseTemplate {
            let calls = self.lookups.fetch_add(1, Ordering::SeqCst);
            ResponseTemplate::new(200).set_body_json(if calls == 0 {
                json!([])
            } else {
                json!([self.pull])
            })
        }
    }

    let server = MockServer::start().await;
    let endpoint = "/repos/octo/project/pulls";
    let pull = json!({"id":99,"number":33,"title":"Fix","body":"","draft":false});
    Mock::given(method("GET"))
        .and(path(endpoint))
        .and(query_param("head", "other:fix"))
        .and(query_param("base", "main"))
        .respond_with(Pulls {
            lookups: AtomicUsize::new(0),
            pull: pull.clone(),
        })
        .expect(2)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(endpoint))
        .and(body_json(
            json!({"head":"other:fix","base":"main","title":"Fix","body":"","draft":false}),
        ))
        .respond_with(ResponseTemplate::new(201).set_body_json(pull))
        .expect(1)
        .mount(&server)
        .await;
    let plugin = plugin(&server);
    let args =
        json!({"repo":"octo/project","head":"other:fix","base":"main","title":"Fix","body":""});
    let first = plugin
        .call_tool("create_or_update_pr", args.clone())
        .await
        .unwrap();
    let second = plugin.call_tool("create_or_update_pr", args).await.unwrap();
    assert_eq!(first, second);
    assert_eq!(first["number"], 33);
    assert!(
        !server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .any(|request| request.method == "PATCH")
    );
}

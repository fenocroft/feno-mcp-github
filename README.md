# feno-mcp-github

A stdio MCP server for GitHub Cloud and GitHub Enterprise Server (GHES). It exposes the eight portable WP-18 forge tools and five SEP-3415 event sources. It uses Rustls and the system certificate store.

## Run

```sh
cargo build --release --locked
GITHUB_TOKEN="$YOUR_TOKEN" ./target/release/feno-mcp-github
```

Set `GITHUB_TOKEN` in the server's host environment to a PAT or GitHub App installation token. `GITHUB_API_URL` defaults to `https://api.github.com`; on GHES set it to the REST API base, for example `https://github.example.com/api/v3`. For a private CA, install its certificate in the system trust store. Use `feno-mcp-github --tools-json` to print the schema array without credentials or a network connection.

Give the token access to the repositories you want to query. For fine-grained tokens, enable Issues and Pull requests read access for issue and PR tools, and Actions read access for workflow runs and logs. Commenting requires Issues or Pull requests write access; PR creation, updates and reviews require Pull requests write access. Access to organization data, private activity or installation-scoped search results also depends on the token and GitHub instance. Let Feno's `require_approval` policy gate the three write tools.

## Tools

All `repo` arguments use `owner/name`.
Read results use the `markdown`, `diff`, or `logs` field in structured tool output.

| Tool | Arguments and behavior |
| --- | --- |
| `get_issue` | `repo`, `number`, optional `include_comments` for the latest ten comments. Returns compact Markdown with labels and assignees. |
| `search_issues` | Optional `repo`, `query`, `state` (`open`, `closed`, `all`), `labels` (array), `assignee`, `limit` (at most 30). Returns issues ordered by most recently updated. |
| `get_pr` | `repo`, `number`, optional `include_files`. Returns refs and SHAs, draft and mergeability, review summaries and recent inline threads. The optional changed-file list is capped at 100. |
| `get_pr_diff` | `repo`, `number`, optional `path_glob` and `max_bytes`. Returns a unified diff. With no glob, common lockfiles are summarized rather than included. Use a glob such as `crates/**/*.rs` or `**/Cargo.lock` to request matching files explicitly. Default output is 24 KiB, capped at 128 KiB. |
| `get_ci_logs` | `repo`, `ref_or_run_id`, optional `failed_only` (default `true`) and `tail_lines` (default 250, maximum 1,000). Accepts a full commit SHA, branch, Actions run ID, `run/123` or `pr/45` (also `#45`). A plain number is tried as a run first. Uses numbered step files from the Actions log archive where available, with timestamped job logs as a fallback. For job-level failures without step records, returns the job tail. Strips terminal control sequences and caps returned log text at 48 KiB. |
| `post_comment` | `repo`, `number`, `body`. Posts on an issue or PR. |
| `create_or_update_pr` | `repo`, `head`, `base`, `title`, `body`, optional `draft`. Reuses an open PR for the same head/base; use `owner:branch` for a fork head. Omitting `draft` preserves an existing PR's state; changing that state uses GitHub GraphQL. |
| `submit_pr_review` | `repo`, `number`, full `commit_sha`, `event` (`COMMENT`, `APPROVE`, `REQUEST_CHANGES`), `body`, optional `inline_comments` (`path`, `line`, `body`). Sends a single review request pinned to the commit; inline locations are one-based lines on the new side of the diff. Markdown suggestion fences are preserved. |

## Events

| Event | Filter arguments (in addition to `repo`) |
| --- | --- |
| `issue.labeled` | `label` |
| `issue.assigned` | `assignee` |
| `pull_request.updated` | `base_branch`, `ignore_drafts` |
| `pull_request.review_submitted` | `author`, `state` |
| `workflow_run.completed` | `workflow` (ID, name, path, or filename), `branch`, `head_sha`, `conclusion` |

Filters other than `repo` are optional. The first poll establishes a baseline without replay. Later polls use conditional requests and honor GitHub's polling and rate-limit headers. `events/stream` uses the SDK's adaptive polling and active watermark heartbeats. Save the returned cursor to resume a subscription. Cursors are bound to the event, filters, API URL and credential; rotating the token requires a new baseline.

These are polling feeds. PR updates are inferred from observed changes in the latest 100 PRs matching the base filter: a new PR, a changed head SHA, or a draft becoming ready. Intermediate transitions between polls can be missed. Review events depend on visibility and delivery timing in GitHub's repository activity feed. Workflow events report completion per observed run attempt. Activity and workflow feeds are bounded to three GitHub pages per poll; a busy repository or extended downtime can leave gaps.

## Test

```sh
cargo test --locked
```

Tests use synthetic data and local mock HTTP servers. They cover the schema budget, conditional polling and rate limits, event filters, lockfile omission, failing-step extraction, and GitHub Cloud/GHES request handling.

## Container or native binary

Build locally with rootless Podman (or replace `podman` with `docker`). The first command after the build checks the schema without any credentials.

```sh
podman build -t localhost/feno-mcp-github:local .
podman run --rm --network=none localhost/feno-mcp-github:local --tools-json
# Export the variables described above before launching the connector.
podman run --rm -i --read-only --cap-drop=ALL --security-opt=no-new-privileges \
  --env GITHUB_TOKEN \
  localhost/feno-mcp-github:local
```

Use `-i` without a TTY: MCP JSON-RPC uses stdin and stdout. The image runs as UID 65532. Pass secrets by environment variable name at runtime, never as build arguments.

For a release with a published image, `feno plugin install github --method container` and `feno plugin enable github --agent <agent-id> --method container` select the catalog's pinned GHCR image. Use `--method binary` for a native archive. Both modes expose the same tools and require the same host policy. See the [catalog guide](https://github.com/fenocroft/feno-plugins#native-and-container-delivery).

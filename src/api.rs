use std::{env, time::Duration};

use anyhow::{Context, Result, bail, ensure};
use reqwest::{
    Client, Method, Response, StatusCode, Url,
    header::{ACCEPT, AUTHORIZATION, HeaderMap, HeaderValue, LOCATION},
};
use serde_json::Value;
use sha2::{Digest, Sha256};

const JSON_LIMIT: usize = 8 * 1024 * 1024;
pub const CONTENT_LIMIT: usize = 16 * 1024 * 1024;
pub const JSON: &str = "application/vnd.github+json";

pub struct GitHub {
    client: Client,
    base: Url,
    auth: HeaderValue,
    pub(crate) events: crate::events::PollState,
    pub(crate) writes: tokio::sync::Mutex<()>,
}

#[derive(Debug)]
pub(crate) struct ApiStatus(pub StatusCode);

impl std::fmt::Display for ApiStatus {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "GitHub returned HTTP {}", self.0)
    }
}

impl std::error::Error for ApiStatus {}

#[derive(Debug, Clone)]
pub(crate) struct Repo<'a> {
    pub(crate) owner: &'a str,
    pub(crate) name: &'a str,
}

impl<'a> Repo<'a> {
    pub(crate) fn parse(slug: &'a str) -> Result<Self> {
        let (owner, name) = slug.split_once('/').context("repo must be owner/name")?;
        ensure!(
            !owner.is_empty()
                && owner.len() <= 39
                && owner
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
                && !name.is_empty()
                && name.len() <= 100
                && !matches!(name, "." | "..")
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b)),
            "repo must be owner/name"
        );
        Ok(Self { owner, name })
    }

    pub(crate) fn path(&self, tail: &[&str]) -> Vec<String> {
        ["repos", self.owner, self.name]
            .into_iter()
            .chain(tail.iter().copied())
            .map(str::to_owned)
            .collect()
    }

    pub(crate) fn slug(&self) -> String {
        format!("{}/{}", self.owner, self.name)
    }
}

impl GitHub {
    pub fn from_env() -> Result<Self> {
        let token = env::var("GITHUB_TOKEN").context("GITHUB_TOKEN must be set")?;
        let base = env::var("GITHUB_API_URL").unwrap_or_else(|_| "https://api.github.com".into());
        Self::new(&base, &token)
    }

    pub fn new(base: &str, token: &str) -> Result<Self> {
        let mut base = Url::parse(base).map_err(|_| anyhow::anyhow!("invalid GITHUB_API_URL"))?;
        ensure!(
            (base.scheme() == "https"
                || (base.scheme() == "http"
                    && matches!(base.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"))))
                && base.host().is_some()
                && base.username().is_empty()
                && base.password().is_none()
                && base.query().is_none()
                && base.fragment().is_none(),
            "GITHUB_API_URL must be an HTTPS API base URL (HTTP is allowed on loopback)"
        );
        base.path_segments_mut().expect("HTTP URL").pop_if_empty();
        ensure!(
            !token.is_empty() && token.bytes().all(|b| b.is_ascii_graphic()),
            "invalid GITHUB_TOKEN"
        );
        let mut auth = HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|_| anyhow::anyhow!("invalid GITHUB_TOKEN"))?;
        auth.set_sensitive(true);
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .user_agent("feno-mcp-github/0.1.0")
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30))
            .build()?;
        let mut hash = Sha256::new();
        hash.update(b"feno-mcp-github cursor v1\0");
        hash.update(base.as_str());
        hash.update([0]);
        hash.update(token.as_bytes());
        Ok(Self {
            client,
            base,
            auth,
            events: crate::events::PollState::new(&hash.finalize())?,
            writes: Default::default(),
        })
    }

    pub(crate) fn url(&self, path: &[String]) -> Result<Url> {
        let mut url = self.base.clone();
        let mut segments = url.path_segments_mut().expect("HTTP URL");
        for part in path {
            // url's path segment serializer intentionally drops dot segments.
            ensure!(
                !matches!(part.as_str(), "." | ".."),
                "invalid API path segment"
            );
            segments.push(part);
        }
        drop(segments);
        Ok(url)
    }

    pub(crate) async fn send(
        &self,
        method: Method,
        url: Url,
        accept: &str,
        headers: HeaderMap,
        body: Option<&Value>,
    ) -> Result<Response> {
        ensure!(
            url.origin() == self.base.origin(),
            "unexpected GitHub API origin"
        );
        let mut request = self
            .client
            .request(method, url)
            .headers(headers)
            .header(ACCEPT, accept)
            .header(AUTHORIZATION, self.auth.clone());
        if let Some(body) = body {
            request = request.json(body);
        }
        // Request URLs can contain private search terms and query parameters.
        request
            .send()
            .await
            .map_err(|error| error.without_url().into())
    }

    pub(crate) async fn json(
        &self,
        method: Method,
        url: Url,
        body: Option<&Value>,
    ) -> Result<Value> {
        let response = self.send(method, url, JSON, HeaderMap::new(), body).await?;
        json_response(response).await
    }

    pub(crate) async fn get(&self, path: &[String], query: &[(&str, &str)]) -> Result<Value> {
        let mut url = self.url(path)?;
        if !query.is_empty() {
            url.query_pairs_mut().extend_pairs(query);
        }
        self.json(Method::GET, url, None).await
    }

    pub(crate) async fn repo_json(&self, repo: &Repo<'_>, path: &[&str]) -> Result<Value> {
        self.get(&repo.path(path), &[]).await
    }

    pub(crate) async fn graphql(&self, body: &Value) -> Result<Value> {
        let mut url = self.base.clone();
        let enterprise = url.path().ends_with("/api/v3");
        let mut path = url.path_segments_mut().expect("HTTP URL");
        if enterprise {
            path.pop();
        }
        path.push("graphql");
        drop(path);
        let result = self.json(Method::POST, url, Some(body)).await?;
        ensure!(
            result["errors"].as_array().is_none_or(Vec::is_empty) && result["data"].is_object(),
            "GitHub did not apply the pull request draft change"
        );
        Ok(result)
    }

    pub(crate) async fn action_log(&self, url: Url, accept: &str) -> Result<Vec<u8>> {
        let mut response = self
            .send(Method::GET, url, accept, HeaderMap::new(), None)
            .await?;
        if response.status().is_redirection() {
            let location = response
                .headers()
                .get(LOCATION)
                .and_then(|value| value.to_str().ok())
                .context("GitHub log redirect was missing its destination")?;
            let target = response
                .url()
                .join(location)
                .map_err(|_| anyhow::anyhow!("invalid GitHub log redirect"))?;
            let trusted_storage = target.scheme() == "https"
                && target.port_or_known_default() == Some(443)
                && target.host_str().is_some_and(|host| {
                    [
                        ".blob.core.windows.net",
                        ".actions.githubusercontent.com",
                        ".githubusercontent.com",
                    ]
                    .iter()
                    .any(|suffix| host.ends_with(suffix))
                });
            ensure!(
                (target.origin() == self.base.origin() || trusted_storage)
                    && target.username().is_empty()
                    && target.password().is_none(),
                "unexpected GitHub log redirect destination"
            );
            response = self
                .client
                .get(target)
                .send()
                .await
                .map_err(|error| error.without_url())?;
        }
        read_response(response, CONTENT_LIMIT).await
    }
}

pub(crate) fn check_status(response: &Response) -> Result<()> {
    if !response.status().is_success() {
        bail!(ApiStatus(response.status()));
    }
    Ok(())
}

pub(crate) async fn json_response(response: Response) -> Result<Value> {
    let bytes = read_response(response, JSON_LIMIT).await?;
    serde_json::from_slice(&bytes).context("invalid GitHub JSON response")
}

pub(crate) async fn text_response(response: Response, limit: usize) -> Result<String> {
    let bytes = read_response(response, limit).await?;
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

async fn read_response(mut response: Response, limit: usize) -> Result<Vec<u8>> {
    check_status(&response)?;
    ensure!(
        response
            .content_length()
            .is_none_or(|len| len <= limit as u64),
        "GitHub response exceeds the byte limit"
    );
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| error.without_url())?
    {
        ensure!(
            chunk.len() <= limit - bytes.len(),
            "GitHub response exceeds the byte limit"
        );
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

pub(crate) fn array(value: &Value) -> Result<&[Value]> {
    value
        .as_array()
        .map(Vec::as_slice)
        .context("expected GitHub list response")
}

pub(crate) fn string<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key].as_str().unwrap_or_default()
}

pub(crate) fn id(value: &Value) -> Result<String> {
    Ok(value["id"]
        .as_u64()
        .context("missing GitHub object ID")?
        .to_string())
}

pub(crate) fn clip(text: &str, bytes: usize) -> &str {
    &text[..text.floor_char_boundary(bytes.min(text.len()))]
}

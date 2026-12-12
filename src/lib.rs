mod api;
mod ci;
mod contract;
mod diff;
mod events;
mod tools;

pub use api::GitHub;
pub use contract::tools;

#[feno_plugin_sdk::async_trait]
impl feno_plugin_sdk::ToolPlugin for GitHub {
    fn tools(&self) -> Vec<serde_json::Value> {
        tools()
    }

    async fn call(
        &self,
        name: &str,
        arguments: serde_json::Value,
    ) -> anyhow::Result<serde_json::Value> {
        let result = self.call_tool(name, arguments).await?;
        Ok(match name {
            "get_issue" | "search_issues" | "get_pr" => serde_json::json!({"markdown": result}),
            "get_pr_diff" => serde_json::json!({"diff": result}),
            "get_ci_logs" => serde_json::json!({"logs": result}),
            _ => result,
        })
    }
}

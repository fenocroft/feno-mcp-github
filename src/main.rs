#[tokio::main]
async fn main() -> anyhow::Result<()> {
    if std::env::args_os().any(|arg| arg == "--tools-json") {
        serde_json::to_writer(std::io::stdout().lock(), &feno_mcp_github::tools())?;
        println!();
        return Ok(());
    }
    feno_plugin_sdk::init_tracing();
    feno_plugin_sdk::serve_tools_events(feno_mcp_github::GitHub::from_env()?).await
}

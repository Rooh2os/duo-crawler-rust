use anyhow::Result;
use serde_json::json;

pub async fn send_webhook(url: &str, content: &str) -> Result<()> {
    if url.trim().is_empty() {
        return Ok(());
    }
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(5))
        .build()?;
    let body = json!({
        "username": "Duo Crawler",
        "content": content,
    });
    let resp = client.post(url).json(&body).send().await?;
    if !resp.status().is_success() {
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        anyhow::bail!("discord webhook failed {}: {}", status, text);
    }
    Ok(())
}

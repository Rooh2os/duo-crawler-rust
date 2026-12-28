use anyhow::{anyhow, Result};
use serde_json::json;

use crate::model::{Friend, Profile};

pub struct GephiClient {
    base: String,
    workspace: String,
    http: reqwest::Client,
}

impl GephiClient {
    pub fn new(host: &str, port: u16, workspace: &str) -> Self {
        let base = format!("http://{}:{}", host, port);
        Self { base, workspace: workspace.trim_matches('/').to_string(), http: reqwest::Client::new() }
    }

    fn url(&self) -> String {
        format!("{}/{}/?operation=updateGraph", self.base, self.workspace)
    }

    pub async fn push_profile(&self, profile: &Profile, followers: &[Friend], following: &[Friend]) -> Result<()> {
        // Gephi streaming format (GraphStreaming) accepts JSON objects separated by \r\n
        let mut lines: Vec<String> = Vec::new();
        let uname = profile.username.clone();
        let node = json!({
            "an": {
                (uname.clone()): {
                    "label": profile.display_name.clone().unwrap_or_else(|| uname.clone()),
                    "username": uname.clone(),
                    "user_id": profile.user_id.clone(),
                    "total_xp": profile.total_xp,
                    "streak": profile.streak,
                    "size": (10.0 + (profile.total_xp as f64).ln().max(0.0))
                }
            }
        });
        lines.push(node.to_string());

        for f in followers {
            lines.push(json!({"an": { f.username.clone(): {"label": f.display_name.clone().unwrap_or_else(|| f.username.clone()), "username": f.username } }}).to_string());
            let eid = format!("{}->{}", f.username, profile.username);
            lines.push(json!({"ae": { eid: {"source": f.username, "target": profile.username, "directed": true } }}).to_string());
        }
        for f in following {
            lines.push(json!({"an": { f.username.clone(): {"label": f.display_name.clone().unwrap_or_else(|| f.username.clone()), "username": f.username } }}).to_string());
            let eid = format!("{}->{}", profile.username, f.username);
            lines.push(json!({"ae": { eid: {"source": profile.username, "target": f.username, "directed": true } }}).to_string());
        }

        let body = lines.join("\r\n") + "\r\n";
        let resp = self.http.post(self.url())
            .header("Content-Type", "application/json")
            .body(body)
            .send().await?;
        if !resp.status().is_success() {
            let status = resp.status();
            let t = resp.text().await.unwrap_or_default();
            return Err(anyhow!("gephi push failed {}: {}", status, t));
        }
        Ok(())
    }
}

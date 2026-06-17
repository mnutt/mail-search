use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MailMessage {
    #[serde(default)]
    pub message_key: String,
    #[serde(default)]
    pub sequence: u64,
    pub message_id: String,
    pub date_ns: i64,
    pub from: String,
    pub to: Vec<String>,
    pub cc: Vec<String>,
    pub bcc: Vec<String>,
    pub reply_to: String,
    pub subject: String,
    pub text: String,
    pub html: String,
    #[serde(default, alias = "attachment_text")]
    pub attachments_text: String,
    pub attachment_count: u32,
}

impl MailMessage {
    pub fn searchable_body(&self) -> String {
        if self.text.trim().is_empty() {
            strip_html(&self.html)
        } else {
            self.text.clone()
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct SearchHit {
    pub score: f32,
    pub message_key: String,
    pub sequence: u64,
    pub message_id: String,
    pub date_ns: i64,
    pub from: String,
    pub to: Vec<String>,
    pub subject: String,
    pub snippet: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct SearchResponse {
    pub query: String,
    pub fuzzy: bool,
    pub count: usize,
    pub hits: Vec<SearchHit>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct StoredMailMessage {
    pub message: MailMessage,
    pub attachments: Vec<AttachmentMetadata>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct AttachmentMetadata {
    pub id: String,
    pub index: u32,
    pub filename: String,
    pub content_type: String,
    pub content_id: String,
    pub size: u64,
    pub checksum: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct IndexStats {
    pub committed_docs: u64,
    pub pending_docs: usize,
}

fn strip_html(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut in_tag = false;
    for ch in input.chars() {
        match ch {
            '<' => in_tag = true,
            '>' => in_tag = false,
            _ if !in_tag => out.push(ch),
            _ => {}
        }
    }
    out
}

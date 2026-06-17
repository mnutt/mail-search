use crate::models::{IndexStats, MailMessage, SearchHit, SearchResponse};
use anyhow::{Context, Result, anyhow};
use serde_json::Value;
use std::{
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};
use tantivy::{
    Document, Index, IndexReader, IndexWriter, TantivyDocument, Term,
    collector::{Count, TopDocs},
    doc,
    query::{BooleanQuery, FuzzyTermQuery, Occur, Query, QueryParser},
    schema::{FAST, Field, INDEXED, STORED, STRING, Schema, TEXT},
};

const DEFAULT_WRITER_MEMORY_BYTES: usize = 128 * 1024 * 1024;

#[derive(Clone)]
pub struct MailIndex {
    inner: Arc<Inner>,
}

struct Inner {
    index: Index,
    reader: IndexReader,
    writer: Mutex<IndexWriter>,
    fields: Fields,
    pending_docs: AtomicUsize,
}

#[derive(Debug, Copy, Clone)]
struct Fields {
    message_key: Field,
    sequence: Field,
    message_id: Field,
    date_ns: Field,
    from: Field,
    to: Field,
    subject: Field,
    body: Field,
    attachments_text: Field,
}

impl MailIndex {
    pub fn open(path: &Path) -> Result<Self> {
        std::fs::create_dir_all(path)
            .with_context(|| format!("create index dir {}", path.display()))?;

        let schema = schema();
        let index = match Index::open_in_dir(path) {
            Ok(index) if Fields::from_schema(index.schema()).is_ok() => index,
            Ok(_) => {
                tracing::warn!(
                    index_dir = %path.display(),
                    "recreating incompatible Tantivy index schema"
                );
                std::fs::remove_dir_all(path)
                    .with_context(|| format!("remove incompatible index {}", path.display()))?;
                std::fs::create_dir_all(path)
                    .with_context(|| format!("recreate index dir {}", path.display()))?;
                Index::create_in_dir(path, schema.clone())
                    .with_context(|| format!("create index in {}", path.display()))?
            }
            Err(_) => Index::create_in_dir(path, schema.clone())
                .with_context(|| format!("create index in {}", path.display()))?,
        };
        let fields = Fields::from_schema(index.schema())?;
        let reader = index.reader().context("create tantivy reader")?;
        let writer = index
            .writer(DEFAULT_WRITER_MEMORY_BYTES)
            .context("create tantivy writer")?;

        Ok(Self {
            inner: Arc::new(Inner {
                index,
                reader,
                writer: Mutex::new(writer),
                fields,
                pending_docs: AtomicUsize::new(0),
            }),
        })
    }

    pub fn add_message(&self, message: &MailMessage) -> Result<()> {
        let fields = self.inner.fields;
        let body = message.searchable_body();
        let to = message.to.join(" ");
        let dedupe_term = if message.message_key.trim().is_empty() {
            Term::from_field_text(fields.message_id, &message.message_id)
        } else {
            Term::from_field_text(fields.message_key, &message.message_key)
        };

        let document = doc!(
            fields.message_key => message.message_key.as_str(),
            fields.sequence => message.sequence,
            fields.message_id => message.message_id.as_str(),
            fields.date_ns => message.date_ns as u64,
            fields.from => message.from.as_str(),
            fields.to => to.as_str(),
            fields.subject => message.subject.as_str(),
            fields.body => body.as_str(),
            fields.attachments_text => message.attachments_text.as_str(),
        );

        let mut writer = self
            .inner
            .writer
            .lock()
            .map_err(|_| anyhow!("index writer lock poisoned"))?;
        writer.delete_term(dedupe_term);
        writer.add_document(document)?;
        let pending = self.inner.pending_docs.fetch_add(1, Ordering::Relaxed) + 1;
        if pending >= 2_000 {
            self.commit_locked(&mut writer)?;
        }
        Ok(())
    }

    pub fn commit(&self) -> Result<()> {
        let mut writer = self
            .inner
            .writer
            .lock()
            .map_err(|_| anyhow!("index writer lock poisoned"))?;
        self.commit_locked(&mut writer)
    }

    pub fn commit_if_pending(&self) -> Result<bool> {
        let mut writer = self
            .inner
            .writer
            .lock()
            .map_err(|_| anyhow!("index writer lock poisoned"))?;
        if self.inner.pending_docs.load(Ordering::Relaxed) == 0 {
            return Ok(false);
        }
        self.commit_locked(&mut writer)?;
        Ok(true)
    }

    pub fn search(&self, raw_query: &str, fuzzy: bool, limit: usize) -> Result<SearchResponse> {
        self.commit_if_pending()?;

        let query: Box<dyn Query> = if fuzzy {
            self.fuzzy_query(raw_query)
        } else {
            let parser = QueryParser::for_index(
                &self.inner.index,
                vec![
                    self.inner.fields.subject,
                    self.inner.fields.from,
                    self.inner.fields.to,
                    self.inner.fields.body,
                    self.inner.fields.attachments_text,
                ],
            );
            Ok(parser.parse_query(raw_query)?.box_clone())
        }?;

        let searcher = self.inner.reader.searcher();
        let collector = (TopDocs::with_limit(limit).order_by_score(), Count);
        let (top_docs, count) = searcher.search(&query, &collector)?;
        let schema = self.inner.index.schema();
        let mut hits = Vec::with_capacity(top_docs.len());

        for (score, address) in top_docs {
            let doc = searcher.doc::<TantivyDocument>(address)?;
            hits.push(hit_from_json(score, &doc.to_json(&schema)));
        }

        Ok(SearchResponse {
            query: raw_query.to_string(),
            fuzzy,
            count,
            hits,
        })
    }

    pub fn stats(&self) -> IndexStats {
        IndexStats {
            committed_docs: self.inner.reader.searcher().num_docs() as u64,
            pending_docs: self.inner.pending_docs.load(Ordering::Relaxed),
        }
    }

    fn commit_locked(&self, writer: &mut IndexWriter) -> Result<()> {
        writer.commit()?;
        self.inner.reader.reload()?;
        self.inner.pending_docs.store(0, Ordering::Relaxed);
        Ok(())
    }

    fn fuzzy_query(&self, raw_query: &str) -> Result<Box<dyn Query>> {
        let terms = query_terms(raw_query);
        if terms.is_empty() {
            let parser = QueryParser::for_index(&self.inner.index, vec![self.inner.fields.body]);
            return Ok(parser.parse_query("*")?.box_clone());
        }

        let fields = [
            self.inner.fields.subject,
            self.inner.fields.from,
            self.inner.fields.to,
            self.inner.fields.body,
            self.inner.fields.attachments_text,
        ];
        let mut must_clauses: Vec<(Occur, Box<dyn Query>)> = Vec::with_capacity(terms.len());
        for term_text in terms {
            let distance = if term_text.len() <= 4 { 1 } else { 2 };
            let mut should_clauses: Vec<(Occur, Box<dyn Query>)> = Vec::with_capacity(fields.len());
            for field in fields {
                let term = Term::from_field_text(field, &term_text);
                should_clauses.push((
                    Occur::Should,
                    Box::new(FuzzyTermQuery::new(term, distance, true)),
                ));
            }
            must_clauses.push((Occur::Must, Box::new(BooleanQuery::new(should_clauses))));
        }

        Ok(Box::new(BooleanQuery::new(must_clauses)))
    }
}

fn schema() -> Schema {
    let mut builder = Schema::builder();
    builder.add_text_field("message_key", STRING | STORED);
    builder.add_u64_field("sequence", INDEXED | STORED | FAST);
    builder.add_text_field("message_id", STRING | STORED);
    builder.add_u64_field("date_ns", INDEXED | STORED | FAST);
    builder.add_text_field("from", TEXT | STORED);
    builder.add_text_field("to", TEXT | STORED);
    builder.add_text_field("subject", TEXT | STORED);
    builder.add_text_field("body", TEXT);
    builder.add_text_field("attachments_text", TEXT);
    builder.build()
}

impl Fields {
    fn from_schema(schema: Schema) -> Result<Self> {
        Ok(Self {
            message_key: schema.get_field("message_key")?,
            sequence: schema.get_field("sequence")?,
            message_id: schema.get_field("message_id")?,
            date_ns: schema.get_field("date_ns")?,
            from: schema.get_field("from")?,
            to: schema.get_field("to")?,
            subject: schema.get_field("subject")?,
            body: schema.get_field("body")?,
            attachments_text: schema.get_field("attachments_text")?,
        })
    }
}

fn query_terms(raw_query: &str) -> Vec<String> {
    raw_query
        .split(|ch: char| !ch.is_alphanumeric())
        .filter_map(|part| {
            let trimmed = part.trim().to_ascii_lowercase();
            (trimmed.len() >= 2).then_some(trimmed)
        })
        .take(8)
        .collect()
}

fn hit_from_json(score: f32, json: &str) -> SearchHit {
    let value: Value = serde_json::from_str(json).unwrap_or(Value::Null);
    let message_key = first_text(&value, "message_key");
    let sequence = first_u64(&value, "sequence");
    let message_id = first_text(&value, "message_id");
    let date_ns = first_u64(&value, "date_ns") as i64;
    let from = first_text(&value, "from");
    let to_text = first_text(&value, "to");
    let subject = first_text(&value, "subject");

    SearchHit {
        score,
        message_key,
        sequence,
        message_id,
        date_ns,
        from,
        to: to_text
            .split_whitespace()
            .map(ToOwned::to_owned)
            .collect::<Vec<_>>(),
        snippet: subject.clone(),
        subject,
    }
}

fn first_text(value: &Value, field: &str) -> String {
    value
        .get(field)
        .and_then(Value::as_array)
        .and_then(|items| items.first())
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn first_u64(value: &Value, field: &str) -> u64 {
    value
        .get(field)
        .and_then(Value::as_array)
        .and_then(|items| items.first())
        .and_then(Value::as_u64)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn query_terms_lowercases_and_limits_noise() {
        assert_eq!(
            query_terms("From: Alice, subjct"),
            vec!["from", "alice", "subjct"]
        );
    }

    #[test]
    fn search_finds_attachment_text() {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "mail-search-attachment-test-{}-{nanos}",
            std::process::id()
        ));

        let index = MailIndex::open(&path).unwrap();
        index
            .add_message(&MailMessage {
                message_key: "attachment-only".to_string(),
                sequence: 1,
                message_id: "attachment-only".to_string(),
                date_ns: 1,
                from: "alice@example.test".to_string(),
                to: vec!["bob@example.test".to_string()],
                cc: Vec::new(),
                bcc: Vec::new(),
                reply_to: String::new(),
                subject: "Quarterly report".to_string(),
                text: "See attached.".to_string(),
                html: String::new(),
                attachments_text: "needlefromattachment".to_string(),
                attachment_count: 1,
            })
            .unwrap();

        let response = index.search("needlefromattachment", false, 10).unwrap();
        assert_eq!(response.count, 1);
        assert_eq!(response.hits[0].message_id, "attachment-only");

        drop(index);
        let _ = std::fs::remove_dir_all(path);
    }

    #[test]
    fn adding_same_message_id_replaces_previous_document() {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "mail-search-replace-test-{}-{nanos}",
            std::process::id()
        ));

        let index = MailIndex::open(&path).unwrap();
        let mut message = MailMessage {
            message_key: "same-message-key".to_string(),
            sequence: 1,
            message_id: "same-message".to_string(),
            date_ns: 1,
            from: "alice@example.test".to_string(),
            to: vec!["bob@example.test".to_string()],
            cc: Vec::new(),
            bcc: Vec::new(),
            reply_to: String::new(),
            subject: "oldunique".to_string(),
            text: "first body".to_string(),
            html: String::new(),
            attachments_text: String::new(),
            attachment_count: 0,
        };

        index.add_message(&message).unwrap();
        message.subject = "newunique".to_string();
        message.text = "second body".to_string();
        index.add_message(&message).unwrap();

        let old_response = index.search("oldunique", false, 10).unwrap();
        let new_response = index.search("newunique", false, 10).unwrap();

        assert_eq!(old_response.count, 0);
        assert_eq!(new_response.count, 1);
        assert_eq!(new_response.hits[0].message_id, "same-message");
        assert_eq!(new_response.hits[0].message_key, "same-message-key");

        drop(index);
        let _ = std::fs::remove_dir_all(path);
    }
}

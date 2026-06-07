# Search Design

This app uses Tantivy for the mail index. The goal is a local, embedded index
that can handle about 1M messages without a JVM, a separate service, or a large
resident database process.

## Research Summary

- Tantivy 0.26.1 is an embeddable Rust full-text search library inspired by
  Lucene. Its docs describe tokenized/stored fields, explicit commit behavior,
  BM25 search with `QueryParser`, and `TopDocs` retrieval.
- Tantivy supports fuzzy term queries using Levenshtein distance through
  `FuzzyTermQuery`. That makes typo-tolerant search available without adding a
  second fuzzy index.
- Tantivy indexes are segment-based and memory-mapped. The writer memory budget
  is explicit; this app uses 128 MiB by default and commits every 2,000 messages
  to keep live memory bounded.
- SQLite FTS5 is a strong embedded option for exact full-text search, but fuzzy
  matching is not a first-class FTS5 feature. For this app, Tantivy is the better
  fit because fuzzy matching, BM25 scoring, and Rust embedding are all native.

## Implementation Notes

- The schema stores only display metadata (`message_id`, `date_ns`, `from`,
  `to`, and `subject`). The body is indexed but not stored, keeping disk usage
  lower for large mailboxes.
- Normal search uses Tantivy's query parser across subject, sender, recipients,
  and body.
- Fuzzy search tokenizes the user's query into up to eight terms and requires
  each term to match at least one searchable field with edit distance 1 or 2.
- Local development can ingest test messages with `POST /api/messages`.
- Sandstorm subscription is wired around `mail-bridge`'s `MailFeed`
  capability: request a `MailFeed`, claim it server-side, pass an
  `EmailSendPort`, and index each delivered `EmailMessage`. The callback RPC
  runs on a dedicated single-thread runtime so the exported receiver capability
  stays alive after the HTTP claim request returns.

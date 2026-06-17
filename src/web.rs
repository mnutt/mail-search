use crate::{
    AppContext,
    models::{AttachmentMetadata, MailMessage, SearchHit, SearchResponse, StoredMailMessage},
    state::SubscriptionStartPreference,
};
use axum::{
    Form, Json, Router,
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    response::{Html, IntoResponse, Redirect, Response},
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::json;
use std::{
    cmp::Ordering as CmpOrdering,
    sync::{Arc, atomic::Ordering},
};

const DEFAULT_SEARCH_LIMIT: usize = 100;
const SEARCH_LIMIT_STEP: usize = 100;
const MAX_INTERACTIVE_RESULTS: usize = 1_000;

#[derive(Debug, Deserialize)]
pub struct SearchParams {
    q: Option<String>,
    fuzzy: Option<String>,
    limit: Option<usize>,
    sort: Option<String>,
    dir: Option<String>,
    #[serde(rename = "powerboxError")]
    powerbox_error: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct ClaimForm {
    #[serde(rename = "feedToken")]
    #[cfg_attr(not(feature = "sandstorm"), allow(dead_code))]
    feed_token: String,
    #[serde(rename = "storeToken")]
    #[cfg_attr(not(feature = "sandstorm"), allow(dead_code))]
    store_token: String,
    #[serde(rename = "includeAttachments")]
    #[cfg_attr(not(feature = "sandstorm"), allow(dead_code))]
    include_attachments: Option<String>,
    #[serde(rename = "startFromBeginning")]
    #[cfg_attr(not(feature = "sandstorm"), allow(dead_code))]
    start_from_beginning: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct MessageParams {
    #[cfg_attr(not(feature = "sandstorm"), allow(dead_code))]
    key: Option<String>,
    #[cfg_attr(not(feature = "sandstorm"), allow(dead_code))]
    sequence: Option<u64>,
}

#[derive(Debug, Deserialize)]
pub struct IngestRequest {
    message: MailMessage,
}

pub fn router(context: Arc<AppContext>) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/messages", get(message_view))
        .route("/api/search", get(search_json))
        .route("/api/messages", post(ingest_json))
        .route("/api/powerbox/claim", post(claim_powerbox))
        .route("/healthz", get(healthz))
        .with_state(context)
}

async fn index(
    State(context): State<Arc<AppContext>>,
    Query(params): Query<SearchParams>,
) -> Response {
    let query = params.q.unwrap_or_default();
    let powerbox_error = params.powerbox_error.unwrap_or_default();
    let fuzzy = params.fuzzy.as_deref() == Some("1") || params.fuzzy.as_deref() == Some("on");
    let limit = normalized_limit(params.limit);
    let sort = SortColumn::from_query(params.sort.as_deref());
    let sort_dir = SortDir::from_query(params.dir.as_deref()).unwrap_or_else(|| sort.default_dir());
    let results = if query.trim().is_empty() {
        None
    } else {
        Some(context.index.search(query.trim(), fuzzy, limit))
    };
    Html(render_index(
        &context,
        &query,
        fuzzy,
        limit,
        sort,
        sort_dir,
        results,
        &powerbox_error,
    ))
    .into_response()
}

async fn message_view(
    State(context): State<Arc<AppContext>>,
    Query(params): Query<MessageParams>,
) -> Response {
    #[cfg(feature = "sandstorm")]
    {
        let result =
            crate::sandstorm::fetch_stored_message(context, params.key, params.sequence).await;
        return Html(render_message_page(result)).into_response();
    }

    #[cfg(not(feature = "sandstorm"))]
    {
        let _ = (context, params);
        Html(render_message_page(Err(anyhow::anyhow!(
            "built without sandstorm feature"
        ))))
        .into_response()
    }
}

async fn search_json(
    State(context): State<Arc<AppContext>>,
    Query(params): Query<SearchParams>,
) -> Result<Json<SearchResponse>, AppError> {
    let query = params.q.unwrap_or_default();
    let fuzzy = params.fuzzy.as_deref() == Some("1") || params.fuzzy.as_deref() == Some("true");
    Ok(Json(context.index.search(
        query.trim(),
        fuzzy,
        normalized_limit(params.limit),
    )?))
}

async fn ingest_json(
    State(context): State<Arc<AppContext>>,
    Json(input): Json<IngestRequest>,
) -> Result<Json<serde_json::Value>, AppError> {
    context.index.add_message(&input.message)?;
    Ok(Json(json!({ "ok": true, "stats": context.index.stats() })))
}

async fn claim_powerbox(
    State(context): State<Arc<AppContext>>,
    headers: HeaderMap,
    Form(form): Form<ClaimForm>,
) -> Result<Redirect, AppError> {
    #[cfg(feature = "sandstorm")]
    {
        let session_id = headers
            .get("x-sandstorm-session-id")
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| anyhow::anyhow!("missing X-Sandstorm-Session-Id"))?;
        let include_attachments = form.include_attachments.as_deref() == Some("1");
        let subscription_start = if form.start_from_beginning.as_deref() == Some("1") {
            SubscriptionStartPreference::FromBeginning
        } else {
            SubscriptionStartPreference::FromNow
        };
        return match crate::sandstorm::claim_and_subscribe(
            context.clone(),
            session_id,
            &form.feed_token,
            Some(&form.store_token),
            include_attachments,
            subscription_start,
        )
        .await
        {
            Ok(()) => Ok(Redirect::to("/?connected=1")),
            Err(error) => {
                if let Ok(mut state) = context.state.load() {
                    state.last_error = Some(format!("{error:#}"));
                    let _ = context.state.save(&state);
                }
                Ok(Redirect::to("/"))
            }
        };
    }

    #[cfg(not(feature = "sandstorm"))]
    {
        let _ = (context, headers, form);
        Err(anyhow::anyhow!("built without sandstorm feature").into())
    }
}

async fn healthz(State(context): State<Arc<AppContext>>) -> Json<serde_json::Value> {
    Json(json!({ "ok": true, "stats": context.index.stats() }))
}

fn render_index(
    context: &AppContext,
    query: &str,
    fuzzy: bool,
    limit: usize,
    sort: SortColumn,
    sort_dir: SortDir,
    results: Option<anyhow::Result<SearchResponse>>,
    powerbox_error: &str,
) -> String {
    let stats = context.index.stats();
    let state = context.state.load().unwrap_or_default();
    let connected = context.subscription_active.load(Ordering::SeqCst);
    let has_prior_subscription = state.feed_token.is_some()
        || state.receiver_handle_token.is_some()
        || state.subscribed_at_unix.is_some();
    let status = if connected {
        "Connected"
    } else if has_prior_subscription {
        "Reconnect needed"
    } else {
        "Not connected"
    };
    let connection_notice = if connected {
        r#"<div class="notice success">Mail Bridge is connected. New matching messages will be indexed automatically.</div>"#
    } else if has_prior_subscription {
        r#"<div class="notice warning">Mail Bridge was connected before, but the receiver is not active in this process. Reconnect Mail Bridge to resume indexing.</div>"#
    } else {
        ""
    };
    let powerbox_error = powerbox_error.trim();
    let error_notice = if !powerbox_error.is_empty() {
        format!(
            r#"<div class="notice error">{}</div>"#,
            escape(powerbox_error)
        )
    } else {
        state
            .last_error
            .as_deref()
            .map(|error| format!(r#"<div class="notice error">{}</div>"#, escape(error)))
            .unwrap_or_default()
    };
    let connect_label = if connected || has_prior_subscription {
        "Reconnect Mail Bridge"
    } else {
        "Connect Mail Bridge"
    };
    let include_attachments_checked = if state.include_attachments {
        "checked"
    } else {
        ""
    };
    let attachment_label = attachment_subscription_label();
    let start_from_beginning_checked =
        if state.subscription_start == SubscriptionStartPreference::FromBeginning {
            "checked"
        } else {
            ""
        };

    let result_html = match results {
        None => String::new(),
        Some(Ok(mut response)) => {
            sort_hits(&mut response.hits, sort, sort_dir);
            let from_header = sort_header(
                SortColumn::From,
                "From",
                sort,
                sort_dir,
                query,
                fuzzy,
                limit,
            );
            let subject_header = sort_header(
                SortColumn::Subject,
                "Subject",
                sort,
                sort_dir,
                query,
                fuzzy,
                limit,
            );
            let date_header = sort_header(
                SortColumn::Date,
                "Date",
                sort,
                sort_dir,
                query,
                fuzzy,
                limit,
            );
            let score_header = sort_header(
                SortColumn::Score,
                "Score",
                sort,
                sort_dir,
                query,
                fuzzy,
                limit,
            );
            let rows = response
                .hits
                .iter()
                .map(|hit| {
                    let date_fallback = format_date_utc(hit.date_ns);
                    let datetime = format_datetime_utc(hit.date_ns);
                    let subject = escape(&hit.subject);
                    let subject = message_href(hit).map_or(subject.clone(), |href| {
                        format!(r#"<a class="message-link" href="{}">{}</a>"#, href, subject)
                    });
                    format!(
                        concat!(
                            "<tr>",
                            "<td class=\"from-cell\">{}</td>",
                            "<td class=\"subject-cell\">{}</td>",
                            "<td class=\"date-cell\"><time datetime=\"{}\" data-ns=\"{}\">{}</time></td>",
                            "<td class=\"score-cell\">{:.2}</td>",
                            "</tr>"
                        ),
                        escape(&hit.from),
                        subject,
                        escape(&datetime),
                        hit.date_ns,
                        escape(&date_fallback),
                        hit.score,
                    )
                })
                .collect::<String>();
            let shown = response.hits.len();
            let show_more_html = show_more_link(&response, query, fuzzy, limit, sort, sort_dir);
            format!(
                concat!(
                    "<section class=\"results\">",
                    "<h2>Showing {} of {} results</h2>",
                    "<div class=\"table-wrap\">",
                    "<table>",
                    "<thead><tr><th scope=\"col\">{}</th><th scope=\"col\">{}</th><th scope=\"col\">{}</th><th scope=\"col\">{}</th></tr></thead>",
                    "<tbody>{}</tbody>",
                    "</table>",
                    "</div>",
                    "{}",
                    "</section>"
                ),
                shown,
                response.count,
                from_header,
                subject_header,
                date_header,
                score_header,
                rows,
                show_more_html,
            )
        }
        Some(Err(error)) => format!("<p class=\"error\">{}</p>", escape(&error.to_string())),
    };

    format!(
        r#"<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Mail Search</title>
  <style>
    :root {{
      color-scheme: light dark;
      font-family: Inter, ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
      background: Canvas;
      color: CanvasText;
    }}
    body {{ margin: 0; }}
    main {{
      max-width: none;
      margin: 0 auto;
      padding: 24px;
    }}
    header {{
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 16px;
      margin-bottom: 20px;
    }}
    h1 {{
      margin: 0;
      font-size: 24px;
      font-weight: 650;
      letter-spacing: 0;
    }}
    .status {{
      display: flex;
      gap: 16px;
      align-items: center;
      font-size: 14px;
      color: color-mix(in srgb, CanvasText 65%, transparent);
    }}
    form.search {{
      display: grid;
      grid-template-columns: minmax(0, 1fr) auto auto;
      gap: 8px;
      margin-bottom: 18px;
    }}
    input[type="search"] {{
      width: 100%;
      min-height: 42px;
      border-radius: 6px;
      border: 1px solid color-mix(in srgb, CanvasText 24%, transparent);
      padding: 0 12px;
      font: inherit;
      background: Canvas;
      color: CanvasText;
    }}
    label.toggle, button {{
      min-height: 42px;
      border-radius: 6px;
      border: 1px solid color-mix(in srgb, CanvasText 24%, transparent);
      padding: 0 12px;
      background: Canvas;
      color: CanvasText;
      font: inherit;
      display: inline-flex;
      align-items: center;
      justify-content: center;
      gap: 8px;
    }}
    button {{ cursor: pointer; }}
    .toolbar {{
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
      margin-bottom: 20px;
      border-bottom: 1px solid color-mix(in srgb, CanvasText 12%, transparent);
      padding-bottom: 16px;
    }}
    .powerbox {{
      display: inline-flex;
      align-items: center;
      gap: 8px;
      flex-wrap: wrap;
    }}
    .results h2 {{
      font-size: 13px;
      text-transform: uppercase;
      letter-spacing: 0;
      color: color-mix(in srgb, CanvasText 58%, transparent);
    }}
    .table-wrap {{
      width: 100%;
      overflow: auto;
      border-bottom: 1px solid color-mix(in srgb, CanvasText 12%, transparent);
    }}
    .result-actions {{
      display: flex;
      justify-content: center;
      padding: 18px 0 4px;
    }}
    .show-more {{
      min-height: 38px;
      border-radius: 6px;
      border: 1px solid color-mix(in srgb, CanvasText 24%, transparent);
      padding: 8px 12px;
      color: CanvasText;
      text-decoration: none;
      display: inline-flex;
      align-items: center;
      justify-content: center;
    }}
    .show-more:hover {{ text-decoration: underline; }}
    table {{
      width: 100%;
      min-width: 760px;
      border-collapse: separate;
      border-spacing: 0;
      table-layout: fixed;
    }}
    th {{
      position: sticky;
      top: 0;
      z-index: 1;
      text-align: left;
      padding: 10px 12px;
      border-top: 1px solid color-mix(in srgb, CanvasText 12%, transparent);
      border-bottom: 1px solid color-mix(in srgb, CanvasText 16%, transparent);
      background: Canvas;
      color: color-mix(in srgb, CanvasText 62%, transparent);
      font-size: 12px;
      font-weight: 650;
      text-transform: uppercase;
      letter-spacing: 0;
    }}
    td {{
      padding: 12px;
      border-bottom: 1px solid color-mix(in srgb, CanvasText 10%, transparent);
      vertical-align: top;
      overflow-wrap: anywhere;
    }}
    th:nth-child(1), .from-cell {{ width: 28%; }}
    th:nth-child(2), .subject-cell {{ width: auto; }}
    th:nth-child(3), .date-cell {{ width: 180px; }}
    th:nth-child(4), .score-cell {{ width: 96px; }}
    th a {{
      color: inherit;
      display: inline-flex;
      align-items: center;
      gap: 4px;
      text-decoration: none;
    }}
    th a:hover {{ text-decoration: underline; }}
    .message-link {{
      color: inherit;
      text-decoration: none;
    }}
    .message-link:hover {{ text-decoration: underline; }}
    .sort-mark {{
      color: color-mix(in srgb, CanvasText 48%, transparent);
      min-width: 1ch;
    }}
    .subject-cell {{ font-weight: 650; }}
    .date-cell, .score-cell {{
      color: color-mix(in srgb, CanvasText 64%, transparent);
      font-size: 13px;
      white-space: nowrap;
    }}
    .score-cell {{ text-align: right; }}
    .meta {{ font-size: 13px; color: color-mix(in srgb, CanvasText 58%, transparent); }}
    p {{ margin: 8px 0 0; max-width: 80ch; color: color-mix(in srgb, CanvasText 78%, transparent); }}
    .error {{ color: #b42318; }}
    .notice {{
      margin: 0 0 14px;
      padding: 10px 12px;
      border-radius: 6px;
      font-size: 14px;
      border: 1px solid color-mix(in srgb, CanvasText 16%, transparent);
    }}
    .notice.success {{
      color: #05603a;
      background: color-mix(in srgb, #12b76a 12%, Canvas);
      border-color: color-mix(in srgb, #12b76a 28%, transparent);
    }}
    .notice.error {{
      color: #b42318;
      background: color-mix(in srgb, #f04438 10%, Canvas);
      border-color: color-mix(in srgb, #f04438 28%, transparent);
    }}
    .notice.warning {{
      color: #93370d;
      background: color-mix(in srgb, #f79009 11%, Canvas);
      border-color: color-mix(in srgb, #f79009 30%, transparent);
    }}
    @media (max-width: 720px) {{
      main {{ padding: 16px; }}
      header, .toolbar {{ align-items: stretch; flex-direction: column; }}
      form.search {{ grid-template-columns: 1fr; }}
      label.toggle, button {{ width: 100%; }}
      table {{ min-width: 680px; }}
      th:nth-child(1), .from-cell {{ width: 220px; }}
      th:nth-child(3), .date-cell {{ width: 150px; }}
      th:nth-child(4), .score-cell {{ width: 82px; }}
    }}
  </style>
</head>
<body>
  <main>
    <header>
      <h1>Mail Search</h1>
      <div class="status"><span>{status}</span><span>{docs} messages</span><span>{pending} pending</span></div>
    </header>
    {connection_notice}
    {error_notice}
    <form class="search" method="get" action="/">
      <input type="search" name="q" value="{query}" autofocus>
      <label class="toggle"><input type="checkbox" name="fuzzy" value="1" {checked}> Fuzzy</label>
      <button type="submit">Search</button>
    </form>
    <div class="toolbar">
      <div></div>
      <form class="powerbox" id="powerboxForm" method="post" action="/api/powerbox/claim">
        <input type="hidden" name="feedToken" id="feedPowerboxToken">
        <input type="hidden" name="storeToken" id="storePowerboxToken">
        <label class="toggle"><input type="checkbox" name="startFromBeginning" value="1" {start_from_beginning_checked}> Index existing mail</label>
        <label class="toggle"><input type="checkbox" name="includeAttachments" value="1" {include_attachments_checked}> {attachment_label}</label>
        <button type="button" id="connectButton">{connect_label}</button>
      </form>
    </div>
    {result_html}
  </main>
  <script>
    const feedDescriptor = "EAZQAQEAABEBF1EEAQH_HR695VtMy-oAAAA";
    const storeDescriptor = "EAZQAQEAABEBF1EEAQH_KFuVHF-f9JwAAAA";
    const form = document.getElementById("powerboxForm");
    const feedToken = document.getElementById("feedPowerboxToken");
    const storeToken = document.getElementById("storePowerboxToken");
    const button = document.getElementById("connectButton");
    function requestCapability(descriptor, label) {{
      return new Promise((resolve, reject) => {{
        const rpcId = `mail-search-${{Date.now()}}-${{Math.random().toString(16).slice(2)}}`;
        const listener = (event) => {{
          if (!event.data || event.data.rpcId !== rpcId) return;
          window.removeEventListener("message", listener);
          if (event.data.error) {{
            reject(event.data.error);
            return;
          }}
          resolve(event.data.token);
        }};
        window.addEventListener("message", listener);
        window.parent.postMessage({{
          powerboxRequest: {{
            rpcId,
            query: [descriptor],
            saveLabel: {{ defaultText: label }},
          }},
        }}, "*");
      }});
    }}
    button.addEventListener("click", async () => {{
      button.disabled = true;
      try {{
        feedToken.value = await requestCapability(feedDescriptor, "Mail Search source feed");
        storeToken.value = await requestCapability(storeDescriptor, "Mail Search message store");
        form.submit();
      }} catch (error) {{
        button.disabled = false;
        window.location = `/?powerboxError=${{encodeURIComponent(error)}}`;
      }}
    }});
    document.querySelectorAll("time[data-ns]").forEach((node) => {{
      const value = Number(node.dataset.ns);
      if (!Number.isFinite(value)) return;
      const date = new Date(Math.trunc(value / 1000000));
      node.dateTime = date.toISOString();
      node.textContent = date.toLocaleString(undefined, {{
        year: "numeric",
        month: "short",
        day: "numeric",
        hour: "numeric",
        minute: "2-digit",
      }});
    }});
  </script>
</body>
</html>"#,
        query = escape(query),
        checked = if fuzzy { "checked" } else { "" },
        docs = stats.committed_docs,
        pending = stats.pending_docs,
        connection_notice = connection_notice,
        error_notice = error_notice,
        connect_label = connect_label,
        include_attachments_checked = include_attachments_checked,
        start_from_beginning_checked = start_from_beginning_checked,
        attachment_label = attachment_label,
    )
}

fn render_message_page(result: anyhow::Result<StoredMailMessage>) -> String {
    let content = match result {
        Ok(stored) => render_stored_message(&stored),
        Err(error) => format!(
            r#"<div class="notice error">{}</div>"#,
            escape(&format!("{error:#}"))
        ),
    };

    format!(
        r#"<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Mail Search</title>
  <style>
    :root {{
      color-scheme: light dark;
      font-family: Inter, ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
      background: Canvas;
      color: CanvasText;
    }}
    body {{ margin: 0; }}
    main {{
      max-width: 1180px;
      margin: 0 auto;
      padding: 24px;
    }}
    header {{
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 16px;
      margin-bottom: 18px;
    }}
    h1 {{
      margin: 0;
      font-size: 22px;
      font-weight: 650;
      letter-spacing: 0;
      overflow-wrap: anywhere;
    }}
    a {{
      color: CanvasText;
      text-decoration: none;
    }}
    a:hover {{ text-decoration: underline; }}
    .metadata {{
      display: grid;
      grid-template-columns: max-content minmax(0, 1fr);
      gap: 8px 14px;
      padding: 14px 0 18px;
      border-top: 1px solid color-mix(in srgb, CanvasText 12%, transparent);
      border-bottom: 1px solid color-mix(in srgb, CanvasText 12%, transparent);
      margin-bottom: 20px;
      font-size: 14px;
    }}
    .metadata dt {{
      margin: 0;
      color: color-mix(in srgb, CanvasText 58%, transparent);
      font-weight: 650;
    }}
    .metadata dd {{
      margin: 0;
      overflow-wrap: anywhere;
    }}
    .body-section {{
      margin: 22px 0;
    }}
    .body-section h2 {{
      margin: 0 0 10px;
      font-size: 13px;
      text-transform: uppercase;
      color: color-mix(in srgb, CanvasText 58%, transparent);
      letter-spacing: 0;
    }}
    pre {{
      margin: 0;
      white-space: pre-wrap;
      overflow-wrap: anywhere;
      font: 14px/1.5 ui-monospace, SFMono-Regular, Menlo, Consolas, "Liberation Mono", monospace;
    }}
    iframe {{
      width: 100%;
      min-height: 640px;
      border: 1px solid color-mix(in srgb, CanvasText 16%, transparent);
      background: white;
    }}
    .attachments {{
      width: 100%;
      border-collapse: collapse;
      table-layout: fixed;
      font-size: 14px;
    }}
    .attachments th, .attachments td {{
      text-align: left;
      padding: 9px 8px;
      border-bottom: 1px solid color-mix(in srgb, CanvasText 10%, transparent);
      overflow-wrap: anywhere;
      vertical-align: top;
    }}
    .attachments th {{
      color: color-mix(in srgb, CanvasText 58%, transparent);
      font-size: 12px;
      text-transform: uppercase;
      letter-spacing: 0;
    }}
    .notice {{
      margin: 0 0 14px;
      padding: 10px 12px;
      border-radius: 6px;
      font-size: 14px;
      border: 1px solid color-mix(in srgb, CanvasText 16%, transparent);
    }}
    .notice.error {{
      color: #b42318;
      background: color-mix(in srgb, #f04438 10%, Canvas);
      border-color: color-mix(in srgb, #f04438 28%, transparent);
    }}
    @media (max-width: 720px) {{
      main {{ padding: 16px; }}
      header {{ align-items: stretch; flex-direction: column; }}
      .metadata {{ grid-template-columns: 1fr; }}
      iframe {{ min-height: 520px; }}
    }}
  </style>
</head>
<body>
  <main>
    <header>
      <h1>Mail Search</h1>
      <a href="/">Search</a>
    </header>
    {content}
  </main>
</body>
</html>"#,
    )
}

fn render_stored_message(stored: &StoredMailMessage) -> String {
    let message = &stored.message;
    let subject = if message.subject.trim().is_empty() {
        "(no subject)"
    } else {
        message.subject.trim()
    };
    let date = format_date_utc(message.date_ns);
    let html_body = if message.html.trim().is_empty() {
        String::new()
    } else {
        format!(
            r#"<section class="body-section"><h2>HTML</h2><iframe sandbox="" referrerpolicy="no-referrer" srcdoc="{}"></iframe></section>"#,
            escape(&safe_email_srcdoc(&message.html))
        )
    };
    let text_body = if message.text.trim().is_empty() {
        String::new()
    } else {
        format!(
            r#"<section class="body-section"><h2>Text</h2><pre>{}</pre></section>"#,
            escape(&message.text)
        )
    };
    let attachments = render_attachment_table(&stored.attachments);

    format!(
        concat!(
            "<h1>{}</h1>",
            "<dl class=\"metadata\">",
            "<dt>From</dt><dd>{}</dd>",
            "<dt>To</dt><dd>{}</dd>",
            "<dt>Cc</dt><dd>{}</dd>",
            "<dt>Date</dt><dd>{}</dd>",
            "<dt>Message key</dt><dd>{}</dd>",
            "</dl>",
            "{}{}{}"
        ),
        escape(subject),
        escape(&message.from),
        escape(&message.to.join(", ")),
        escape(&message.cc.join(", ")),
        escape(&date),
        escape(&message.message_key),
        text_body,
        html_body,
        attachments,
    )
}

fn render_attachment_table(attachments: &[AttachmentMetadata]) -> String {
    if attachments.is_empty() {
        return String::new();
    }

    let rows = attachments
        .iter()
        .map(|attachment| {
            let filename = if attachment.filename.trim().is_empty() {
                format!("attachment {}", attachment.index + 1)
            } else {
                attachment.filename.clone()
            };
            format!(
                concat!(
                    "<tr>",
                    "<td>{}</td>",
                    "<td>{}</td>",
                    "<td>{}</td>",
                    "<td>{}</td>",
                    "</tr>"
                ),
                escape(&filename),
                escape(&attachment.content_type),
                escape(&format_bytes(attachment.size)),
                escape(&attachment.checksum),
            )
        })
        .collect::<String>();

    format!(
        concat!(
            "<section class=\"body-section\">",
            "<h2>Attachments</h2>",
            "<table class=\"attachments\">",
            "<thead><tr><th>Name</th><th>Type</th><th>Size</th><th>Checksum</th></tr></thead>",
            "<tbody>{}</tbody>",
            "</table>",
            "</section>"
        ),
        rows
    )
}

fn safe_email_srcdoc(html: &str) -> String {
    format!(
        concat!(
            "<!doctype html><html><head><meta charset=\"utf-8\">",
            "<meta http-equiv=\"Content-Security-Policy\" content=\"default-src 'none'; img-src data: cid:; style-src 'unsafe-inline'; font-src data:; base-uri 'none'; form-action 'none'\">",
            "<base target=\"_blank\">",
            "<style>body{{margin:12px;font:14px/1.45 system-ui,sans-serif;color:#111;background:#fff;overflow-wrap:anywhere;}} img{{max-width:100%;height:auto;}}</style>",
            "</head><body>{}</body></html>"
        ),
        html
    )
}

fn format_bytes(size: u64) -> String {
    const UNITS: &[&str] = &["B", "KB", "MB", "GB"];
    let mut value = size as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit + 1 < UNITS.len() {
        value /= 1024.0;
        unit += 1;
    }

    if unit == 0 {
        format!("{size} {}", UNITS[unit])
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}

fn format_date_utc(date_ns: i64) -> String {
    if date_ns <= 0 {
        return String::new();
    }

    let seconds = date_ns / 1_000_000_000;
    let days = seconds.div_euclid(86_400);
    let seconds_of_day = seconds.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    let hour = seconds_of_day / 3_600;
    let minute = (seconds_of_day % 3_600) / 60;

    format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02} UTC")
}

fn format_datetime_utc(date_ns: i64) -> String {
    if date_ns <= 0 {
        return String::new();
    }

    let seconds = date_ns / 1_000_000_000;
    let days = seconds.div_euclid(86_400);
    let seconds_of_day = seconds.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    let hour = seconds_of_day / 3_600;
    let minute = (seconds_of_day % 3_600) / 60;
    let second = seconds_of_day % 60;

    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
}

fn civil_from_days(days_since_epoch: i64) -> (i64, u32, u32) {
    let z = days_since_epoch + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 }.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096).div_euclid(365);
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2).div_euclid(153);
    let day = doy - (153 * mp + 2).div_euclid(5) + 1;
    let month = mp + if mp < 10 { 3 } else { -9 };
    let year = year + if month <= 2 { 1 } else { 0 };

    (year, month as u32, day as u32)
}

fn attachment_subscription_label() -> &'static str {
    #[cfg(feature = "attachment-extraction")]
    {
        "Index attachments"
    }

    #[cfg(not(feature = "attachment-extraction"))]
    {
        "Index text attachments"
    }
}

fn normalized_limit(limit: Option<usize>) -> usize {
    limit
        .unwrap_or(DEFAULT_SEARCH_LIMIT)
        .clamp(1, MAX_INTERACTIVE_RESULTS)
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum SortColumn {
    Score,
    From,
    Subject,
    Date,
}

impl SortColumn {
    fn from_query(value: Option<&str>) -> Self {
        match value {
            Some("from") => Self::From,
            Some("subject") => Self::Subject,
            Some("date") => Self::Date,
            Some("score") | _ => Self::Score,
        }
    }

    fn as_query(self) -> &'static str {
        match self {
            Self::Score => "score",
            Self::From => "from",
            Self::Subject => "subject",
            Self::Date => "date",
        }
    }

    fn default_dir(self) -> SortDir {
        match self {
            Self::Score | Self::Date => SortDir::Desc,
            Self::From | Self::Subject => SortDir::Asc,
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum SortDir {
    Asc,
    Desc,
}

impl SortDir {
    fn from_query(value: Option<&str>) -> Option<Self> {
        match value {
            Some("asc") => Some(Self::Asc),
            Some("desc") => Some(Self::Desc),
            _ => None,
        }
    }

    fn as_query(self) -> &'static str {
        match self {
            Self::Asc => "asc",
            Self::Desc => "desc",
        }
    }

    fn toggled(self) -> Self {
        match self {
            Self::Asc => Self::Desc,
            Self::Desc => Self::Asc,
        }
    }
}

fn sort_hits(hits: &mut [SearchHit], column: SortColumn, dir: SortDir) {
    hits.sort_by(|left, right| {
        let ordering = match column {
            SortColumn::Score => left
                .score
                .partial_cmp(&right.score)
                .unwrap_or(CmpOrdering::Equal),
            SortColumn::From => compare_text(&left.from, &right.from),
            SortColumn::Subject => compare_text(&left.subject, &right.subject),
            SortColumn::Date => left.date_ns.cmp(&right.date_ns),
        };

        match dir {
            SortDir::Asc => ordering,
            SortDir::Desc => ordering.reverse(),
        }
    });
}

fn compare_text(left: &str, right: &str) -> CmpOrdering {
    left.to_ascii_lowercase().cmp(&right.to_ascii_lowercase())
}

fn sort_header(
    column: SortColumn,
    label: &str,
    active_column: SortColumn,
    active_dir: SortDir,
    query: &str,
    fuzzy: bool,
    limit: usize,
) -> String {
    let active = column == active_column;
    let next_dir = if active {
        active_dir.toggled()
    } else {
        column.default_dir()
    };
    let marker = if active {
        match active_dir {
            SortDir::Asc => "↑",
            SortDir::Desc => "↓",
        }
    } else {
        ""
    };

    format!(
        r#"<a href="{}">{label}<span class="sort-mark" aria-hidden="true">{}</span></a>"#,
        sort_href(column, next_dir, query, fuzzy, limit),
        escape(marker),
    )
}

fn sort_href(column: SortColumn, dir: SortDir, query: &str, fuzzy: bool, limit: usize) -> String {
    search_href(query, fuzzy, column, dir, limit)
}

fn message_href(hit: &SearchHit) -> Option<String> {
    if !hit.message_key.trim().is_empty() {
        let mut href = format!("/messages?key={}", url_encode(&hit.message_key));
        if hit.sequence > 0 {
            href.push_str(&format!("&sequence={}", hit.sequence));
        }
        return Some(href);
    }

    (hit.sequence > 0).then(|| format!("/messages?sequence={}", hit.sequence))
}

fn show_more_link(
    response: &SearchResponse,
    query: &str,
    fuzzy: bool,
    limit: usize,
    sort: SortColumn,
    dir: SortDir,
) -> String {
    if response.hits.len() >= response.count || limit >= MAX_INTERACTIVE_RESULTS {
        return String::new();
    }

    let next_limit = (limit + SEARCH_LIMIT_STEP)
        .min(response.count)
        .min(MAX_INTERACTIVE_RESULTS);
    let additional = next_limit.saturating_sub(response.hits.len());
    if additional == 0 {
        return String::new();
    }

    format!(
        r#"<div class="result-actions"><a class="show-more" href="{}">Show {} more</a></div>"#,
        search_href(query, fuzzy, sort, dir, next_limit),
        additional,
    )
}

fn search_href(query: &str, fuzzy: bool, column: SortColumn, dir: SortDir, limit: usize) -> String {
    let mut href = format!(
        "/?q={}&sort={}&dir={}&limit={}",
        url_encode(query),
        column.as_query(),
        dir.as_query(),
        limit
    );
    if fuzzy {
        href.push_str("&fuzzy=1");
    }
    href
}

fn url_encode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

fn escape(input: &str) -> String {
    input
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

#[derive(Debug)]
pub struct AppError(anyhow::Error);

impl<E> From<E> for AppError
where
    E: Into<anyhow::Error>,
{
    fn from(value: E) -> Self {
        Self(value.into())
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("{:#}", self.0) })),
        )
            .into_response()
    }
}

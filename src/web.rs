use crate::{
    AppContext,
    models::{MailMessage, SearchResponse},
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
use std::sync::{Arc, atomic::Ordering};

#[derive(Debug, Deserialize)]
pub struct SearchParams {
    q: Option<String>,
    fuzzy: Option<String>,
    limit: Option<usize>,
    #[serde(rename = "powerboxError")]
    powerbox_error: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct ClaimForm {
    #[cfg_attr(not(feature = "sandstorm"), allow(dead_code))]
    token: String,
}

#[derive(Debug, Deserialize)]
pub struct IngestRequest {
    message: MailMessage,
}

pub fn router(context: Arc<AppContext>) -> Router {
    Router::new()
        .route("/", get(index))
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
    let results = if query.trim().is_empty() {
        None
    } else {
        Some(
            context
                .index
                .search(query.trim(), fuzzy, params.limit.unwrap_or(25).min(100)),
        )
    };
    Html(render_index(
        &context,
        &query,
        fuzzy,
        results,
        &powerbox_error,
    ))
    .into_response()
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
        params.limit.unwrap_or(25).min(100),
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
        return match crate::sandstorm::claim_and_subscribe(context.clone(), session_id, &form.token)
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

    let result_html = match results {
        None => String::new(),
        Some(Ok(response)) => {
            let rows = response
                .hits
                .iter()
                .map(|hit| {
                    format!(
                        "<li><div class=\"subject\">{}</div><div class=\"meta\">{} - score {:.2}</div><p>{}</p></li>",
                        escape(&hit.subject),
                        escape(&hit.from),
                        hit.score,
                        escape(&hit.snippet),
                    )
                })
                .collect::<String>();
            format!(
                "<section class=\"results\"><h2>{} results</h2><ol>{}</ol></section>",
                response.count, rows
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
      max-width: 1120px;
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
    }}
    .results h2 {{
      font-size: 13px;
      text-transform: uppercase;
      letter-spacing: 0;
      color: color-mix(in srgb, CanvasText 58%, transparent);
    }}
    ol {{
      list-style: none;
      margin: 0;
      padding: 0;
    }}
    li {{
      padding: 14px 0;
      border-bottom: 1px solid color-mix(in srgb, CanvasText 12%, transparent);
    }}
    .subject {{ font-weight: 650; margin-bottom: 4px; overflow-wrap: anywhere; }}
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
        <input type="hidden" name="token" id="powerboxToken">
        <button type="button" id="connectButton">{connect_label}</button>
      </form>
    </div>
    {result_html}
  </main>
  <script>
    const descriptor = "EAZQAQEAABEBF1EEAQH_HR695VtMy-oAAAA";
    const form = document.getElementById("powerboxForm");
    const token = document.getElementById("powerboxToken");
    const button = document.getElementById("connectButton");
    button.addEventListener("click", () => {{
      const rpcId = `mail-search-${{Date.now()}}-${{Math.random().toString(16).slice(2)}}`;
      const listener = (event) => {{
        if (!event.data || event.data.rpcId !== rpcId) return;
        window.removeEventListener("message", listener);
        if (event.data.error) {{
          window.location = `/?powerboxError=${{encodeURIComponent(event.data.error)}}`;
          return;
        }}
        token.value = event.data.token;
        form.submit();
      }};
      window.addEventListener("message", listener);
      window.parent.postMessage({{
        powerboxRequest: {{
          rpcId,
          query: [descriptor],
          saveLabel: {{ defaultText: "Mail Search source" }},
        }},
      }}, "*");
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
    )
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

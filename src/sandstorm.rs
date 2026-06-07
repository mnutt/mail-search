use crate::{
    AppContext, email_capnp, grain_capnp, mail_feed_capnp, models::MailMessage,
    sandstorm_http_bridge_capnp,
};
use anyhow::{Context, Result};
use futures::AsyncReadExt;
#[cfg(feature = "attachment-extraction")]
use std::io::Read;
use std::{
    borrow::Cow,
    path::PathBuf,
    rc::Rc,
    sync::{Arc, atomic::Ordering},
    thread,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::{net::UnixStream, runtime, task::LocalSet};
use tokio_util::compat::TokioAsyncReadCompatExt;

type BridgeClient = sandstorm_http_bridge_capnp::sandstorm_http_bridge::Client;
type SandstormApiClient = grain_capnp::sandstorm_api::Client<capnp::any_pointer::Owned>;

const RECEIVER_OBJECT_ID: &str = "mail-search:receiver";
const MAX_INDEXED_ATTACHMENTS_PER_MESSAGE: u32 = 16;
const MAX_ATTACHMENT_BYTES_INDEXED: usize = 256 * 1024;
#[cfg(feature = "attachment-extraction")]
const MAX_ATTACHMENT_BYTES_EXTRACTED: usize = 2 * 1024 * 1024;
const MAX_ATTACHMENT_TEXT_BYTES_PER_MESSAGE: usize = 1024 * 1024;

enum SubscriptionRequest {
    Claim {
        session_id: String,
        request_token: String,
    },
    Restore {
        feed_token: Vec<u8>,
    },
}

pub async fn start_app_hooks(context: Arc<AppContext>) -> Result<()> {
    let (tx, rx) = tokio::sync::oneshot::channel::<std::result::Result<(), String>>();
    let socket = context.sandstorm_api_socket.clone();

    thread::Builder::new()
        .name("mail-search-sandstorm-app-hooks".to_string())
        .spawn(move || {
            run_app_hooks_thread(context, socket, tx);
        })
        .context("start Sandstorm AppHooks thread")?;

    rx.await
        .context("Sandstorm AppHooks thread exited before reporting status")?
        .map_err(anyhow::Error::msg)
}

pub async fn claim_and_subscribe(
    context: Arc<AppContext>,
    session_id: &str,
    request_token: &str,
) -> Result<()> {
    let (tx, rx) = tokio::sync::oneshot::channel::<std::result::Result<(), String>>();
    let request = SubscriptionRequest::Claim {
        session_id: session_id.to_string(),
        request_token: request_token.to_string(),
    };
    let socket = context.sandstorm_api_socket.clone();

    thread::Builder::new()
        .name("mail-search-sandstorm-subscription".to_string())
        .spawn(move || {
            run_subscription_thread(context, socket, request, tx);
        })
        .context("start Sandstorm subscription thread")?;

    rx.await
        .context("Sandstorm subscription thread exited before reporting status")?
        .map_err(anyhow::Error::msg)
}

pub async fn restore_saved_subscription(context: Arc<AppContext>) -> Result<bool> {
    let Some(feed_token) = context.state.load()?.feed_token else {
        return Ok(false);
    };

    let (tx, rx) = tokio::sync::oneshot::channel::<std::result::Result<(), String>>();
    let socket = context.sandstorm_api_socket.clone();
    let request = SubscriptionRequest::Restore { feed_token };

    thread::Builder::new()
        .name("mail-search-sandstorm-restore".to_string())
        .spawn(move || {
            run_subscription_thread(context, socket, request, tx);
        })
        .context("start Sandstorm restore thread")?;

    rx.await
        .context("Sandstorm restore thread exited before reporting status")?
        .map_err(anyhow::Error::msg)?;
    Ok(true)
}

fn run_app_hooks_thread(
    context: Arc<AppContext>,
    socket: PathBuf,
    ready: tokio::sync::oneshot::Sender<std::result::Result<(), String>>,
) {
    let runtime = runtime::Builder::new_current_thread()
        .enable_io()
        .build()
        .context("create Sandstorm AppHooks runtime");
    let runtime = match runtime {
        Ok(runtime) => runtime,
        Err(error) => {
            let _ = ready.send(Err(error.to_string()));
            return;
        }
    };
    let local = LocalSet::new();

    local.block_on(&runtime, async move {
        match connect_bridge(context, socket).await {
            Ok(_) => {
                let _ = ready.send(Ok(()));
                futures::future::pending::<()>().await;
            }
            Err(error) => {
                let message = format!("{error:#}");
                tracing::warn!(error = %message, "Sandstorm AppHooks export failed");
                let _ = ready.send(Err(message));
            }
        }
    });
}

fn run_subscription_thread(
    context: Arc<AppContext>,
    socket: PathBuf,
    request: SubscriptionRequest,
    ready: tokio::sync::oneshot::Sender<std::result::Result<(), String>>,
) {
    let runtime = runtime::Builder::new_current_thread()
        .enable_io()
        .build()
        .context("create Sandstorm RPC runtime");
    let runtime = match runtime {
        Ok(runtime) => runtime,
        Err(error) => {
            context.subscription_active.store(false, Ordering::SeqCst);
            let _ = ready.send(Err(error.to_string()));
            return;
        }
    };
    let local = LocalSet::new();

    local.block_on(&runtime, async move {
        let result = match request {
            SubscriptionRequest::Claim {
                session_id,
                request_token,
            } => {
                connect_claim_and_subscribe(context.clone(), socket, &session_id, &request_token)
                    .await
            }
            SubscriptionRequest::Restore { feed_token } => {
                connect_restore_and_subscribe(context.clone(), socket, &feed_token).await
            }
        };

        match result {
            Ok(()) => {
                let _ = ready.send(Ok(()));
                futures::future::pending::<()>().await;
            }
            Err(error) => {
                let message = format!("{error:#}");
                tracing::warn!(error = %message, "Mail Bridge subscription failed");
                context.subscription_active.store(false, Ordering::SeqCst);
                if let Ok(mut state) = context.state.load() {
                    state.last_error = Some(message.clone());
                    let _ = context.state.save(&state);
                }
                let _ = ready.send(Err(message));
            }
        }
    });
}

async fn connect_claim_and_subscribe(
    context: Arc<AppContext>,
    socket: PathBuf,
    session_id: &str,
    request_token: &str,
) -> Result<()> {
    let bridge = connect_bridge(context.clone(), socket).await?;
    let api = get_sandstorm_api(&bridge).await?;
    let session = get_session_context(&bridge, session_id).await?;
    let feed = claim_mail_feed(&session, request_token).await?;

    let feed_token = save_capability(&api, "Mail Search source feed", feed.clone().client.hook)
        .await
        .ok();

    add_receiver(context, &api, feed, feed_token).await?;
    tracing::info!("Mail Bridge feed subscription is active");
    Ok(())
}

async fn connect_restore_and_subscribe(
    context: Arc<AppContext>,
    socket: PathBuf,
    feed_token: &[u8],
) -> Result<()> {
    let bridge = connect_bridge(context.clone(), socket).await?;
    let api = get_sandstorm_api(&bridge).await?;
    let feed = restore_mail_feed(&api, feed_token).await?;

    add_receiver(context, &api, feed, Some(feed_token.to_vec())).await?;
    tracing::info!("restored Mail Bridge feed subscription");
    Ok(())
}

async fn add_receiver(
    context: Arc<AppContext>,
    api: &SandstormApiClient,
    feed: mail_feed_capnp::mail_feed::Client,
    feed_token: Option<Vec<u8>>,
) -> Result<()> {
    let receiver = new_email_receiver_client(&context);
    let mut add_request = feed.add_receiver_request();
    {
        let mut params = add_request.get();
        params.set_port(receiver);
        let mut filter = params.init_filter();
        filter.set_to_contains("");
        filter.set_from_contains("");
        filter.set_subject_contains("");
        filter.set_include_attachments(true);
    }

    let add_response = add_request
        .send()
        .promise
        .await
        .context("call MailFeed.addReceiver")?;
    let handle = add_response.get()?.get_handle()?;
    let receiver_handle_token = save_capability(&api, "Mail Search receiver", handle.client.hook)
        .await
        .ok();

    let mut state = context.state.load()?;
    let previous_feed_token = state.feed_token.clone();
    let previous_receiver_handle_token = state.receiver_handle_token.clone();

    if let Some(token) = feed_token {
        if previous_feed_token.as_deref() != Some(token.as_slice()) {
            if let Some(previous_token) = previous_feed_token.as_deref() {
                if let Err(error) = drop_capability(api, previous_token).await {
                    tracing::warn!(%error, "could not drop previous MailFeed token");
                }
            }
        }
        state.feed_token = Some(token);
    }
    if let Some(token) = receiver_handle_token {
        if previous_receiver_handle_token.as_deref() != Some(token.as_slice()) {
            if let Some(previous_token) = previous_receiver_handle_token.as_deref() {
                if let Err(error) = drop_capability(api, previous_token).await {
                    tracing::warn!(%error, "could not drop previous receiver handle token");
                }
            }
        }
        state.receiver_handle_token = Some(token);
    }
    state.subscribed_at_unix = Some(now_unix_seconds());
    state.last_error = None;
    context.state.save(&state)?;
    context.subscription_active.store(true, Ordering::SeqCst);

    Ok(())
}

async fn connect_bridge(context: Arc<AppContext>, socket: PathBuf) -> Result<BridgeClient> {
    let stream = UnixStream::connect(&socket)
        .await
        .with_context(|| format!("connect {}", socket.display()))?;
    let (reader, writer) = TokioAsyncReadCompatExt::compat(stream).split();
    let network = Box::new(capnp_rpc::twoparty::VatNetwork::new(
        futures::io::BufReader::new(reader),
        futures::io::BufWriter::new(writer),
        capnp_rpc::rpc_twoparty_capnp::Side::Client,
        Default::default(),
    ));

    let hooks: sandstorm_http_bridge_capnp::app_hooks::Client<capnp::any_pointer::Owned> =
        capnp_rpc::new_client(MailSearchAppHooks {
            index: context.index.clone(),
        });
    let mut rpc_system = capnp_rpc::RpcSystem::new(network, Some(hooks.client));
    let bridge: BridgeClient = rpc_system.bootstrap(capnp_rpc::rpc_twoparty_capnp::Side::Server);
    tokio::task::spawn_local(async move {
        if let Err(error) = rpc_system.await {
            tracing::warn!(%error, "Sandstorm RPC system stopped");
        }
    });
    Ok(bridge)
}

async fn get_sandstorm_api(bridge: &BridgeClient) -> Result<SandstormApiClient> {
    let response = bridge
        .get_sandstorm_api_request()
        .send()
        .promise
        .await
        .context("get SandstormApi")?;
    Ok(response.get()?.get_api()?)
}

async fn get_session_context(
    bridge: &BridgeClient,
    session_id: &str,
) -> Result<grain_capnp::session_context::Client> {
    let mut request = bridge.get_session_context_request();
    request.get().set_id(session_id);
    let response = request
        .send()
        .promise
        .await
        .context("get Sandstorm session context")?;
    Ok(response.get()?.get_context()?)
}

async fn claim_mail_feed(
    session: &grain_capnp::session_context::Client,
    request_token: &str,
) -> Result<mail_feed_capnp::mail_feed::Client> {
    let mut request = session.claim_request_request();
    {
        let mut params = request.get();
        params.set_request_token(request_token);
        let mut required_permissions = params.init_required_permissions(1);
        required_permissions.set(0, true);
    }

    let response = request
        .send()
        .promise
        .await
        .context("claim Powerbox request")?;
    let results = response.get()?;
    results
        .get_cap()
        .get_as_capability::<mail_feed_capnp::mail_feed::Client>()
        .context("claimed capability is not MailFeed")
}

async fn restore_mail_feed(
    api: &SandstormApiClient,
    feed_token: &[u8],
) -> Result<mail_feed_capnp::mail_feed::Client> {
    let mut request = api.restore_request();
    request.get().set_token(feed_token);
    let response = request
        .send()
        .promise
        .await
        .context("restore saved MailFeed")?;
    response
        .get()?
        .get_cap()
        .get_as_capability::<mail_feed_capnp::mail_feed::Client>()
        .context("restored capability is not MailFeed")
}

async fn save_capability(
    api: &SandstormApiClient,
    label: &str,
    hook: Box<dyn capnp::private::capability::ClientHook>,
) -> Result<Vec<u8>> {
    let mut request = api.save_request();
    {
        let mut params = request.get();
        params.reborrow().init_cap().set_as_capability(hook);
        params.reborrow().init_label().set_default_text(label);
    }

    let response = request.send().promise.await.context("save capability")?;
    Ok(response.get()?.get_token()?.to_vec())
}

async fn drop_capability(api: &SandstormApiClient, token: &[u8]) -> Result<()> {
    let mut request = api.drop_request();
    request.get().set_token(token);
    request
        .send()
        .promise
        .await
        .context("drop saved capability")?;
    Ok(())
}

#[derive(Clone)]
struct EmailReceiver {
    index: crate::search::MailIndex,
}

fn new_email_receiver_client(
    context: &AppContext,
) -> mail_feed_capnp::persistent_email_send_port::Client {
    capnp_rpc::new_client(EmailReceiver {
        index: context.index.clone(),
    })
}

#[derive(Clone)]
struct MailSearchAppHooks {
    index: crate::search::MailIndex,
}

impl sandstorm_http_bridge_capnp::app_hooks::Server<capnp::any_pointer::Owned>
    for MailSearchAppHooks
{
    async fn restore(
        self: Rc<Self>,
        params: sandstorm_http_bridge_capnp::app_hooks::RestoreParams<capnp::any_pointer::Owned>,
        mut results: sandstorm_http_bridge_capnp::app_hooks::RestoreResults<
            capnp::any_pointer::Owned,
        >,
    ) -> std::result::Result<(), capnp::Error> {
        let object_id = params
            .get()?
            .get_object_id()?
            .get_as::<capnp::text::Reader<'_>>()?;
        if object_id != RECEIVER_OBJECT_ID {
            return Err(capnp::Error::failed(format!(
                "unknown Mail Search object id: {:?}",
                object_id.to_str().unwrap_or("<invalid utf-8>")
            )));
        }

        let receiver: mail_feed_capnp::persistent_email_send_port::Client =
            capnp_rpc::new_client(EmailReceiver {
                index: self.index.clone(),
            });
        results
            .get()
            .init_cap()
            .set_as_capability(receiver.client.hook);
        Ok(())
    }

    async fn drop(
        self: Rc<Self>,
        _params: sandstorm_http_bridge_capnp::app_hooks::DropParams<capnp::any_pointer::Owned>,
        _results: sandstorm_http_bridge_capnp::app_hooks::DropResults<capnp::any_pointer::Owned>,
    ) -> std::result::Result<(), capnp::Error> {
        Ok(())
    }
}

impl mail_feed_capnp::persistent_email_send_port::Server for EmailReceiver {}

impl email_capnp::email_send_port::Server for EmailReceiver {
    async fn send(
        self: Rc<Self>,
        params: email_capnp::email_send_port::SendParams,
        _results: email_capnp::email_send_port::SendResults,
    ) -> std::result::Result<(), capnp::Error> {
        let message = params.get()?.get_email()?;
        let message = mail_message_from_reader(message)
            .map_err(|error| capnp::Error::failed(error.to_string()))?;
        self.index
            .add_message(&message)
            .map_err(|error| capnp::Error::failed(error.to_string()))?;
        tracing::info!(message_id = %message.message_id, "indexed delivered mail message");
        Ok(())
    }

    async fn hint_address(
        self: Rc<Self>,
        _params: email_capnp::email_send_port::HintAddressParams,
        _results: email_capnp::email_send_port::HintAddressResults,
    ) -> std::result::Result<(), capnp::Error> {
        Ok(())
    }
}

impl grain_capnp::app_persistent::Server<capnp::any_pointer::Owned> for EmailReceiver {
    async fn save(
        self: Rc<Self>,
        _params: grain_capnp::app_persistent::SaveParams<capnp::any_pointer::Owned>,
        mut results: grain_capnp::app_persistent::SaveResults<capnp::any_pointer::Owned>,
    ) -> std::result::Result<(), capnp::Error> {
        let mut results = results.get();
        results
            .reborrow()
            .init_object_id()
            .set_as::<capnp::text::Owned>(RECEIVER_OBJECT_ID)?;
        results
            .reborrow()
            .init_label()
            .set_default_text("Mail Search receiver");
        Ok(())
    }
}

fn mail_message_from_reader(
    message: email_capnp::email_message::Reader<'_>,
) -> Result<MailMessage> {
    let message_id = text_or_empty(message.get_message_id());
    let fallback_id = format!("sandstorm-{}", message.get_date());
    let attachments = message.get_attachments()?;
    let attachment_count = attachments.len() as u32;
    let attachments_text = attachments_text_from_reader(attachments);

    Ok(MailMessage {
        message_id: if message_id.is_empty() {
            fallback_id
        } else {
            message_id
        },
        date_ns: message.get_date(),
        from: address_to_string(message.get_from()?),
        to: address_list_to_strings(message.get_to()?),
        cc: address_list_to_strings(message.get_cc()?),
        bcc: address_list_to_strings(message.get_bcc()?),
        reply_to: address_to_string(message.get_reply_to()?),
        subject: text_or_empty(message.get_subject()),
        text: text_or_empty(message.get_text()),
        html: text_or_empty(message.get_html()),
        attachments_text,
        attachment_count,
    })
}

fn attachments_text_from_reader(
    attachments: capnp::struct_list::Reader<'_, email_capnp::email_attachment::Owned>,
) -> String {
    let mut out = String::new();
    let count = attachments.len().min(MAX_INDEXED_ATTACHMENTS_PER_MESSAGE);

    for index in 0..count {
        if out.len() >= MAX_ATTACHMENT_TEXT_BYTES_PER_MESSAGE {
            break;
        }

        let attachment = attachments.get(index);
        let content_type = text_or_empty(attachment.get_content_type());
        if !should_index_attachment_content_type(&content_type) {
            continue;
        }

        let content_disposition = text_or_empty(attachment.get_content_disposition());
        let content_id = text_or_empty(attachment.get_content_id());
        push_bounded_attachment_text(&mut out, &content_type);
        push_bounded_attachment_text(&mut out, &content_disposition);
        push_bounded_attachment_text(&mut out, &content_id);

        let Ok(content) = attachment.get_content() else {
            continue;
        };
        if let Some(text) = attachment_content_text(&content_type, content) {
            push_bounded_attachment_text(&mut out, &text);
        }
    }

    out
}

fn attachment_content_text<'a>(content_type: &str, content: &'a [u8]) -> Option<Cow<'a, str>> {
    if is_text_like_content_type(content_type) {
        let byte_len = content.len().min(MAX_ATTACHMENT_BYTES_INDEXED);
        return Some(String::from_utf8_lossy(&content[..byte_len]));
    }

    #[cfg(feature = "attachment-extraction")]
    {
        if is_extractable_document_content_type(content_type) {
            return extract_document_attachment_text(content)
                .map(Cow::Owned)
                .inspect_err(|error| tracing::warn!(%error, "attachment text extraction failed"))
                .ok();
        }
    }

    None
}

fn should_index_attachment_content_type(content_type: &str) -> bool {
    is_text_like_content_type(content_type) || is_extractable_attachment_content_type(content_type)
}

#[cfg(feature = "attachment-extraction")]
fn is_extractable_attachment_content_type(content_type: &str) -> bool {
    is_extractable_document_content_type(content_type)
}

#[cfg(not(feature = "attachment-extraction"))]
fn is_extractable_attachment_content_type(_content_type: &str) -> bool {
    false
}

fn is_text_like_content_type(content_type: &str) -> bool {
    let mime = normalized_mime(content_type);

    mime.starts_with("text/")
        || matches!(
            mime.as_str(),
            "application/json"
                | "application/ld+json"
                | "application/xml"
                | "application/xhtml+xml"
                | "application/csv"
                | "application/javascript"
                | "application/x-javascript"
                | "application/rtf"
        )
        || mime.ends_with("+json")
        || mime.ends_with("+xml")
}

#[cfg(feature = "attachment-extraction")]
fn is_extractable_document_content_type(content_type: &str) -> bool {
    let mime = normalized_mime(content_type);

    matches!(
        mime.as_str(),
        "application/pdf"
            | "application/msword"
            | "application/vnd.ms-excel"
            | "application/vnd.ms-powerpoint"
            | "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
            | "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
            | "application/vnd.openxmlformats-officedocument.presentationml.presentation"
            | "application/vnd.oasis.opendocument.text"
            | "application/vnd.oasis.opendocument.spreadsheet"
            | "application/vnd.oasis.opendocument.presentation"
            | "application/epub+zip"
    )
}

fn normalized_mime(content_type: &str) -> String {
    content_type
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase()
}

#[cfg(feature = "attachment-extraction")]
fn extract_document_attachment_text(content: &[u8]) -> Result<String> {
    let byte_len = content.len().min(MAX_ATTACHMENT_BYTES_EXTRACTED);
    let extractor = extractous::Extractor::new();
    let (mut stream, _metadata) = extractor
        .extract_bytes(&content[..byte_len])
        .context("extract attachment bytes with Extractous")?;

    let mut out = Vec::new();
    let mut buffer = [0_u8; 8192];
    while out.len() < MAX_ATTACHMENT_TEXT_BYTES_PER_MESSAGE {
        let read = stream
            .read(&mut buffer)
            .context("read Extractous attachment stream")?;
        if read == 0 {
            break;
        }

        let remaining = MAX_ATTACHMENT_TEXT_BYTES_PER_MESSAGE - out.len();
        out.extend_from_slice(&buffer[..read.min(remaining)]);
    }

    Ok(String::from_utf8_lossy(&out).into_owned())
}

fn push_bounded_attachment_text(out: &mut String, value: &str) {
    let value = value.trim();
    if value.is_empty() || out.len() >= MAX_ATTACHMENT_TEXT_BYTES_PER_MESSAGE {
        return;
    }

    if !out.is_empty() {
        out.push('\n');
    }

    let remaining = MAX_ATTACHMENT_TEXT_BYTES_PER_MESSAGE.saturating_sub(out.len());
    if value.len() <= remaining {
        out.push_str(value);
        return;
    }

    let end = value
        .char_indices()
        .map(|(index, _)| index)
        .take_while(|index| *index <= remaining)
        .last()
        .unwrap_or(0);
    out.push_str(&value[..end]);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_like_attachments_are_indexable() {
        assert!(should_index_attachment_content_type(
            "text/plain; charset=utf-8"
        ));
        assert!(should_index_attachment_content_type(
            "application/activity+json"
        ));
    }

    #[test]
    #[cfg(feature = "attachment-extraction")]
    fn rich_documents_are_indexable_with_attachment_extraction() {
        assert!(should_index_attachment_content_type("application/pdf"));
        assert!(should_index_attachment_content_type(
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
        ));
    }

    #[test]
    #[cfg(not(feature = "attachment-extraction"))]
    fn rich_documents_are_skipped_without_attachment_extraction() {
        assert!(!should_index_attachment_content_type("application/pdf"));
    }
}

fn address_list_to_strings(
    list: capnp::struct_list::Reader<'_, email_capnp::email_address::Owned>,
) -> Vec<String> {
    (0..list.len())
        .map(|index| address_to_string(list.get(index)))
        .filter(|value| !value.is_empty())
        .collect()
}

fn address_to_string(address: email_capnp::email_address::Reader<'_>) -> String {
    let name = text_or_empty(address.get_name());
    let email = text_or_empty(address.get_address());
    match (name.is_empty(), email.is_empty()) {
        (true, true) => String::new(),
        (true, false) => email,
        (false, true) => name,
        (false, false) => format!("{name} <{email}>"),
    }
}

fn text_or_empty(result: capnp::Result<capnp::text::Reader<'_>>) -> String {
    result
        .ok()
        .and_then(|value| value.to_string().ok())
        .unwrap_or_default()
}

fn now_unix_seconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs() as i64)
        .unwrap_or_default()
}

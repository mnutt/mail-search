use crate::{
    AppContext, grain_capnp, mail_feed_capnp,
    models::{AttachmentMetadata, MailMessage, StoredMailMessage},
    sandstorm_http_bridge_capnp,
    state::SubscriptionStartPreference,
};
use anyhow::{Context, Result};
use futures::AsyncReadExt;
use std::{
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
const MAX_ATTACHMENT_TEXT_BYTES_PER_MESSAGE: usize = 1024 * 1024;

enum SubscriptionRequest {
    Claim {
        session_id: String,
        feed_request_token: String,
        store_request_token: Option<String>,
        include_attachments: bool,
        start: SubscriptionStartPreference,
    },
    Restore {
        feed_token: Vec<u8>,
        include_attachments: bool,
        start: SubscriptionStartPreference,
    },
}

struct StoredMessageRequest {
    store_token: Vec<u8>,
    message_key: Option<String>,
    sequence: Option<u64>,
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
    feed_request_token: &str,
    store_request_token: Option<&str>,
    include_attachments: bool,
    start: SubscriptionStartPreference,
) -> Result<()> {
    let (tx, rx) = tokio::sync::oneshot::channel::<std::result::Result<(), String>>();
    let request = SubscriptionRequest::Claim {
        session_id: session_id.to_string(),
        feed_request_token: feed_request_token.to_string(),
        store_request_token: store_request_token.map(ToOwned::to_owned),
        include_attachments,
        start,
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

pub async fn fetch_stored_message(
    context: Arc<AppContext>,
    message_key: Option<String>,
    sequence: Option<u64>,
) -> Result<StoredMailMessage> {
    let state = context.state.load()?;
    let Some(store_token) = state.mail_store_token else {
        anyhow::bail!("MailStore is not connected. Reconnect Mail Bridge to grant message reads.");
    };

    let (tx, rx) =
        tokio::sync::oneshot::channel::<std::result::Result<StoredMailMessage, String>>();
    let socket = context.sandstorm_api_socket.clone();
    let request = StoredMessageRequest {
        store_token,
        message_key,
        sequence,
    };

    thread::Builder::new()
        .name("mail-search-sandstorm-mail-store".to_string())
        .spawn(move || {
            run_mail_store_thread(context, socket, request, tx);
        })
        .context("start Sandstorm MailStore thread")?;

    rx.await
        .context("Sandstorm MailStore thread exited before reporting status")?
        .map_err(anyhow::Error::msg)
}

pub async fn restore_saved_subscription(context: Arc<AppContext>) -> Result<bool> {
    let state = context.state.load()?;
    let Some(feed_token) = state.feed_token else {
        return Ok(false);
    };

    let (tx, rx) = tokio::sync::oneshot::channel::<std::result::Result<(), String>>();
    let socket = context.sandstorm_api_socket.clone();
    let request = SubscriptionRequest::Restore {
        feed_token,
        include_attachments: state.include_attachments,
        start: restored_subscription_start(),
    };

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
                feed_request_token,
                store_request_token,
                include_attachments,
                start,
            } => {
                connect_claim_and_subscribe(
                    context.clone(),
                    socket,
                    &session_id,
                    &feed_request_token,
                    store_request_token.as_deref(),
                    include_attachments,
                    start,
                )
                .await
            }
            SubscriptionRequest::Restore {
                feed_token,
                include_attachments,
                start,
            } => {
                connect_restore_and_subscribe(
                    context.clone(),
                    socket,
                    &feed_token,
                    include_attachments,
                    start,
                )
                .await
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

fn run_mail_store_thread(
    context: Arc<AppContext>,
    socket: PathBuf,
    request: StoredMessageRequest,
    ready: tokio::sync::oneshot::Sender<std::result::Result<StoredMailMessage, String>>,
) {
    let runtime = runtime::Builder::new_current_thread()
        .enable_io()
        .build()
        .context("create Sandstorm MailStore runtime");
    let runtime = match runtime {
        Ok(runtime) => runtime,
        Err(error) => {
            let _ = ready.send(Err(error.to_string()));
            return;
        }
    };
    let local = LocalSet::new();

    local.block_on(&runtime, async move {
        let result = connect_restore_and_fetch_message(context, socket, request).await;
        let _ = ready.send(result.map_err(|error| format!("{error:#}")));
    });
}

async fn connect_claim_and_subscribe(
    context: Arc<AppContext>,
    socket: PathBuf,
    session_id: &str,
    feed_request_token: &str,
    store_request_token: Option<&str>,
    include_attachments: bool,
    start: SubscriptionStartPreference,
) -> Result<()> {
    let bridge = connect_bridge(context.clone(), socket).await?;
    let api = get_sandstorm_api(&bridge).await?;
    let session = get_session_context(&bridge, session_id).await?;
    let feed = claim_mail_feed(&session, feed_request_token).await?;

    let feed_token = save_capability(&api, "Mail Search source feed", feed.clone().client.hook)
        .await
        .ok();
    let store_token = if let Some(token) = store_request_token {
        let store = claim_mail_store(&session, token).await?;
        validate_mail_store(&store).await?;
        Some(
            save_capability(&api, "Mail Search message store", store.client.hook)
                .await
                .context("save MailStore capability")?,
        )
    } else {
        None
    };

    add_receiver(
        context,
        &api,
        feed,
        feed_token,
        store_token,
        include_attachments,
        start,
    )
    .await?;
    tracing::info!("Mail Bridge feed subscription is active");
    Ok(())
}

async fn connect_restore_and_fetch_message(
    context: Arc<AppContext>,
    socket: PathBuf,
    request: StoredMessageRequest,
) -> Result<StoredMailMessage> {
    let bridge = connect_bridge(context, socket).await?;
    let api = get_sandstorm_api(&bridge).await?;
    let store = restore_mail_store(&api, &request.store_token).await?;

    if let Some(sequence) = request.sequence {
        let mut store_request = store.get_message_by_sequence_request();
        store_request.get().set_sequence(sequence);
        let response = store_request
            .send()
            .promise
            .await
            .context("call MailStore.getMessageBySequence")?;
        let message = response.get()?.get_message()?;
        return stored_mail_message_from_reader(message);
    }

    if let Some(message_key) = request.message_key.filter(|key| !key.trim().is_empty()) {
        let mut store_request = store.get_message_request();
        store_request.get().set_message_key(&message_key);
        let response = store_request
            .send()
            .promise
            .await
            .context("call MailStore.getMessage")?;
        let message = response.get()?.get_message()?;
        return stored_mail_message_from_reader(message);
    }

    anyhow::bail!("message view requires a messageKey or sequence");
}

async fn connect_restore_and_subscribe(
    context: Arc<AppContext>,
    socket: PathBuf,
    feed_token: &[u8],
    include_attachments: bool,
    start: SubscriptionStartPreference,
) -> Result<()> {
    let bridge = connect_bridge(context.clone(), socket).await?;
    let api = get_sandstorm_api(&bridge).await?;
    let feed = restore_mail_feed(&api, feed_token).await?;

    add_receiver(
        context,
        &api,
        feed,
        Some(feed_token.to_vec()),
        None,
        include_attachments,
        start,
    )
    .await?;
    tracing::info!("restored Mail Bridge feed subscription");
    Ok(())
}

async fn add_receiver(
    context: Arc<AppContext>,
    api: &SandstormApiClient,
    feed: mail_feed_capnp::mail_feed::Client,
    feed_token: Option<Vec<u8>>,
    store_token: Option<Vec<u8>>,
    include_attachments: bool,
    start: SubscriptionStartPreference,
) -> Result<()> {
    let receiver = new_mail_event_receiver_client(&context);
    let mut add_request = feed.add_receiver_request();
    {
        let mut params = add_request.get();
        params.set_port(receiver);
        let mut request = params.init_request();
        request.set_start(subscription_start_to_capnp(start));
        request.set_payload(mail_feed_capnp::DeliveryPayload::MetadataAndText);
        let mut filter = request.init_filter();
        filter.set_to_contains("");
        filter.set_from_contains("");
        filter.set_subject_contains("");
        filter.set_include_attachments(include_attachments);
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
    let previous_store_token = state.mail_store_token.clone();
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
    if let Some(token) = store_token {
        if previous_store_token.as_deref() != Some(token.as_slice()) {
            if let Some(previous_token) = previous_store_token.as_deref() {
                if let Err(error) = drop_capability(api, previous_token).await {
                    tracing::warn!(%error, "could not drop previous MailStore token");
                }
            }
        }
        state.mail_store_token = Some(token);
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
    state.include_attachments = include_attachments;
    state.subscription_start = saved_subscription_start_after_add_receiver(start);
    state.last_error = None;
    context.state.save(&state)?;
    context.subscription_active.store(true, Ordering::SeqCst);

    Ok(())
}

fn subscription_start_to_capnp(
    start: SubscriptionStartPreference,
) -> mail_feed_capnp::SubscriptionStart {
    match start {
        SubscriptionStartPreference::FromNow => mail_feed_capnp::SubscriptionStart::FromNow,
        SubscriptionStartPreference::FromBeginning => {
            mail_feed_capnp::SubscriptionStart::FromBeginning
        }
    }
}

fn restored_subscription_start() -> SubscriptionStartPreference {
    SubscriptionStartPreference::FromNow
}

fn saved_subscription_start_after_add_receiver(
    _requested_start: SubscriptionStartPreference,
) -> SubscriptionStartPreference {
    SubscriptionStartPreference::FromNow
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

async fn claim_mail_store(
    session: &grain_capnp::session_context::Client,
    request_token: &str,
) -> Result<mail_feed_capnp::mail_store::Client> {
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
        .context("claim MailStore Powerbox request")?;
    let results = response.get()?;
    results
        .get_cap()
        .get_as_capability::<mail_feed_capnp::mail_store::Client>()
        .context("claimed capability is not MailStore")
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

async fn restore_mail_store(
    api: &SandstormApiClient,
    store_token: &[u8],
) -> Result<mail_feed_capnp::mail_store::Client> {
    let mut request = api.restore_request();
    request.get().set_token(store_token);
    let response = request
        .send()
        .promise
        .await
        .context("restore saved MailStore")?;
    response
        .get()?
        .get_cap()
        .get_as_capability::<mail_feed_capnp::mail_store::Client>()
        .context("restored capability is not MailStore")
}

async fn validate_mail_store(store: &mail_feed_capnp::mail_store::Client) -> Result<()> {
    let mut request = store.get_message_by_sequence_request();
    request.get().set_sequence(u64::MAX);
    match request.send().promise.await {
        Ok(_) => Ok(()),
        Err(error) => {
            let message = error.to_string();
            if message.contains("CAPNP-TS107") || message.contains("Method not implemented") {
                anyhow::bail!("claimed MailStore does not implement getMessageBySequence");
            }
            Ok(())
        }
    }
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
struct MailEventReceiver {
    index: crate::search::MailIndex,
}

fn new_mail_event_receiver_client(
    context: &AppContext,
) -> mail_feed_capnp::persistent_mail_event_port::Client {
    capnp_rpc::new_client(MailEventReceiver {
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

        let receiver: mail_feed_capnp::persistent_mail_event_port::Client =
            capnp_rpc::new_client(MailEventReceiver {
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

impl mail_feed_capnp::persistent_mail_event_port::Server for MailEventReceiver {}

impl mail_feed_capnp::mail_event_port::Server for MailEventReceiver {
    async fn deliver(
        self: Rc<Self>,
        params: mail_feed_capnp::mail_event_port::DeliverParams,
        _results: mail_feed_capnp::mail_event_port::DeliverResults,
    ) -> std::result::Result<(), capnp::Error> {
        let event = params.get()?.get_event()?;
        let message = mail_message_from_event(event)
            .map_err(|error| capnp::Error::failed(error.to_string()))?;
        self.index
            .add_message(&message)
            .map_err(|error| capnp::Error::failed(error.to_string()))?;
        tracing::debug!(
            message_key = %message.message_key,
            sequence = message.sequence,
            "indexed delivered mail event"
        );
        Ok(())
    }
}

impl grain_capnp::app_persistent::Server<capnp::any_pointer::Owned> for MailEventReceiver {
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

fn mail_message_from_event(event: mail_feed_capnp::mail_event::Reader<'_>) -> Result<MailMessage> {
    let metadata = event.get_metadata()?;
    mail_message_from_parts(
        metadata,
        text_or_empty(event.get_text()),
        text_or_empty(event.get_html()),
        event.get_attachments()?,
    )
}

fn stored_mail_message_from_reader(
    stored: mail_feed_capnp::stored_message::Reader<'_>,
) -> Result<StoredMailMessage> {
    let metadata = stored.get_metadata()?;
    let attachments = stored.get_attachments()?;
    Ok(StoredMailMessage {
        message: mail_message_from_parts(
            metadata,
            text_or_empty(stored.get_text()),
            text_or_empty(stored.get_html()),
            attachments,
        )?,
        attachments: attachment_metadata_from_reader(attachments),
    })
}

fn mail_message_from_parts(
    metadata: mail_feed_capnp::message_metadata::Reader<'_>,
    text: String,
    html: String,
    attachments: capnp::struct_list::Reader<'_, mail_feed_capnp::attachment_metadata::Owned>,
) -> Result<MailMessage> {
    let message_key = text_or_empty(metadata.get_message_key());
    let message_id = text_or_empty(metadata.get_message_id());
    let sequence = metadata.get_sequence();
    let fallback_id = if !message_key.is_empty() {
        message_key.clone()
    } else {
        format!("mail-bridge-sequence-{sequence}")
    };

    Ok(MailMessage {
        message_key,
        sequence,
        message_id: if message_id.is_empty() {
            fallback_id
        } else {
            message_id
        },
        date_ns: parse_rfc3339_ns(&text_or_empty(metadata.get_received_at())).unwrap_or_default(),
        from: address_list_to_strings(metadata.get_from()?).join(", "),
        to: address_list_to_strings(metadata.get_to()?),
        cc: address_list_to_strings(metadata.get_cc()?),
        bcc: address_list_to_strings(metadata.get_bcc()?),
        reply_to: address_list_to_strings(metadata.get_reply_to()?).join(", "),
        subject: text_or_empty(metadata.get_subject()),
        text,
        html,
        attachments_text: attachment_metadata_text_from_reader(attachments),
        attachment_count: metadata.get_attachment_count(),
    })
}

fn attachment_metadata_text_from_reader(
    attachments: capnp::struct_list::Reader<'_, mail_feed_capnp::attachment_metadata::Owned>,
) -> String {
    let mut out = String::new();
    let count = attachments.len().min(MAX_INDEXED_ATTACHMENTS_PER_MESSAGE);

    for index in 0..count {
        if out.len() >= MAX_ATTACHMENT_TEXT_BYTES_PER_MESSAGE {
            break;
        }

        let attachment = attachments.get(index);
        let content_type = text_or_empty(attachment.get_content_type());
        let filename = text_or_empty(attachment.get_filename());
        let content_id = text_or_empty(attachment.get_content_id());
        let checksum = text_or_empty(attachment.get_checksum());
        let attachment_id = text_or_empty(attachment.get_id());
        push_bounded_attachment_text(&mut out, &filename);
        push_bounded_attachment_text(&mut out, &content_type);
        push_bounded_attachment_text(&mut out, &content_id);
        push_bounded_attachment_text(&mut out, &checksum);
        push_bounded_attachment_text(&mut out, &attachment_id);
    }

    out
}

fn attachment_metadata_from_reader(
    attachments: capnp::struct_list::Reader<'_, mail_feed_capnp::attachment_metadata::Owned>,
) -> Vec<AttachmentMetadata> {
    (0..attachments.len())
        .map(|index| {
            let attachment = attachments.get(index);
            AttachmentMetadata {
                id: text_or_empty(attachment.get_id()),
                index: attachment.get_index(),
                filename: text_or_empty(attachment.get_filename()),
                content_type: text_or_empty(attachment.get_content_type()),
                content_id: text_or_empty(attachment.get_content_id()),
                size: attachment.get_size(),
                checksum: text_or_empty(attachment.get_checksum()),
            }
        })
        .collect()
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
    fn restore_never_requests_historical_backfill() {
        assert_eq!(
            restored_subscription_start(),
            SubscriptionStartPreference::FromNow
        );
    }

    #[test]
    fn historical_backfill_request_is_saved_as_from_now_after_subscribe() {
        assert_eq!(
            saved_subscription_start_after_add_receiver(SubscriptionStartPreference::FromBeginning),
            SubscriptionStartPreference::FromNow
        );
    }

    #[test]
    fn parses_provider_received_at_timestamp() {
        assert_eq!(
            parse_rfc3339_ns("1970-01-01T00:00:01.123456789Z"),
            Some(1_123_456_789)
        );
        assert_eq!(
            parse_rfc3339_ns("1970-01-02T00:00:00.5Z"),
            Some(86_400_500_000_000)
        );
        assert_eq!(parse_rfc3339_ns("1970-01-01T00:00:01+00:00"), None);
    }
}

fn address_list_to_strings(
    list: capnp::struct_list::Reader<'_, mail_feed_capnp::stored_email_address::Owned>,
) -> Vec<String> {
    (0..list.len())
        .map(|index| address_to_string(list.get(index)))
        .filter(|value| !value.is_empty())
        .collect()
}

fn address_to_string(address: mail_feed_capnp::stored_email_address::Reader<'_>) -> String {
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

fn parse_rfc3339_ns(value: &str) -> Option<i64> {
    let value = value.trim();
    let value = value.strip_suffix('Z')?;
    let (date, time) = value.split_once('T')?;
    let mut date_parts = date.split('-');
    let year = date_parts.next()?.parse::<i64>().ok()?;
    let month = date_parts.next()?.parse::<i64>().ok()?;
    let day = date_parts.next()?.parse::<i64>().ok()?;

    let mut time_parts = time.split(':');
    let hour = time_parts.next()?.parse::<i64>().ok()?;
    let minute = time_parts.next()?.parse::<i64>().ok()?;
    let second_part = time_parts.next()?;
    let (second_text, fraction_text) = second_part
        .split_once('.')
        .map_or((second_part, ""), |(seconds, fraction)| (seconds, fraction));
    let second = second_text.parse::<i64>().ok()?;
    let mut nanos_text = fraction_text
        .chars()
        .take_while(|ch| ch.is_ascii_digit())
        .take(9)
        .collect::<String>();
    while nanos_text.len() < 9 {
        nanos_text.push('0');
    }
    let nanos = if nanos_text.is_empty() {
        0
    } else {
        nanos_text.parse::<i64>().ok()?
    };

    let days = days_from_civil(year, month, day)?;
    Some((((days * 24 + hour) * 60 + minute) * 60 + second).checked_mul(1_000_000_000)? + nanos)
}

fn days_from_civil(year: i64, month: i64, day: i64) -> Option<i64> {
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }

    let year = year - i64::from(month <= 2);
    let era = if year >= 0 { year } else { year - 399 }.div_euclid(400);
    let yoe = year - era * 400;
    let month_adjusted = month + if month > 2 { -3 } else { 9 };
    let doy = (153 * month_adjusted + 2).div_euclid(5) + day - 1;
    let doe = yoe * 365 + yoe.div_euclid(4) - yoe.div_euclid(100) + doy;
    Some(era * 146_097 + doe - 719_468)
}

fn now_unix_seconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs() as i64)
        .unwrap_or_default()
}

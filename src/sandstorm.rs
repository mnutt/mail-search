use crate::AppContext;
use anyhow::{Result, bail};
use std::sync::Arc;

pub async fn claim_and_subscribe(
    context: Arc<AppContext>,
    _session_id: &str,
    _request_token: &str,
) -> Result<()> {
    let mut state = context.state.load()?;
    state.last_error = Some(
        "MailFeed raw Cap'n Proto subscription is not wired in this build yet. \
         The indexer and powerbox request UI are present; implement claimRequest(), \
         MailFeed.addReceiver(), and EmailSendPort in this module next."
            .to_string(),
    );
    context.state.save(&state)?;
    bail!("Sandstorm raw Cap'n Proto subscription is not wired yet")
}


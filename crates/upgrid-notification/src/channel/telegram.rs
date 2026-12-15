use std::cell::RefCell;
use std::collections::BTreeMap;

use http::StatusCode;
use serde_json::{Value, json};
use snafu::ResultExt;
use upgrid_raft::domain::{Alert, AlertId, AlertKind, ApplicationState, EvaluationId};
use url::Url;

use super::{ChannelError, Request, TelegramBodySnafu, TelegramUrlSnafu, alert_text};
use crate::{Attempt, ChannelSnafu, DeliveryError, Response};

struct Message {
    destination: String,
    bot_id: u64,
    location: Location,
}

struct Location {
    chat_id: i64,
    message_id: u64,
}

// Only the sending worker knows the message ID. A cache miss is a normal send.
#[derive(Default)]
pub(crate) struct TelegramMessages(RefCell<BTreeMap<AlertId, Message>>);

impl TelegramMessages {
    pub(crate) fn prune(&self, state: &ApplicationState) {
        self.0.borrow_mut().retain(|id, _| {
            state.notification_channels.contains_key(&id.channel_id)
                && state.availability_transitions.contains_key(&EvaluationId {
                    target_id: id.target_id,
                    scheduled_at_ms: id.evaluation_scheduled_at_ms,
                })
        });
    }

    fn take_down(
        &self,
        state: &ApplicationState,
        alert: &Alert,
        bot_id: u64,
        chat_id: &str,
    ) -> Option<Location> {
        // A channel can be detached and reattached between two outages.
        let (id, transition) = state
            .availability_transitions
            .range(..alert.evaluation.id)
            .next_back()?;
        if id.target_id != alert.id.target_id || transition.kind != AlertKind::Down {
            return None;
        }
        let message = self.0.borrow_mut().remove(&AlertId {
            kind: AlertKind::Down,
            evaluation_scheduled_at_ms: id.scheduled_at_ms,
            ..alert.id
        })?;
        (message.destination == chat_id && message.bot_id == bot_id).then_some(message.location)
    }

    pub(super) async fn deliver<F: Future<Output = Result<Response, DeliveryError>>>(
        &self,
        state: &ApplicationState,
        alert: &Alert,
        token: &str,
        chat_id: &str,
        mut send: impl FnMut(Request) -> F,
    ) -> Result<Attempt, DeliveryError> {
        let text = alert_text(alert);
        // The numeric prefix identifies the bot without storing its token.
        let bot_id = token.split_once(':').and_then(|(id, _)| id.parse().ok());
        if alert.id.kind == AlertKind::Recovered
            && let Some(location) =
                bot_id.and_then(|bot| self.take_down(state, alert, bot, chat_id))
            && let Ok(edit) = request(token, chat_id, &text, Some(location))
            && let Ok(response) = send(edit).await
            && reply(response.status, &response.body).confirmed()
        {
            return Ok(Attempt {
                response,
                accepted: true,
            });
        }

        let request = request(token, chat_id, &text, None).context(ChannelSnafu)?;
        let response = send(request).await?;
        let result = reply(response.status, &response.body);
        let accepted = result.accepted();
        if alert.id.kind == AlertKind::Down
            && result.confirmed()
            && let (Some(bot_id), Some(location)) = (bot_id, result.location)
        {
            self.0.borrow_mut().insert(
                alert.id,
                Message {
                    destination: chat_id.to_owned(),
                    bot_id,
                    location,
                },
            );
        }
        Ok(Attempt { accepted, response })
    }
}

pub(super) fn test_request(bot_token: &str, chat_id: &str) -> Result<Request, ChannelError> {
    request(bot_token, chat_id, "UpGrid notification channel test", None)
}

struct Reply {
    ok: Option<bool>,
    location: Option<Location>,
}

impl Reply {
    // An ambiguous send may already have posted a message. Only an explicit
    // edit confirmation can suppress the recovery notification.
    fn accepted(&self) -> bool {
        self.ok.unwrap_or(true)
    }

    fn confirmed(&self) -> bool {
        self.ok == Some(true)
    }
}

fn reply(status: StatusCode, body: &[u8]) -> Reply {
    if !status.is_success() {
        return Reply {
            ok: Some(false),
            location: None,
        };
    }
    let value = serde_json::from_slice::<Value>(body).unwrap_or_default();
    let result = &value["result"];
    let chat_id = result["chat"]["id"].as_i64().filter(|id| *id != 0);
    let message_id = result["message_id"].as_u64().filter(|id| *id != 0);
    Reply {
        ok: value["ok"].as_bool(),
        location: chat_id
            .zip(message_id)
            .map(|(chat_id, message_id)| Location {
                chat_id,
                message_id,
            }),
    }
}

pub(super) fn accepts(status: StatusCode, body: &[u8]) -> bool {
    reply(status, body).accepted()
}

fn request(
    bot_token: &str,
    chat_id: &str,
    text: &str,
    location: Option<Location>,
) -> Result<Request, ChannelError> {
    // Usernames can change owners. Message IDs are local to a numeric chat.
    let (method, payload) = match location {
        Some(location) => (
            "editMessageText",
            json!({
                "chat_id": location.chat_id,
                "message_id": location.message_id,
                "text": text,
            }),
        ),
        None => ("sendMessage", json!({ "chat_id": chat_id, "text": text })),
    };
    let url = Url::parse(&format!("https://api.telegram.org/bot{bot_token}/{method}"))
        .context(TelegramUrlSnafu)?;
    let body = serde_json::to_vec(&payload).context(TelegramBodySnafu)?;
    Ok(Request {
        url,
        headers: BTreeMap::from([("content-type".to_owned(), "application/json".to_owned())]),
        body,
    })
}

#[cfg(test)]
mod tests;

use std::future::ready;

use upgrid_raft::domain::{AlertDelivery, AvailabilityTransition, NotificationChannelId};
use uuid::Uuid;

use super::*;
use crate::tests::alert;

const TOKEN: &str = "123:token";
const CHAT: &str = "@alerts";
const SENT: &[u8] = br#"{"ok":true,"result":{"message_id":42,"chat":{"id":-1001234567890}}}"#;

fn response(status: StatusCode, body: &[u8]) -> Response {
    Response {
        status,
        body: body.to_vec(),
        retry_after_ms: None,
    }
}

fn record_down(state: &mut ApplicationState, down: &Alert) {
    state.availability_transitions.insert(
        down.evaluation.id,
        AvailabilityTransition {
            kind: AlertKind::Down,
            target_name: down.target_name.clone(),
            target_url: down.target_url.clone(),
            evaluation: down.evaluation.clone(),
        },
    );
}

async fn outage(body: &[u8]) -> (TelegramMessages, ApplicationState, Alert) {
    let messages = TelegramMessages::default();
    let mut state = ApplicationState::default();
    let mut alert = alert(AlertDelivery::Pending {
        attempts: 0,
        next_attempt_at_ms: 0,
    });
    record_down(&mut state, &alert);
    let sent = messages
        .deliver(&state, &alert, TOKEN, CHAT, |request| {
            assert_eq!(request.url.path(), "/bot123:token/sendMessage");
            ready(Ok(response(StatusCode::OK, body)))
        })
        .await
        .unwrap();
    assert!(sent.accepted);
    alert.id.kind = AlertKind::Recovered;
    alert.id.evaluation_scheduled_at_ms = 3_000;
    alert.evaluation.id.scheduled_at_ms = 3_000;
    alert.evaluation.succeeded = true;
    alert.evaluation.http.status_code = Some(200);
    alert.evaluation.diagnostic = None;
    (messages, state, alert)
}

fn assert_send(request: &Request, chat: &str, recovery: &Alert) {
    assert!(request.url.path().ends_with("/sendMessage"));
    assert_eq!(
        serde_json::from_slice::<Value>(&request.body).unwrap(),
        json!({"chat_id": chat, "text": alert_text(recovery)}),
    );
}

#[compio::test]
async fn recovery_edits_the_down_message_without_a_second_send() {
    let (messages, state, recovery) = outage(SENT).await;
    let mut requests = Vec::new();
    let result = messages
        .deliver(&state, &recovery, TOKEN, CHAT, |request| {
            requests.push(request);
            ready(Ok(response(StatusCode::OK, br#"{"ok":true}"#)))
        })
        .await
        .unwrap();
    assert!(result.accepted);
    assert_eq!(requests.len(), 1);
    let edit = &requests[0];
    assert_eq!(edit.url.path(), "/bot123:token/editMessageText");
    assert_eq!(
        serde_json::from_slice::<Value>(&edit.body).unwrap(),
        json!({"chat_id": -1001234567890_i64, "message_id": 42, "text": alert_text(&recovery)}),
    );
}

#[compio::test]
async fn unsuccessful_edits_send_the_usual_recovery_once() {
    for failure in [
        Ok(response(StatusCode::BAD_REQUEST, br#"{"ok":false}"#)),
        Ok(response(StatusCode::OK, br#"{"ok":false}"#)),
        Ok(response(StatusCode::OK, b"not JSON")),
        Err(DeliveryError::Timeout),
    ] {
        let (messages, state, recovery) = outage(SENT).await;
        let mut failure = Some(failure);
        let mut calls = 0;
        let result = messages
            .deliver(&state, &recovery, TOKEN, CHAT, |request| {
                calls += 1;
                if let Some(error) = failure.take() {
                    assert!(request.url.path().ends_with("/editMessageText"));
                    return ready(error);
                }
                assert_send(&request, CHAT, &recovery);
                ready(Ok(response(StatusCode::OK, br#"{"ok":true}"#)))
            })
            .await
            .unwrap();
        assert_eq!(calls, 2);
        assert!(result.accepted);
    }
}

#[compio::test]
async fn fallback_response_controls_outbox_retries() {
    let (messages, state, recovery) = outage(SENT).await;
    let result = messages
        .deliver(&state, &recovery, TOKEN, CHAT, |request| {
            if request.url.path().ends_with("/editMessageText") {
                return ready(Err(DeliveryError::Timeout));
            }
            assert_send(&request, CHAT, &recovery);
            let mut limited = response(StatusCode::TOO_MANY_REQUESTS, br#"{"ok":false}"#);
            limited.retry_after_ms = Some(7_000);
            ready(Ok(limited))
        })
        .await
        .unwrap();
    assert!(!result.accepted);
    assert_eq!(
        crate::retry_at_for_response(&recovery, 4_000, &result.response),
        Some(11_000)
    );
}

#[compio::test]
async fn missing_message_id_or_changed_destination_sends_without_editing() {
    for (body, token, chat) in [
        (br#"{"ok":true}"#.as_slice(), TOKEN, CHAT),
        (br#"{"ok":true,"result":{"message_id":42}}"#, TOKEN, CHAT),
        (
            br#"{"ok":true,"result":{"message_id":0,"chat":{"id":-456}}}"#,
            TOKEN,
            CHAT,
        ),
        (SENT, TOKEN, "-987"),
        (SENT, "987:token", CHAT),
    ] {
        let (messages, state, recovery) = outage(body).await;
        let result = messages
            .deliver(&state, &recovery, token, chat, |request| {
                assert_send(&request, chat, &recovery);
                ready(Ok(response(StatusCode::OK, br#"{"ok":true}"#)))
            })
            .await
            .unwrap();
        assert!(result.accepted);
    }
}

#[compio::test]
async fn never_edits_a_different_channel_or_an_older_outage() {
    let (messages, mut state, recovery) = outage(SENT).await;
    let mut other = recovery.clone();
    other.id.channel_id = NotificationChannelId(Uuid::from_u128(99));
    let send = |request| {
        assert_send(&request, CHAT, &recovery);
        ready(Ok(response(StatusCode::OK, br#"{"ok":true}"#)))
    };
    messages
        .deliver(&state, &other, TOKEN, CHAT, send)
        .await
        .unwrap();
    let mut newer = alert(AlertDelivery::Pending {
        attempts: 0,
        next_attempt_at_ms: 0,
    });
    newer.evaluation.id.scheduled_at_ms = 2_000;
    record_down(&mut state, &newer);
    messages
        .deliver(&state, &recovery, TOKEN, CHAT, send)
        .await
        .unwrap();
}

#[test]
fn requires_both_http_and_telegram_success() {
    assert!(accepts(StatusCode::OK, br#"{"ok":true}"#));
    assert!(!accepts(StatusCode::OK, br#"{"ok":false}"#));
    assert!(!accepts(StatusCode::BAD_REQUEST, br#"{"ok":true}"#));
}

#[test]
fn test_message_uses_unsaved_credentials() {
    let request = test_request("bot-token", "chat-id").unwrap();
    let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();

    assert_eq!(
        request.url.as_str(),
        "https://api.telegram.org/botbot-token/sendMessage"
    );
    assert_eq!(body["chat_id"], "chat-id");
    assert_eq!(body["text"], "UpGrid notification channel test");
}

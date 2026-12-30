use super::Message;
use bucketweave::ports::BoxFuture;
use bucketweave::webhook;
use lettre::message::{Mailbox, header::ContentType};
use lettre::{AsyncSmtpTransport, AsyncTransport, Tokio1Executor};
use serde_json::{Value, json};
use std::sync::LazyLock;
use std::time::Duration;

/// Takes one message. The error is for the log and must not hold a URL or a token.
pub trait Channel: Send + Sync {
    /// `now` is the time of sending, ms since the epoch.
    fn send<'a>(&'a self, message: &'a Message, now: i64) -> BoxFuture<'a, Result<(), String>>;
}

static HTTP: LazyLock<reqwest::Client> = LazyLock::new(|| {
    let client = reqwest::Client::builder().timeout(Duration::from_secs(10));
    client.build().expect("the default configuration of the client is valid")
});

/// The errors of the client name the URL, which can hold a token, so they are replaced.
async fn post(url: &str, body: Vec<u8>, signature: Option<String>) -> Result<(), String> {
    let mut request = HTTP.post(url).header("content-type", "application/json").body(body);
    if let Some(signature) = signature {
        request = request.header(webhook::HEADER, signature);
    }
    match request.send().await {
        Ok(answer) if answer.status().is_success() => Ok(()),
        Ok(answer) => Err(format!("the channel answered {}", answer.status().as_u16())),
        Err(_) => Err("the channel did not answer".to_owned()),
    }
}

fn whole(message: &Message) -> String {
    format!("{}\n{}", message.title, message.text)
}

fn clip(text: &str, chars: usize) -> String {
    text.chars().take(chars).collect()
}

/// A body of strings and numbers.
fn document(value: Value) -> Vec<u8> {
    value.to_string().into_bytes()
}

/// An incoming webhook.
pub struct Slack {
    pub url: String,
}

impl Channel for Slack {
    fn send<'a>(&'a self, message: &'a Message, _: i64) -> BoxFuture<'a, Result<(), String>> {
        // <...> makes links and mentions such as <!channel>, also with mrkdwn off.
        let text = whole(message).replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;");
        Box::pin(post(&self.url, document(json!({ "text": text, "mrkdwn": false })), None))
    }
}

/// The webhook of a channel.
pub struct Discord {
    pub url: String,
}

impl Channel for Discord {
    fn send<'a>(&'a self, message: &'a Message, _: i64) -> BoxFuture<'a, Result<(), String>> {
        let mut text = String::new();
        for c in whole(message).chars() {
            if "\\`*_~|<>[]()".contains(c) {
                text.push('\\');
            }
            text.push(c);
        }
        let body = json!({ "content": clip(&text, 2000), "allowed_mentions": { "parse": [] } });
        Box::pin(post(&self.url, document(body), None))
    }
}

/// The Bot API. Without a `parse_mode` the text is shown as it is.
pub struct Telegram {
    pub token: String,
    pub chat_id: String,
    /// `https://api.telegram.org`
    pub api: String,
}

impl Channel for Telegram {
    fn send<'a>(&'a self, message: &'a Message, _: i64) -> BoxFuture<'a, Result<(), String>> {
        let body = json!({
            "chat_id": self.chat_id, "text": clip(&whole(message), 4096), "link_preview_options": { "is_disabled": true },
        });
        Box::pin(
            async move { post(&format!("{}/bot{}/sendMessage", self.api, self.token), document(body), None).await },
        )
    }
}

/// A receiver of your own: it checks the signature with `webhook::verify` and remembers the id.
pub struct Webhook {
    pub url: String,
    pub secret: String,
}

impl Channel for Webhook {
    fn send<'a>(&'a self, message: &'a Message, now: i64) -> BoxFuture<'a, Result<(), String>> {
        let kind = message.kind.as_str();
        let body = document(json!({
            "id": format!("{kind}:{}:{}", message.key, message.at), "kind": kind, "key": message.key,
            "title": message.title, "text": message.text, "at": message.at,
        }));
        // Signed when it is sent, so one that waited is not refused as old.
        let signature = webhook::sign(&self.secret, &body, now);
        Box::pin(post(&self.url, body, Some(signature)))
    }
}

/// An SMTP server. Make the transport with `AsyncSmtpTransport::relay` or `starttls_relay`, so that
/// a password never travels in the clear.
pub struct Email {
    pub transport: AsyncSmtpTransport<Tokio1Executor>,
    pub from: Mailbox,
    pub to: Mailbox,
}

impl Channel for Email {
    fn send<'a>(&'a self, message: &'a Message, _: i64) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let mail = lettre::Message::builder()
                .from(self.from.clone())
                .to(self.to.clone())
                .subject(format!("[{}] {}", message.kind.as_str(), message.title))
                .header(ContentType::TEXT_PLAIN)
                .body(message.text.clone())
                .map_err(|_| "the mail could not be made".to_owned())?;
            self.transport.send(mail).await.map(|_| ()).map_err(|_| "the mail server did not take it".to_owned())
        })
    }
}

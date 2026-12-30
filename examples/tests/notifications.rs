use crate::support::*;
use axum::body::Bytes;
use axum::http::{HeaderMap, StatusCode, Uri};
use bucketweave::ports::BoxFuture;
use bucketweave::{Client, Event, Limit, Metric, Window, webhook};
use bucketweave_examples::notifications::*;
use lettre::{AsyncSmtpTransport, Tokio1Executor};
use serde_json::Value;
use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

#[derive(Clone, Default)]
struct Inbox {
    got: Arc<Mutex<Vec<String>>>,
    away: Arc<AtomicBool>,
}

impl Channel for Inbox {
    fn send<'a>(&'a self, message: &'a Message, _: i64) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            if self.away.load(Ordering::SeqCst) {
                return Err("away".into());
            }
            self.got.lock().unwrap().push(format!("{} {}", message.kind.as_str(), message.key));
            Ok(())
        })
    }
}

struct Setup {
    notifier: Notifier,
    inbox: Inbox,
    clock: TestClock,
    maintenance: Arc<AtomicBool>,
}

impl Setup {
    fn new() -> Self {
        let (inbox, clock, maintenance) = (Inbox::default(), TestClock::new(), Arc::new(AtomicBool::new(false)));
        let now = maintenance.clone();
        let mut incidents = Incidents::default();
        incidents.clock = clock.clock();
        incidents.maintenance = Box::new(move |_| now.load(Ordering::SeqCst));
        let notifier = Notifier::new(incidents, vec![Box::new(inbox.clone())]);
        Setup { notifier, inbox, clock, maintenance }
    }

    async fn expect(&self, wanted: &[&str]) {
        self.notifier.flush().await;
        assert_eq!(std::mem::take(&mut *self.inbox.got.lock().unwrap()), wanted);
    }
}

/// Events that the library itself made: only it can, so a real one is changed.
async fn sample() -> Event {
    let folder = Folder::new();
    let seen: Arc<Mutex<Vec<Event>>> = Arc::default();
    let log = seen.clone();
    let client = Client::open(config(&folder).on_event(move |event| log.lock().unwrap().push(event.clone())));
    put(&client.await.unwrap(), "k", "x").await;
    seen.lock().unwrap().pop().unwrap()
}

fn event(sample: &Event, kind: &'static str, provider: &str) -> Event {
    let mut event = sample.clone();
    (event.kind, event.provider_id, event.outcome) = (kind, Some(provider.to_owned()), "write");
    event
}

#[tokio::test]
async fn an_incident_is_told_once_and_so_is_its_end() {
    let (setup, sample) = (Setup::new(), sample().await);
    let tell = |kind| setup.notifier.on_event(&event(&sample, kind, "r2"));
    // Nobody heard of a failure.
    tell("provider.closed");
    (0..5).for_each(|_| tell("provider.opened"));
    tell("provider.attempt");
    setup.expect(&["incident provider/r2/write"]).await;
    tell("provider.opened");
    setup.expect(&[]).await;
    setup.clock.advance(3_600_000);
    // Still going on after the cooldown.
    setup.expect(&["incident provider/r2/write"]).await;
    tell("provider.closed");
    setup.expect(&["recovery provider/r2/write"]).await;
    setup.clock.advance(7_200_000);
    setup.expect(&[]).await;
}

#[tokio::test]
async fn nothing_is_said_during_maintenance() {
    let (setup, sample) = (Setup::new(), sample().await);
    setup.maintenance.store(true, Ordering::SeqCst);
    setup.notifier.on_event(&event(&sample, "provider.opened", "short"));
    setup.notifier.on_event(&event(&sample, "provider.closed", "short"));
    setup.notifier.on_event(&event(&sample, "provider.opened", "long"));
    setup.expect(&[]).await;
    setup.maintenance.store(false, Ordering::SeqCst);
    setup.expect(&["incident provider/long/write"]).await;
}

#[test]
fn usage_levels() {
    let mut incidents = Incidents::default();
    let mut told = Vec::new();
    for used in [79, 80, 90, 96, 81, 10] {
        let said = incidents.used("r2", "bytes", "none", used, Some(100));
        told.push(said.map(|message| message.kind));
    }
    let threshold = Some(Kind::Threshold);
    assert_eq!(told, [None, threshold, None, threshold, None, Some(Kind::Recovery)]);
    assert!(incidents.used("r2", "objects", "none", i64::MAX, None).is_none());
}

#[tokio::test]
async fn a_report_of_the_library() {
    let folder = Folder::new();
    let limited = config(&folder);
    let store = bucketweave::Provider::driver("small", "fs").endpoint(format!("file://{}/small", folder.0.display()));
    let store = store.limits(vec![Limit::new(Metric::Bytes, Window::None, 10)]);
    let client = Client::open(limited.provider(store)).await.unwrap();
    let options = bucketweave::PutOptions { providers: Some(vec!["small".into()]), ..Default::default() };
    client.put("k", "123456789", options).await.unwrap();
    let setup = Setup::new();
    setup.notifier.check_usage(&client.usage().await.unwrap());
    setup.expect(&["threshold usage/small/bytes/none"]).await;
}

#[tokio::test]
async fn a_failed_channel_keeps_the_order_and_gives_up() {
    let (setup, sample) = (Setup::new(), sample().await);
    let tell = |provider: &str| setup.notifier.on_event(&event(&sample, "quota.exhausted", provider));
    setup.inbox.away.store(true, Ordering::SeqCst);
    tell("one");
    tell("two");
    setup.expect(&[]).await;
    setup.inbox.away.store(false, Ordering::SeqCst);
    setup.expect(&["incident quota.exhausted/one", "incident quota.exhausted/two"]).await;
    setup.inbox.away.store(true, Ordering::SeqCst);
    tell("three");
    for _ in 0..5 {
        setup.expect(&[]).await;
    }
    assert_eq!(setup.notifier.pending(), 0);
    for _ in 0..200 {
        setup.clock.advance(7_200_000);
        tell("three");
    }
    assert_eq!(setup.notifier.pending(), 100);
}

#[tokio::test]
async fn the_requests_of_the_channels() {
    type Seen = Option<(String, HeaderMap, Bytes)>;
    let seen: Arc<Mutex<Seen>> = Arc::default();
    let status = Arc::new(AtomicU16::new(200));
    let (log, answer) = (seen.clone(), status.clone());
    let url = serve(axum::Router::new().fallback(async move |uri: Uri, headers: HeaderMap, body: Bytes| {
        *log.lock().unwrap() = Some((uri.path().to_owned(), headers, body));
        StatusCode::from_u16(answer.load(Ordering::SeqCst)).unwrap()
    }))
    .await;
    let at = 1_798_372_800_000;
    let (title, text) = ("A <!channel> *b*".to_owned(), "@everyone".to_owned());
    let message = Message { kind: Kind::Incident, key: "k".into(), title, text, at };
    let send = async |channel: &dyn Channel| {
        channel.send(&message, at + 3_600_000).await.unwrap();
        let (path, headers, body) = seen.lock().unwrap().take().unwrap();
        (path, headers, serde_json::from_slice::<Value>(&body).unwrap(), body)
    };
    let slack = send(&Slack { url: url.clone() }).await;
    assert_eq!(slack.2["text"], "A &lt;!channel&gt; *b*\n@everyone");
    let discord = send(&Discord { url: url.clone() }).await;
    assert_eq!(discord.2["content"], "A \\<!channel\\> \\*b\\*\n@everyone");
    assert_eq!(discord.2["allowed_mentions"]["parse"], serde_json::json!([]));
    let telegram = |api: &str| Telegram { token: "CANARY".into(), chat_id: "7".into(), api: api.to_owned() };
    let sent = send(&telegram(&url)).await;
    assert_eq!((sent.0.as_str(), sent.2["chat_id"].as_str()), ("/botCANARY/sendMessage", Some("7")));
    let signed = send(&Webhook { url: url.clone(), secret: "s".into() }).await;
    let signature = signed.1[webhook::HEADER].to_str().unwrap();
    assert!(webhook::verify("s", &signed.3, signature, at + 3_600_000));
    assert_eq!(signed.2["id"], "incident:k:1798372800000");
    status.store(500, Ordering::SeqCst);
    for api in [url.as_str(), "http://127.0.0.1:1"] {
        let error = telegram(api).send(&message, at).await.unwrap_err();
        assert!(!error.contains("CANARY"), "{error}");
    }
}

#[tokio::test]
async fn a_mail() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (connection, _) = listener.accept().await.unwrap();
        let (reader, mut writer) = connection.into_split();
        let mut lines = BufReader::new(reader).lines();
        writer.write_all(b"220 test\r\n").await.unwrap();
        let mut mail = String::new();
        while let Some(line) = lines.next_line().await.unwrap() {
            if line == "DATA" {
                writer.write_all(b"354 go on\r\n").await.unwrap();
                while let Some(line) = lines.next_line().await.unwrap().filter(|line| line != ".") {
                    mail += &(line + "\n");
                }
                writer.write_all(b"250 ok\r\n").await.unwrap();
                break;
            }
            writer.write_all(b"250 ok\r\n").await.unwrap();
        }
        mail
    });
    let transport = AsyncSmtpTransport::<Tokio1Executor>::builder_dangerous("127.0.0.1").port(port).build();
    let channel = Email { transport, from: "a@example.com".parse().unwrap(), to: "b@example.com".parse().unwrap() };
    let message = Message {
        kind: Kind::Incident,
        key: "k".into(),
        title: "Ä".into(),
        text: "text".into(),
        at: 1_798_372_800_000,
    };
    channel.send(&message, message.at).await.unwrap();
    let mail = server.await.unwrap();
    assert!(mail.contains("Subject: [incident] =?utf-8?") && mail.trim_end().ends_with("\n\ntext"), "{mail}");
}

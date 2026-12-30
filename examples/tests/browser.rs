//! The page of http-upload in Chromium, with a bucket of its own at store B. Runs with
//! `BW_EX_BROWSER=1`, Node and the package playwright-core (see `http-upload/browser.cjs`).

use crate::http_upload::sessions;
use crate::support::*;
use bucketweave::ports::{BoxFuture, Clock};
use bucketweave::{Client, Config, ListOptions, ObjectInfo, Provider};
use bucketweave_examples::http_upload::{cors_rule, router};
use serde_json::{Value, json};
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

/// What every script of a test has: `ticket(size)` asks for one, `send(ticket, text, change)`
/// uploads as the page does and gives the status, or "blocked" when the browser did not let it, and
/// `complete(ticket)` gives the status and the answer.
const HELPERS: &str = r#"
const {csrfToken} = await call("/session");
const post = {method: "POST", headers: {"X-CSRF-Token": csrfToken}};
const ticket = (size) => call("/uploads", {...post, body: JSON.stringify({size, contentType: "image/png"})});
const send = (t, text, change = {}) =>
  fetch(change.url ?? t.url, {method: t.method, headers: {...t.headers, ...change.headers}, body: text, signal: change.signal})
    .then((answer) => answer.status, () => "blocked");
const complete = async (t) => {
  const answer = await fetch("/uploads/" + t.uploadId + "/complete", post);
  const {error, generation} = await answer.json();
  return {status: answer.status, error, generation};
};
"#;

/// The clock of the application, which the test moves.
struct Moved(TestClock);

impl Clock for Moved {
    fn now_ms(&self) -> i64 {
        self.0.now()
    }

    fn sleep(&self, time: Duration) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(time))
    }
}

struct Site {
    folder: Folder,
    client: Client,
    clock: TestClock,
    _child: Child,
    stdin: ChildStdin,
    answers: Lines<BufReader<ChildStdout>>,
}

impl Site {
    async fn open() -> Option<Site> {
        env("BW_EX_BROWSER", true)?;
        let folder = Folder::new();
        let clock = TestClock::new();
        let provider: Provider = s3("b", "B")?.bucket(unique("bw-rust-"));
        let database = bucketweave::Database::Path(folder.0.join("routes.sqlite3"));
        let config = Config::new("app").database(database).clock(Moved(clock.clone())).provider(provider);
        let client = Client::open(config).await.unwrap();
        client.admin().create_bucket("b").await.unwrap();
        let url = serve(router(client.clone(), sessions())).await;
        client.admin().set_cors("b", &[cors_rule(&url)]).await.unwrap();
        let script = concat!(env!("CARGO_MANIFEST_DIR"), "/http-upload/browser.cjs");
        let mut command = Command::new("node");
        command.arg(script).stdin(Stdio::piped()).stdout(Stdio::piped()).kill_on_drop(true);
        let mut child = command.spawn().expect("node");
        let stdin = child.stdin.take().unwrap();
        let answers = BufReader::new(child.stdout.take().unwrap()).lines();
        let mut site = Site { folder, client, clock, _child: child, stdin, answers };
        // The cookie stands for a login.
        site.command(json!({ "goto": url, "evaluate": "document.cookie = 'session=alice'" })).await;
        Some(site)
    }

    async fn command(&mut self, command: Value) -> Value {
        self.stdin.write_all(format!("{command}\n").as_bytes()).await.unwrap();
        let answer = self.answers.next_line();
        let answer = tokio::time::timeout(Duration::from_secs(60), answer).await;
        let line = answer.expect("the browser is silent").unwrap().expect("the browser ended");
        let answer: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(answer.get("error"), None, "{command}");
        answer["value"].clone()
    }

    /// Runs the script in the page, with the helpers.
    async fn js(&mut self, script: &str) -> Value {
        self.command(json!({ "evaluate": format!("(async () => {{ {HELPERS} {script} }})()") })).await
    }

    async fn objects(&self) -> Vec<ObjectInfo> {
        let options = ListOptions { prefix: "users/alice/".into(), ..Default::default() };
        self.client.list(options).await.unwrap().objects
    }

    /// Empties and removes the bucket, also of what late uploads left in staging.
    async fn close(self) {
        self.clock.advance(2 * 3_600_000);
        for object in self.objects().await {
            self.client.delete(&object.key, None).await.unwrap();
        }
        self.client.run_maintenance(Default::default()).await.unwrap();
        self.client.admin().delete_empty_bucket("b").await.unwrap();
        self.client.close().await;
    }
}

#[tokio::test]
async fn the_page_uploads_a_file() {
    let Some(mut site) = Site::open().await else { return };
    let data: Vec<u8> = (0..2000_u32).map(|n| (n % 251) as u8).collect();
    let file = site.folder.0.join("a.png");
    std::fs::write(&file, &data).unwrap();
    site.command(json!({ "upload": file, "until": "(2000 bytes)" })).await;
    let objects = site.objects().await;
    assert_eq!(objects.len(), 1, "{objects:?}");
    let stored = site.client.get(&objects[0].key, Default::default()).await.unwrap();
    assert_eq!(stored.body.bytes().await.unwrap(), data);
    site.close().await;
}

#[tokio::test]
async fn what_a_browser_cannot_do_with_a_ticket() {
    let Some(mut site) = Site::open().await else { return };
    for (script, wanted) in [
        // Refused by the preflight request.
        (r#"send(t, "abcd", {headers: {"x-amz-meta-a": "b"}})"#, json!("blocked")),
        (r#"send(t, "abcd", {headers: {"x-amz-copy-source": "/b/k"}})"#, json!("blocked")),
        (r#"send(t, "abcd", {headers: {"content-type": "text/html"}})"#, json!(403)),
        // Another size.
        (r#"send(t, "abcde")"#, json!(403)),
        (r#"send(t, "abc")"#, json!(403)),
        // Another object.
        (r#"send(t, "abcd", {url: t.url.replace("?", "x?")})"#, json!(403)),
        // Staging cannot be read from the page.
        (r#"fetch(t.url).then((r) => r.status, () => "blocked")"#, json!("blocked")),
        // Aborted by the page.
        (
            r#"(() => { const stop = new AbortController(); const sent = send(t, "abcd", {signal: stop.signal}); stop.abort(); return sent; })()"#,
            json!("blocked"),
        ),
    ] {
        let script = format!(
            "const t = await ticket(4); const sent = await {script}; const {{status, error}} = await complete(t); return [sent, status, error];"
        );
        assert_eq!(site.js(&script).await, json!([wanted, 409, "NOT_UPLOADED"]), "{script}");
    }
    assert!(site.objects().await.is_empty());
    site.close().await;
}

#[tokio::test]
async fn a_ticket_that_is_too_late() {
    let Some(mut site) = Site::open().await else { return };
    site.clock.advance(-600_000);
    site.js("globalThis.old = await ticket(4);").await;
    site.clock.advance(600_000);
    let late = site.js(r#"return [await send(old, "abcd"), (await complete(old)).error];"#).await;
    assert_eq!(late, json!([403, "EXPIRED"]));

    let id = site.js("globalThis.given = await ticket(4); return given.uploadId;").await;
    site.client.abort_upload(id.as_str().unwrap(), Some("user:alice")).await.unwrap();
    // The URL still works until it expires, and nothing comes of it.
    let stale = site.js(r#"return [await send(given, "abcd"), (await complete(given)).error];"#).await;
    assert_eq!(stale, json!([200, "CONFLICT"]));
    assert!(site.objects().await.is_empty());
    site.close().await;
}

#[tokio::test]
async fn a_ticket_that_is_used_again() {
    let Some(mut site) = Site::open().await else { return };
    let sent = site.js(r#"globalThis.t = await ticket(4); return await send(t, "abcd");"#).await;
    assert_eq!(sent, json!(200));
    // Staging is not visible.
    assert!(site.objects().await.is_empty());
    // Two completions at once: the second one waits for its turn or is told to.
    let both = site
        .js(r#"const both = await Promise.all([complete(t), complete(t)]);
            globalThis.stored = both.find((x) => x.status === 200);
            return both.every((x) => x.generation === stored.generation || x.error === "IN_PROGRESS");"#)
        .await;
    assert_eq!(both, json!(true));
    let replay = site
        .js(r#"const sent = await send(t, "evil"), again = await complete(t);
            return [sent, again.status, again.generation === stored.generation];"#)
        .await;
    assert_eq!(replay, json!([200, 200, true]));
    let objects = site.objects().await;
    assert_eq!(objects.len(), 1, "{objects:?}");
    assert_eq!(read(&site.client, &objects[0].key).await, "abcd");
    site.close().await;
}

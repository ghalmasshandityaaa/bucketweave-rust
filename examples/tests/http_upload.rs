use crate::support::*;
use axum::http::HeaderMap;
use bucketweave::ports::AccessRequest;
use bucketweave::{Client, Config};
use bucketweave_examples::http_upload::{Session, SessionOf, router};
use serde_json::Value;
use std::sync::Arc;

/// Cookies `session=alice` and `session=bob`.
pub fn sessions() -> SessionOf {
    Arc::new(|headers: &HeaderMap| {
        let user = headers.get("cookie")?.to_str().ok()?.strip_prefix("session=")?;
        let known = ["alice", "bob"].contains(&user);
        known.then(|| Session { user: user.to_owned(), csrf_token: format!("csrf-{user}") })
    })
}

struct App {
    _folder: Folder,
    client: Client,
    url: String,
    http: reqwest::Client,
}

impl App {
    async fn new(change: impl FnOnce(Config) -> Config) -> Option<App> {
        let folder = Folder::new();
        let database = bucketweave::Database::Path(folder.0.join("routes.sqlite3"));
        let config = Config::new("app").database(database).provider(s3("b", "B")?);
        let client = Client::open(change(config)).await.unwrap();
        let url = serve(router(client.clone(), sessions())).await;
        Some(App { _folder: folder, client, url, http: reqwest::Client::new() })
    }

    async fn call(&self, user: &str, token: &str, path: &str, body: &str) -> (u16, Value) {
        let request = self.http.post(format!("{}{path}", self.url)).header("x-csrf-token", token);
        let answer = request.header("cookie", format!("session={user}")).body(body.to_owned()).send().await.unwrap();
        (answer.status().as_u16(), answer.json().await.unwrap())
    }

    async fn alice(&self, path: &str, body: &str) -> (u16, Value) {
        self.call("alice", "csrf-alice", path, body).await
    }

    /// Creates an upload and sends the data as a browser would. Returns the path that completes it.
    async fn upload(&self, data: Option<&str>) -> String {
        let (status, ticket) = self.alice("/uploads", r#"{"size":4,"contentType":"image/png"}"#).await;
        assert_eq!(status, 201, "{ticket}");
        if let Some(data) = data {
            assert_eq!(ticket["method"], "PUT");
            let mut request = self.http.put(ticket["url"].as_str().unwrap()).body(data.to_owned());
            for (name, value) in ticket["headers"].as_object().unwrap() {
                request = request.header(name, value.as_str().unwrap());
            }
            assert_eq!(request.send().await.unwrap().status(), 200);
        }
        format!("/uploads/{}/complete", ticket["uploadId"].as_str().unwrap())
    }
}

#[tokio::test]
async fn an_upload() {
    let Some(app) = App::new(|config| config).await else { return };
    let page = reqwest::get(&app.url).await.unwrap().text().await.unwrap();
    assert!(page.contains("X-CSRF-Token"));
    let session = app.http.get(format!("{}/session", app.url)).header("cookie", "session=alice");
    let session: Value = session.send().await.unwrap().json().await.unwrap();
    assert_eq!(session["csrfToken"], "csrf-alice");

    let complete = app.upload(None).await;
    assert_eq!(app.alice(&complete, "").await.0, 409);
    let complete = app.upload(Some("abcd")).await;
    let (status, answer) = app.call("bob", "csrf-bob", &complete, "").await;
    assert_eq!((status, answer["error"].as_str()), (404, Some("NOT_FOUND")));
    let (status, stored) = app.alice(&complete, r#"{"key":"users/bob/evil","size":999}"#).await;
    let key = stored["key"].as_str().unwrap();
    assert!(status == 200 && key.starts_with("users/alice/"), "{stored}");
    assert_eq!((&stored["size"], &stored["contentType"]), (&4.into(), &"image/png".into()));
    assert_eq!(read(&app.client, key).await, "abcd");
    let (status, again) = app.alice(&complete, "").await;
    assert_eq!((status, &again["generation"]), (200, &stored["generation"]));
    app.client.delete(key, None).await.unwrap();
}

#[tokio::test]
async fn what_gets_no_ticket() {
    let Some(app) = App::new(|config| config).await else { return };
    let good = r#"{"size":4,"contentType":"image/png"}"#;
    let long = format!(r#"{{"size":4,"contentType":"image/png","x":"{}"}}"#, "x".repeat(2000));
    for (user, token, body, wanted) in [
        ("alice", "csrf-alice", r#"{"size":4,"contentType":"text/html"}"#, 415),
        ("alice", "csrf-alice", r#"{"size":6291456,"contentType":"image/png"}"#, 400),
        ("alice", "csrf-alice", r#"{"size":true,"contentType":"image/png"}"#, 400),
        ("alice", "csrf-alice", "[1]", 400),
        ("alice", "csrf-alice", &long, 413),
        ("alice", "", good, 403),
        ("alice", "csrf-bob", good, 403),
        ("nobody", "csrf-alice", good, 401),
    ] {
        assert_eq!(app.call(user, token, "/uploads", body).await.0, wanted, "{user} {token} {body}");
    }
    let only_bob = |config: Config| config.authorizer(|request: &AccessRequest| request.principal == "bob");
    let denied = App::new(only_bob).await.unwrap();
    let (status, answer) = denied.alice("/uploads", good).await;
    assert_eq!((status, answer["error"].as_str()), (403, Some("ACCESS_DENIED")));
}

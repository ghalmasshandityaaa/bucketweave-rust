use crate::http_upload::sessions;
use crate::support::*;
use axum::body::{Body, to_bytes};
use axum::extract::Request;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::Response;
use bucketweave::Config;
use bucketweave_examples::serverless::{Function, migrate};
use serde_json::Value;
use sqlx::{AssertSqlSafe, PgPool};

async fn json(answer: Response) -> (StatusCode, Value) {
    let status = answer.status();
    let body = to_bytes(answer.into_body(), 1 << 20).await.unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

fn ticket() -> Request {
    let request = Request::post("/uploads").header("cookie", "session=alice").header("x-csrf-token", "csrf-alice");
    request.body(Body::from(r#"{"size":4,"contentType":"image/png"}"#)).unwrap()
}

#[tokio::test]
async fn a_function_with_postgres() {
    let (Some(url), Some(store)) = (env("BW_PG_URL", false), s3("b", "B")) else { return };
    let admin = PgPool::connect(&url).await.unwrap();
    let name = unique("bw_rust_ex_");
    let run = async |sql: String| {
        sqlx::raw_sql(AssertSqlSafe(sql)).execute(&admin).await.unwrap();
    };
    run(format!("CREATE DATABASE {name}")).await;
    let (base, query) = url.split_once('?').unwrap_or((&url, ""));
    let own = format!("{}/{name}?{query}", &base[..base.rfind('/').unwrap()]);

    let config = Config::new("app").provider(store);
    let function = Function::new(&own, config.clone(), sessions(), "secret");
    // The deploy step is missing, and nothing makes the tables in passing.
    let (status, answer) = json(function.uploads(ticket()).await).await;
    assert_eq!((status, answer["error"].as_str()), (StatusCode::SERVICE_UNAVAILABLE, Some("UNAVAILABLE")));
    migrate(&own, config).await.unwrap();
    let (status, answer) = json(function.uploads(ticket()).await).await;
    assert_eq!(status, StatusCode::CREATED, "{answer}");
    assert!(answer["url"].as_str().unwrap().starts_with("http"));

    let cron = async |token: Option<&str>| {
        let headers: HeaderMap =
            token.map(|token| (header::AUTHORIZATION, token.parse().unwrap())).into_iter().collect();
        json(function.cron(&headers).await).await
    };
    for token in [None, Some("Bearer "), Some("Bearer wrong"), Some("secret")] {
        assert_eq!(cron(token).await.0, StatusCode::UNAUTHORIZED);
    }
    let (status, report) = cron(Some("Bearer secret")).await;
    assert_eq!((status, &report["truncated"]), (StatusCode::OK, &false.into()), "{report}");
    function.close().await;
    run(format!("DROP DATABASE {name} WITH (FORCE)")).await;
}

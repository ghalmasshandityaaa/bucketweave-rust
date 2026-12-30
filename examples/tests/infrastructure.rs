use crate::support::*;
use serde_json::{Value, json};
use std::process::Command;

fn run(folder: &Folder, file: &Value, apply: bool, secret: Option<&str>) -> (i32, Value) {
    let path = folder.0.join("buckets.json");
    std::fs::write(&path, file.to_string()).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_infrastructure"));
    command.arg(path).args(apply.then_some("--apply")).env_remove("BW_EX_SECRET");
    command.env("BW_EX_KEY", std::env::var("BW_S3_B_ACCESS_KEY").unwrap());
    command.envs(secret.map(|secret| ("BW_EX_SECRET", secret)));
    let output = command.output().unwrap();
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(!text.contains("SECRETCANARY"));
    (output.status.code().unwrap(), serde_json::from_str(&text).unwrap())
}

#[tokio::test]
async fn buckets_as_the_file_says() {
    let Some(provider) = s3("b", "B") else { return };
    let folder = Folder::new();
    let secret = std::env::var("BW_S3_B_SECRET_KEY").unwrap();
    let bucket = unique("bw-rust-ex-");
    let own = provider.bucket(&bucket).capability("versionedBucket", true);
    let database = bucketweave::Database::Path(folder.0.join("routes.sqlite3"));
    let client = bucketweave::Client::open(bucketweave::Config::new("app").database(database).provider(own));
    let client = client.await.unwrap();
    client.admin().create_bucket("b").await.unwrap();

    let mut file = json!({ "namespace": "app", "providers": [{
        "id": "b", "preset": "rustfs", "endpoint": std::env::var("BW_S3_B_ENDPOINT").unwrap(), "region": "us-east-1",
        "bucket": bucket, "allowInsecure": true, "capabilities": { "versionedBucket": true },
        "credentialsEnv": { "accessKey": "BW_EX_KEY", "secretKey": "BW_EX_SECRET" },
        "want": {
            "cors": [{ "origins": ["https://app.example"], "methods": ["PUT"], "headers": ["Content-Type"], "maxAgeSeconds": 60 }],
            "versioning": true, "stagingExpiryDays": 8,
        },
    }]});
    let (code, plan) = run(&folder, &file, false, Some(&secret));
    let settings = |report: &Value| {
        let changes = report["changes"].as_array().unwrap().iter();
        changes
            .map(|change| (change["setting"].as_str().unwrap().to_owned(), change["applied"] == true))
            .collect::<Vec<_>>()
    };
    let all = |applied| ["cors", "versioning", "stagingExpiryDays"].map(|name| (name.to_owned(), applied));
    assert_eq!((code, settings(&plan)), (2, all(false).to_vec()), "{plan}");
    let (code, done) = run(&folder, &file, true, Some(&secret));
    assert_eq!((code, settings(&done)), (0, all(true).to_vec()), "{done}");
    let (code, again) = run(&folder, &file, false, Some(&secret));
    assert_eq!((code, settings(&again)), (0, vec![]), "{again}");

    let (code, unset) = run(&folder, &file, false, None);
    assert_eq!((code, unset["error"]["code"].as_str()), (1, Some("INVALID_CONFIG")));
    file["providers"][0]["credentialsEnv"]["secretKey"] = "SECRETCANARY".into();
    assert_eq!(run(&folder, &file, false, None).0, 1);
    file["providers"][0]["unknown"] = "SECRETCANARY".into();
    assert_eq!(run(&folder, &file, false, None).0, 1);
    client.admin().delete_empty_bucket("b").await.unwrap();
}

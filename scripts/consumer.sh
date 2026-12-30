#!/usr/bin/env bash
# Uses the packed crate as a stranger would, in a new package outside of this repository:
#
#   scripts/consumer.sh
#
# With BW_PG_URL it goes on with a catalog in Postgres, in the tables bucketweave_* of that database.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cd "$root"
# --allow-dirty: also before the first commit. --no-verify: the build below is the verification.
cargo package --quiet --locked --allow-dirty --no-verify
version=$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -n 1)
tar -xzf "${CARGO_TARGET_DIR:-target}/package/bucketweave-$version.crate" -C "$work"
mkdir -p "$work/consumer/src"
cp Cargo.lock "$work/consumer/"
cd "$work/consumer"
cat > Cargo.toml <<END
[package]
name = "consumer"
version = "0.0.0"
edition = "2024"

[dependencies]
bucketweave = { path = "../bucketweave-$version", features = ["fs"] }
tokio = { version = "1", features = ["rt-multi-thread", "macros"] }

[features]
postgres = ["bucketweave/postgres"]

[workspace]
END
cat > src/main.rs <<'END'
use bucketweave::{Client, Config, Database, GetOptions, Provider, PutOptions};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let name = std::env::args().nth(1).ok_or("a name")?;
    let folder = std::env::current_dir()?.join(&name);
    let database = match std::env::var("CONSUMER_DATABASE") {
        Ok(url) => Database::Url(url),
        Err(_) => Database::Path(folder.join("routes.sqlite3")),
    };
    let files = Provider::driver(name.as_str(), "fs").endpoint(format!("file://{}", folder.join("files").display()));
    let client = Client::open(Config::new(name.as_str()).database(database).provider(files)).await?;
    client.put("a/b.txt", "hello", PutOptions::default()).await?;
    let content = client.get("a/b.txt", GetOptions::default()).await?.body.bytes().await?;
    assert_eq!(&content[..], b"hello");
    client.delete("a/b.txt", None).await?;
    client.close().await;
    Ok(())
}
END
cargo run --quiet -- "run$RANDOM$RANDOM"
tree=$(cargo tree --edges normal --prefix none --format '{p}' | sed 's/ .*//' | sort -u)
if grep -xE 'sqlx-(postgres|mysql)|zstd|quick-xml|tempfile|rdkafka|lapin|redis|async-nats' <<<"$tree"; then
  echo "the default install holds an optional dependency" >&2
  exit 1
fi
echo "SQLite: stored, read and deleted with bucketweave $version; $(($(wc -l <<<"$tree") - 1)) crates beside the consumer"

if [ -n "${BW_PG_URL:-}" ]; then
  CONSUMER_DATABASE=$BW_PG_URL cargo run --quiet --features postgres -- "run$RANDOM$RANDOM"
  echo "Postgres: the same"
fi

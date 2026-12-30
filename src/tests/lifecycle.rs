//! Whole operations on every database, with stores in memory.

use super::support::*;
use crate::domain::limits::Op;
use crate::*;

fn put_as(content_type: &str) -> PutOptions {
    PutOptions { content_type: Some(content_type.into()), ..Default::default() }
}

#[tokio::test]
async fn put_read_overwrite_and_delete() {
    on_every_database("lifecycle", |database| async move {
        let world = World::new(2, database);
        let client = world.open().await;
        let store = &world.stores[0];

        let first = client.put("é/a b", "hello", put_as("text/plain")).await.unwrap();
        assert_eq!((first.revision, first.size, first.provider_id.as_str()), (1, 5, "a"));
        assert_eq!(first.etag.as_deref(), Some("\"5d41402abc4b2a76b9719d911017c592\""));
        assert_eq!(store.keys(), [format!("bw1/g/{}", first.generation)]);
        check_usage(&client).await;

        let object = client.get("é/a b", GetOptions::default()).await.unwrap();
        assert_eq!(object.info.content_type, "text/plain");
        assert_eq!(object.body.bytes().await.unwrap(), "hello");
        let part = GetOptions { range: Some(ByteRange::Suffix(2)), ..Default::default() };
        let part = client.get("é/a b", part).await.unwrap();
        assert_eq!(part.range, Some((3, 4)));
        assert_eq!(part.body.bytes().await.unwrap(), "lo");

        let second = client.put("é/a b", "world!", PutOptions::default()).await.unwrap();
        assert_eq!(second.revision, 2);
        assert_eq!(store.keys(), [format!("bw1/g/{}", second.generation)]);
        check_usage(&client).await;
        assert!(client.exists("é/a b").await.unwrap());

        let stale = client.delete("é/a b", Some(1)).await.unwrap_err();
        assert_eq!(stale.code(), Code::Conflict);
        let gone = client.delete("é/a b", Some(2)).await.unwrap();
        assert_eq!((gone.deleted, gone.revision, gone.physical), (true, 3, "deleted"));
        assert!(store.keys().is_empty());
        let db = &client.engine().db;
        assert_eq!(texts(db, "SELECT policy_revision FROM bucketweave_routes WHERE state = 'deleted'").await, [""]);
        let cleanups = "SELECT DISTINCT content_type FROM bucketweave_transfers WHERE kind = 'cleanup'";
        assert_eq!(texts(db, cleanups).await, [""]);
        assert!(!client.exists("é/a b").await.unwrap());
        assert_eq!(client.locate("é/a b").await.unwrap().state, "deleted");
        let again = client.delete("é/a b", None).await.unwrap();
        assert_eq!((again.deleted, again.physical), (false, "none"));
        let never = client.delete("never", None).await.unwrap();
        assert_eq!((never.deleted, never.revision), (false, 0));
        check_usage(&client).await;

        let third = client.put("é/a b", "", PutOptions::default()).await.unwrap();
        assert_eq!((third.revision, third.size), (4, 0));
        let empty = client.get("é/a b", GetOptions::default()).await.unwrap();
        assert_eq!(empty.body.bytes().await.unwrap(), "");
        check_usage(&client).await;
        assert_eq!(world.stores[1].count(Op::Put), 0);
        client.close().await;
        assert_eq!(client.head("é/a b").await.unwrap_err().code(), Code::Closed);
    })
    .await;
}

//! What an extension that nobody uses costs: nothing.

use super::support::*;
use crate::catalog::STATEMENTS;
use crate::*;

async fn statements<T>(work: impl Future<Output = T>) -> usize {
    let before = STATEMENTS.get();
    work.await;
    STATEMENTS.get() - before
}

#[tokio::test]
async fn without_extensions_the_calls_send_as_many_statements_as_the_core_alone() {
    on_every_database("costs", |database| async move {
        let sqlite = matches!(&database, Database::Path(_));
        let world = World::new(2, database);
        let client = world.open().await;
        let put = |text: &'static str| {
            let client = client.clone();
            async move { client.put("k", text, PutOptions::default()).await.unwrap() }
        };
        put("warm").await;
        let found = [
            statements(put("over")).await,
            statements(client.get("k", GetOptions::default())).await,
            statements(client.head("k")).await,
            statements(client.presign_get("k", PresignGetOptions::default())).await,
            statements(client.delete("k", None)).await,
            statements(put("anew")).await,
        ];
        // Measured before the first extension was written.
        let expected = if sqlite { [26, 1, 1, 1, 13, 17] } else { [31, 1, 1, 1, 14, 21] };
        assert_eq!(found, expected, "overwrite, get, head, presign_get, delete, put");
        client.close().await;
    })
    .await;
}

//! A stream of Redis with a consumer group. Redis keeps entries only as safe as its persistence
//! settings make them.

use super::{Ingress, Outcome};
use redis::streams::{StreamAutoClaimOptions, StreamAutoClaimReply, StreamId, StreamReadOptions, StreamReadReply};
use redis::{AsyncCommands, RedisResult};
use std::time::Duration;

/// Makes the stream and its consumer group.
pub async fn ensure_group(connection: &mut impl AsyncCommands, stream: &str, group: &str) -> RedisResult<()> {
    match connection.xgroup_create_mkstream::<_, _, _, ()>(stream, group, "0").await {
        Err(error) if error.code() == Some("BUSYGROUP") => Ok(()),
        other => other,
    }
}

/// A consumer of a stream.
#[derive(Clone, Debug)]
pub struct Reader {
    pub stream: String,
    pub group: String,
    pub consumer: String,
    /// After it an entry of another consumer is taken over: longer than the longest write.
    pub idle: Duration,
}

impl Reader {
    /// Takes over what was left alone for `idle`, then reads what is new. Call it in a loop, with a
    /// pause when it says 0. An entry has a field `payload`, and `id` unless the payload has one;
    /// without either the id of the entry is used.
    pub async fn poll(
        &self,
        connection: &mut impl AsyncCommands,
        ingress: &Ingress,
        source: &str,
    ) -> RedisResult<usize> {
        let idle = self.idle.as_millis() as u64;
        let mut start = "0-0".to_owned();
        let mut seen = 0;
        loop {
            let options = StreamAutoClaimOptions::default().count(10);
            let claimed: StreamAutoClaimReply =
                connection.xautoclaim_options(&self.stream, &self.group, &self.consumer, idle, &start, options).await?;
            seen += claimed.claimed.len();
            self.settle(connection, claimed.claimed, ingress, source).await?;
            start = claimed.next_stream_id;
            if start == "0-0" {
                break;
            }
        }
        let options = StreamReadOptions::default().group(&self.group, &self.consumer).count(10);
        let new: Option<StreamReadReply> = connection.xread_options(&[&self.stream], &[">"], &options).await?;
        for stream in new.into_iter().flat_map(|reply| reply.keys) {
            seen += stream.ids.len();
            self.settle(connection, stream.ids, ingress, source).await?;
        }
        Ok(seen)
    }

    async fn settle(
        &self,
        connection: &mut impl AsyncCommands,
        entries: Vec<StreamId>,
        ingress: &Ingress,
        source: &str,
    ) -> RedisResult<()> {
        for entry in entries {
            let payload: Vec<u8> = entry.get("payload").unwrap_or_default();
            let id = entry.get("id").unwrap_or_else(|| entry.id.clone());
            if ingress.receive(source, &payload, &id).await != Outcome::Retry {
                connection.xack::<_, _, _, ()>(&self.stream, &self.group, &[&entry.id]).await?;
            }
        }
        Ok(())
    }
}

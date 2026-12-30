//! NATS: requests on the core, and JetStream.

use super::{Ingress, Outcome};
use async_nats::jetstream::AckKind;
use async_nats::jetstream::consumer::PullConsumer;
use async_nats::{Client, Error, HeaderMap};
use futures_util::StreamExt;
use std::time::Duration;

const ID: &str = "Nats-Msg-Id";

fn id_of(headers: Option<&HeaderMap>) -> Option<&str> {
    headers.and_then(|headers| headers.get(ID)).map(|value| value.as_str())
}

/// Answers requests on core NATS with the outcome: `done`, `retry` or `poison`. Ends with the
/// connection.
///
/// Core NATS keeps nothing and delivers nothing twice. So the sender uses a request, and sends the same
/// message with the same `Nats-Msg-Id` header again until the reply is `done` or `poison`; a publish
/// without a reply can be lost. Use JetStream where the broker has to do this.
pub async fn serve(client: &Client, subject: &str, queue: &str, ingress: &Ingress, source: &str) -> Result<(), Error> {
    let mut messages = client.queue_subscribe(subject.to_owned(), queue.to_owned()).await?;
    while let Some(message) = messages.next().await {
        let id = id_of(message.headers.as_ref()).unwrap_or_default();
        let outcome = ingress.receive(source, &message.payload, id).await;
        if let Some(reply) = message.reply {
            let answer = match outcome {
                Outcome::Done => "done",
                Outcome::Retry => "retry",
                Outcome::Poison => "poison",
            };
            client.publish(reply, answer.into()).await?;
        }
    }
    Ok(())
}

/// Acknowledges by hand. The `ack_wait` of the consumer has to cover the longest write, or a message is
/// delivered a second time while the first write still runs.
pub async fn consume(consumer: &PullConsumer, ingress: &Ingress, source: &str, retry: Duration) -> Result<(), Error> {
    let mut messages = consumer.stream().max_messages_per_batch(1).messages().await?;
    while let Some(message) = messages.next().await {
        let message = message?;
        let place = message.info()?;
        let place = format!("{}/{}", place.stream, place.stream_sequence);
        let id = id_of(message.headers.as_ref()).unwrap_or(&place);
        match ingress.receive(source, &message.payload, id).await {
            Outcome::Done => message.ack().await?,
            Outcome::Poison => message.ack_with(AckKind::Term).await?,
            Outcome::Retry => message.ack_with(AckKind::Nak(Some(retry))).await?,
        }
    }
    Ok(())
}

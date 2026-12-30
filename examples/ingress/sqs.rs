//! Amazon SQS and what speaks its protocol.

use super::{Ingress, Outcome};
use aws_sdk_sqs::{Client, Error};

type Result<T> = std::result::Result<T, Box<Error>>;

/// Every kind of failure of the SDK as its one error.
fn failed(error: impl Into<Error>) -> Box<Error> {
    Box::new(error.into())
}

/// A queue and its times in seconds.
#[derive(Clone, Debug)]
pub struct Queue {
    pub url: String,
    /// The lease of a message: it has to cover the longest write.
    pub visibility: i32,
    /// For a message, up to 20.
    pub wait: i32,
    /// Before a failed message comes again.
    pub retry: i32,
}

/// Works on one message, so that no lease runs while a message waits behind another. Call it in a
/// loop. `None` when there was none. The id is that in the body, else the attribute `message-id`, else
/// that of SQS.
///
/// Give the queue a redrive policy too: it catches messages that only ever fail. SQS limits the size of
/// a message, so larger objects travel as a reference.
pub async fn poll(client: &Client, queue: &Queue, ingress: &Ingress, source: &str) -> Result<Option<Outcome>> {
    let got = client
        .receive_message()
        .queue_url(&queue.url)
        .max_number_of_messages(1)
        .wait_time_seconds(queue.wait)
        .visibility_timeout(queue.visibility)
        .message_attribute_names("message-id")
        .send()
        .await
        .map_err(failed)?;
    let Some(message) = got.messages.unwrap_or_default().into_iter().next() else {
        return Ok(None);
    };
    let given =
        message.message_attributes().and_then(|all| all.get("message-id")).and_then(|value| value.string_value());
    let id = given.or(message.message_id()).unwrap_or_default();
    let outcome = ingress.receive(source, message.body().unwrap_or_default().as_bytes(), id).await;
    let receipt = message.receipt_handle().unwrap_or_default();
    if outcome == Outcome::Retry {
        let later = client.change_message_visibility().queue_url(&queue.url).receipt_handle(receipt);
        later.visibility_timeout(queue.retry).send().await.map_err(failed)?;
    } else {
        client.delete_message().queue_url(&queue.url).receipt_handle(receipt).send().await.map_err(failed)?;
    }
    Ok(Some(outcome))
}

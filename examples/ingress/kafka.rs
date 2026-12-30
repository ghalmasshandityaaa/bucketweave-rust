//! Kafka, with offsets that are committed by hand.

use super::{Ingress, Outcome};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::error::{KafkaError, KafkaResult};
use rdkafka::message::{Headers, Message};
use std::time::Duration;

/// What a client needs for [`consume`]. A new group does not skip what was published before it.
pub fn config(servers: &str, group: &str) -> ClientConfig {
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", servers)
        .set("group.id", group)
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest");
    config
}

/// Commits each record after it was persisted, in order per partition. The id is the header
/// `message-id` or the place of the record. The dead-letter sink can be a producer that waits for its
/// acknowledgement. Only an error after which the client cannot go on ends this.
///
/// `max.poll.interval.ms` has to cover the longest write with its retries: after it the partition
/// goes to another member, which repeats the record, and the token stops the second write.
///
/// shortcut: a record that has to be tried again holds up all partitions of this member, start more
/// members or pause the partition when that is too slow.
pub async fn consume(consumer: &StreamConsumer, ingress: &Ingress, source: &str, retry: Duration) -> KafkaResult<()> {
    loop {
        let record = match consumer.recv().await {
            Ok(record) => record,
            Err(error @ KafkaError::MessageConsumptionFatal(_)) => return Err(error),
            // A broker is away, for example: the client connects again by itself.
            Err(error) => {
                eprintln!("kafka: {error}");
                continue;
            }
        };
        let given = record.headers().and_then(|headers| headers.iter().find(|header| header.key == "message-id"));
        let given = given.and_then(|header| header.value).and_then(|value| std::str::from_utf8(value).ok());
        let place = || format!("{}/{}/{}", record.topic(), record.partition(), record.offset());
        let id = given.map_or_else(place, str::to_owned);
        while ingress.receive(source, record.payload().unwrap_or_default(), &id).await == Outcome::Retry {
            tokio::time::sleep(retry).await;
        }
        // Had the partition moved meanwhile, its new owner repeats the record.
        if let Err(error) = consumer.commit_message(&record, CommitMode::Async) {
            eprintln!("kafka: not committed: {error}");
        }
    }
}

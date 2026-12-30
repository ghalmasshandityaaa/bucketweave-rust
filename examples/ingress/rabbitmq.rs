//! RabbitMQ, with a quorum queue and its own dead-letter queue.

use super::{Ingress, Outcome};
use futures_util::StreamExt;
use lapin::Channel;
use lapin::options::{
    BasicAckOptions, BasicConsumeOptions, BasicNackOptions, BasicQosOptions, BasicRejectOptions, QueueDeclareOptions,
};
use lapin::types::{AMQPValue, FieldTable};
use std::time::Duration;

/// Makes quorum queues with at-least-once dead-lettering: a rejected message is kept until
/// `<queue>.dead` has it. After 20 deliveries, the limit of the broker, a message that only fails is
/// moved there too.
pub async fn declare(channel: &Channel, queue: &str) -> lapin::Result<()> {
    let dead = format!("{queue}.dead");
    let table = |rows: &[(&str, &str)]| {
        let mut table = FieldTable::default();
        for (name, value) in rows {
            table.insert((*name).into(), AMQPValue::LongString((*value).into()));
        }
        table
    };
    let durable = QueueDeclareOptions { durable: true, ..Default::default() };
    channel.queue_declare(dead.as_str().into(), durable, table(&[("x-queue-type", "quorum")])).await?;
    let own = table(&[
        ("x-queue-type", "quorum"),
        ("x-dead-letter-exchange", ""),
        ("x-dead-letter-routing-key", &dead),
        ("x-dead-letter-strategy", "at-least-once"),
        ("x-overflow", "reject-publish"),
    ]);
    channel.queue_declare(queue.into(), durable, own).await?;
    Ok(())
}

/// Acknowledges by hand until the channel is closed. Publishers send persistent messages with a
/// message id, or an id in the body, and use publisher confirms. The dead-letter sink is the queue of
/// the broker, so that of the [`Ingress`] is not used. Your application reconnects.
pub async fn consume(
    channel: &Channel,
    queue: &str,
    ingress: &Ingress,
    source: &str,
    retry: Duration,
) -> lapin::Result<()> {
    channel.basic_qos(1, BasicQosOptions::default()).await?;
    let mut deliveries =
        channel.basic_consume(queue.into(), "".into(), BasicConsumeOptions::default(), FieldTable::default()).await?;
    while let Some(delivery) = deliveries.next().await {
        let delivery = delivery?;
        let id = delivery.properties.message_id().as_ref().map_or("", |id| id.as_str());
        match ingress.judge(source, &delivery.data, id).await {
            Outcome::Done => delivery.ack(BasicAckOptions::default()).await?,
            Outcome::Poison => delivery.reject(BasicRejectOptions { requeue: false }).await?,
            Outcome::Retry => {
                // Nothing else waits: the prefetch is 1.
                tokio::time::sleep(retry).await;
                delivery.nack(BasicNackOptions { requeue: true, ..Default::default() }).await?
            }
        };
    }
    Ok(())
}

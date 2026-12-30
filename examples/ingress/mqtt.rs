//! MQTT 3.1.1 with QoS 1.

use super::{Ingress, Outcome};
use rumqttc::{AsyncClient, Event, MqttOptions, Packet, QoS};
use std::time::Duration;
use tokio::sync::mpsc;

/// Acknowledges QoS 1 messages by hand, and connects again after a failure. It never returns.
/// `options` has the broker, TLS, login and a client id that never changes, because the session belongs
/// to it.
///
/// MQTT has no message id that lasts, so every payload carries its own id, and publishers use QoS 1. It
/// has no negative acknowledgement either: what is not acknowledged comes again when the same session
/// connects anew, so a retry disconnects and reconnects. The broker limits how much it keeps for a
/// client that is away.
pub async fn consume(options: MqttOptions, topic: &str, ingress: &Ingress, source: &str, retry: Duration) {
    let mut options = options;
    options.set_clean_session(false).set_manual_acks(true);
    loop {
        let (client, mut events) = AsyncClient::new(options.clone(), 10);
        // Holds no more than the broker sends without an acknowledgement.
        let (queue, mut waiting) = mpsc::unbounded_channel();
        // One task keeps the connection alive while the other one stores.
        let connection = async {
            loop {
                match events.poll().await {
                    Ok(Event::Incoming(Packet::Publish(message))) => drop(queue.send(message)),
                    Ok(_) => {}
                    Err(_) => break,
                }
            }
        };
        let work = async {
            if client.subscribe(topic, QoS::AtLeastOnce).await.is_err() {
                return;
            }
            while let Some(message) = waiting.recv().await {
                if ingress.receive(source, &message.payload, "").await == Outcome::Retry
                    || client.ack(&message).await.is_err()
                {
                    return;
                }
            }
        };
        tokio::select! {
            () = connection => eprintln!("mqtt: no connection for {source}"),
            () = work => {}
        }
        // Dropping both closes the connection.
        tokio::time::sleep(retry).await;
    }
}

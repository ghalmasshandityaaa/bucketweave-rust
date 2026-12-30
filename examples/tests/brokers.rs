//! Every broker gets the same messages: one, the same again, poison, and one whose fetch fails at
//! first.

use crate::ingress::{POISON, Setup, message, sent};
use crate::support::{env, unique};
use async_nats::jetstream;
use bucketweave_examples::ingress::{Outcome, kafka, mqtt, nats, rabbitmq, redis_streams, sqs};
use futures_util::StreamExt;
use lapin::options::{BasicConsumeOptions, BasicPublishOptions, QueueDeclareOptions, QueueDeleteOptions};
use lapin::{BasicProperties, Connection, ConnectionProperties};
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rumqttc::{AsyncClient, Event, MqttOptions, Packet, QoS};
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::time::Duration;

const SHORT: Duration = Duration::from_millis(1);

/// Runs a consumer, which never ends by itself, for as long as the work of the test takes.
async fn during<T: Debug>(consume: impl Future<Output = T>, work: impl Future<Output = ()>) {
    tokio::select! {
        ended = consume => panic!("the consumer ended: {ended:?}"),
        () = work => {}
    }
}

#[tokio::test]
async fn rabbitmq_queue() {
    let Some(url) = env("BW_EX_AMQP_URL", true) else { return };
    let setup = Setup::new().await;
    let connection = Connection::connect(&url, ConnectionProperties::default()).await.unwrap();
    let (channel, own) = (connection.create_channel().await.unwrap(), connection.create_channel().await.unwrap());
    let queue = unique("bw-rust-");
    let dead = format!("{queue}.dead");
    rabbitmq::declare(&channel, &queue).await.unwrap();
    for body in sent() {
        let properties = BasicProperties::default().with_delivery_mode(2);
        let options = BasicPublishOptions::default();
        channel.basic_publish("".into(), queue.as_str().into(), options, body.as_bytes(), properties).await.unwrap();
    }
    during(rabbitmq::consume(&own, &queue, &setup.ingress, "amqp", SHORT), async {
        setup.stored(&["a", "flaky"]).await;
        let options = BasicConsumeOptions { no_ack: true, ..Default::default() };
        let mut kept =
            channel.basic_consume(dead.as_str().into(), "".into(), options, Default::default()).await.unwrap();
        assert_eq!(kept.next().await.unwrap().unwrap().data, POISON.as_bytes());
    })
    .await;
    own.close(200, "".into()).await.unwrap();
    let passive = QueueDeclareOptions { passive: true, durable: true, ..Default::default() };
    let left = channel.queue_declare(queue.as_str().into(), passive, Default::default()).await.unwrap();
    assert_eq!(left.message_count(), 0);
    setup.poisoned(&[]);
    for name in [&queue, &dead] {
        channel.queue_delete(name.as_str().into(), QueueDeleteOptions::default()).await.unwrap();
    }
}

#[tokio::test]
async fn kafka_topic() {
    let Some(server) = env("BW_EX_KAFKA_URL", true) else { return };
    let setup = Setup::new().await;
    let topic = unique("bw-rust-");
    let producer: FutureProducer = kafka::config(&server, &topic).create().unwrap();
    let publish = async |body: String| {
        let record = FutureRecord::<(), _>::to(&topic).payload(&body);
        producer.send(record, Duration::from_secs(30)).await.unwrap();
    };
    for body in sent().into_iter().chain([message("last", "2")]) {
        publish(body).await;
    }
    let member = || {
        let consumer: StreamConsumer = kafka::config(&server, &topic).create().unwrap();
        consumer.subscribe(&[&topic]).unwrap();
        consumer
    };
    let first = member();
    during(kafka::consume(&first, &setup.ingress, "kafka", SHORT), async {
        setup.stored(&["a", "flaky", "last"]).await;
        publish(message("next", "3")).await;
        setup.stored(&["a", "flaky", "last", "next"]).await;
    })
    .await;
    // Leaving the group waits for what was committed.
    tokio::task::spawn_blocking(move || drop(first)).await.unwrap();
    setup.poisoned(&[POISON]);
    // Another member goes on after that. The last record may come again.
    publish("end".into()).await;
    let second = member();
    let mut seen = 0;
    loop {
        let record = tokio::time::timeout(Duration::from_secs(60), second.recv()).await.unwrap().unwrap();
        seen += 1;
        if rdkafka::Message::payload(&record) == Some(b"end") {
            break;
        }
    }
    assert!(seen <= 2, "{seen} records come again");
}

#[tokio::test]
async fn nats_requests() {
    let Some(url) = env("BW_EX_NATS_URL", true) else { return };
    let setup = Setup::new().await;
    let client = async_nats::connect(url).await.unwrap();
    let subject = unique("bw-rust-");
    during(nats::serve(&client, &subject, "imports", &setup.ingress, "nats"), async {
        // The subscription is made first, on the same connection.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut replies = Vec::new();
        for body in sent().into_iter().chain([sent().remove(3)]) {
            let reply = client.request(subject.clone(), body.into()).await.unwrap();
            replies.push(String::from_utf8(reply.payload.to_vec()).unwrap());
        }
        assert_eq!(replies, ["done", "done", "poison", "retry", "done"]);
    })
    .await;
    setup.stored(&["a", "flaky"]).await;
    setup.poisoned(&[POISON]);
}

#[tokio::test]
async fn jetstream_consumer() {
    let Some(url) = env("BW_EX_NATS_URL", true) else { return };
    let setup = Setup::new().await;
    let context = jetstream::new(async_nats::connect(url).await.unwrap());
    let name = unique("bw-rust-");
    let config = jetstream::stream::Config { name: name.clone(), subjects: vec![name.clone()], ..Default::default() };
    let stream = context.create_stream(config).await.unwrap();
    let durable = jetstream::consumer::pull::Config { durable_name: Some("d".into()), ..Default::default() };
    let mut consumer = stream.create_consumer(durable).await.unwrap();
    for body in sent() {
        context.publish(name.clone(), body.into()).await.unwrap().await.unwrap();
    }
    let own = consumer.clone();
    during(nats::consume(&own, &setup.ingress, "js", SHORT), async {
        setup.stored(&["a", "flaky"]).await;
        for _ in 0..250 {
            let info = consumer.info().await.unwrap();
            if (info.num_pending, info.num_ack_pending) == (0, 0) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("messages are left");
    })
    .await;
    setup.poisoned(&[POISON]);
    context.delete_stream(name).await.unwrap();
}

#[tokio::test]
async fn redis_stream() {
    use redis::AsyncCommands;
    let Some(url) = env("BW_EX_REDIS_URL", true) else { return };
    let setup = Setup::new().await;
    let client = redis::Client::open(url).unwrap();
    let mut connection = client.get_multiplexed_async_connection().await.unwrap();
    let stream = unique("bw-rust-");
    for _ in 0..2 {
        redis_streams::ensure_group(&mut connection, &stream, "g").await.unwrap();
    }
    for body in sent() {
        connection.xadd::<_, _, _, _, ()>(&stream, "*", &[("payload", body)]).await.unwrap();
    }
    let one = redis_streams::Reader {
        stream: stream.clone(),
        group: "g".into(),
        consumer: "one".into(),
        idle: Duration::from_secs(60),
    };
    // Takes over what the first one left.
    let two = redis_streams::Reader { consumer: "two".into(), idle: Duration::ZERO, ..one.clone() };
    for (reader, seen, left) in [(one, 4, 1), (two, 1, 0)] {
        assert_eq!(reader.poll(&mut connection, &setup.ingress, "redis").await.unwrap(), seen);
        let pending: redis::streams::StreamPendingReply = connection.xpending(&stream, "g").await.unwrap();
        assert_eq!(pending.count(), left);
    }
    setup.stored(&["a", "flaky"]).await;
    setup.poisoned(&[POISON]);
    connection.del::<_, ()>(&stream).await.unwrap();
}

#[tokio::test]
async fn sqs_queue() {
    use aws_sdk_sqs::config::{BehaviorVersion, Credentials, Region};
    let Some(url) = env("BW_EX_SQS_URL", true) else { return };
    let setup = Setup::new().await;
    let config = aws_sdk_sqs::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .endpoint_url(url)
        .region(Region::new("elasticmq"))
        .credentials_provider(Credentials::new("x", "x", None, None, "test"))
        .build();
    let client = aws_sdk_sqs::Client::from_conf(config);
    let made = client.create_queue().queue_name(unique("bw-rust-")).send().await.unwrap();
    let queue = sqs::Queue { url: made.queue_url.unwrap(), visibility: 60, wait: 1, retry: 0 };
    for body in sent() {
        client.send_message().queue_url(&queue.url).message_body(body).send().await.unwrap();
    }
    let mut outcomes = BTreeMap::new();
    while let Some(outcome) = sqs::poll(&client, &queue, &setup.ingress, "sqs").await.unwrap() {
        *outcomes.entry(outcome).or_insert(0) += 1;
    }
    assert_eq!(outcomes, BTreeMap::from([(Outcome::Done, 3), (Outcome::Retry, 1), (Outcome::Poison, 1)]));
    setup.stored(&["a", "flaky"]).await;
    setup.poisoned(&[POISON]);
    client.delete_queue().queue_url(&queue.url).send().await.unwrap();
}

#[tokio::test]
async fn mqtt_topic() {
    let Some(address) = env("BW_EX_MQTT_URL", true) else { return };
    let setup = Setup::new().await;
    let (host, port) = address.rsplit('/').next().unwrap().split_once(':').unwrap();
    let topic = unique("bw-rust-");
    let options = |id: &str| MqttOptions::new(id, host, port.parse().unwrap());
    // The session has to be there before the first message.
    let mut session = options(&topic);
    session.set_clean_session(false);
    let (client, mut events) = AsyncClient::new(session, 10);
    client.subscribe(&topic, QoS::AtLeastOnce).await.unwrap();
    while !matches!(events.poll().await.unwrap(), Event::Incoming(Packet::SubAck(_))) {}
    drop((client, events));

    // More than may be in flight: a missing acknowledgement would stop the delivery.
    let many: Vec<_> = (0..25).map(|number| format!("m{number}")).collect();
    let bodies: Vec<_> = sent().into_iter().chain(many.iter().map(|key| message(key, key))).collect();
    let (publisher, mut events) = AsyncClient::new(options(&unique("p")), 100);
    for body in &bodies {
        publisher.publish(&topic, QoS::AtLeastOnce, false, body.as_bytes()).await.unwrap();
    }
    let mut taken = 0;
    while taken < bodies.len() {
        taken += usize::from(matches!(events.poll().await.unwrap(), Event::Incoming(Packet::PubAck(_))));
    }
    let keys: Vec<_> = many.iter().map(String::as_str).chain(["a", "flaky"]).collect();
    let consumer = mqtt::consume(options(&topic), &topic, &setup.ingress, "mqtt", Duration::from_millis(10));
    during(consumer, setup.stored(&keys)).await;
    // It may have come again with what was behind the one that had to be repeated.
    assert_eq!(setup.sink.kept.lock().unwrap()[0], POISON);
}

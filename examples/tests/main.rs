//! The examples at work. They need no server but those of the environment variables of the library's
//! own tests; a test whose server is not named is skipped, or fails with BW_REQUIRE_INTEGRATION=1.
//! The brokers are always optional: BW_EX_AMQP_URL, BW_EX_KAFKA_URL, BW_EX_NATS_URL, BW_EX_REDIS_URL,
//! BW_EX_SQS_URL, BW_EX_MQTT_URL. So is the browser: BW_EX_BROWSER=1.

mod authorization;
mod brokers;
mod browser;
mod content_scan;
mod http_upload;
mod infrastructure;
mod ingress;
mod notifications;
mod serverless;
mod share_link;
mod support;

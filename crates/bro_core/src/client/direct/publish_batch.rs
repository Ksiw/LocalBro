use bytes::BytesMut;

use super::DirectClientInner;
use crate::client::PublishBatchItem;
use crate::error::{MqttError, Result};
use crate::packet::publish::PublishPacket;
use crate::packet::Packet;
use crate::transport::packet_io::encode_packet_to_buffer;
use crate::types::{PublishOptions, PublishResult};
use crate::QoS;

const MAX_ENCODED_BATCH_BYTES: usize = 256 * 1024;

impl DirectClientInner {
    pub(crate) async fn publish_batch(
        &self,
        messages: Vec<PublishBatchItem>,
    ) -> Result<Vec<PublishResult>> {
        if messages.is_empty() {
            return Ok(Vec::new());
        }

        if messages
            .iter()
            .any(|message| message.options().qos != QoS::AtMostOnce)
        {
            return self.publish_batch_sequential(messages).await;
        }

        #[cfg(feature = "transport-quic")]
        if self.quic_connection.is_some() {
            // QUIC может назначать публикациям отдельные потоки или датаграммы.
            // Пакетная запись в управляющий поток изменила бы эту семантику.
            return self.publish_batch_sequential(messages).await;
        }

        if !self.is_connected() {
            return Err(MqttError::NotConnected);
        }

        let writer = self.writer.as_ref().ok_or(MqttError::NotConnected)?;
        let message_count = messages.len();
        let estimated_size = messages.iter().fold(0usize, |total, message| {
            total.saturating_add(message.estimated_encoded_size())
        });
        let mut encoded_batch =
            BytesMut::with_capacity(estimated_size.min(MAX_ENCODED_BATCH_BYTES));

        for message in messages {
            let (topic, payload, options) = message.into_parts();
            let options = self.prepare_qos0_options(options);
            let (payload, properties) = self.encode_payload(payload, &options)?;
            let publish = PublishPacket {
                topic_name: topic,
                payload,
                qos: QoS::AtMostOnce,
                retain: options.retain,
                dup: false,
                packet_id: None,
                properties,
                protocol_version: self.options.protocol_version.as_u8(),
                stream_id: None,
            };

            encode_packet_to_buffer(&Packet::Publish(publish), &mut encoded_batch)?;

            if encoded_batch.len() >= MAX_ENCODED_BATCH_BYTES {
                let chunk = encoded_batch.split().freeze();
                let mut writer_guard = writer.lock().await;
                writer_guard.write_encoded_batch(chunk).await?;
            }
        }

        if !encoded_batch.is_empty() {
            let chunk = encoded_batch.freeze();
            let mut writer_guard = writer.lock().await;
            writer_guard.write_encoded_batch(chunk).await?;
        }

        Ok(vec![PublishResult::QoS0; message_count])
    }

    async fn publish_batch_sequential(
        &self,
        messages: Vec<PublishBatchItem>,
    ) -> Result<Vec<PublishResult>> {
        let mut results = Vec::with_capacity(messages.len());
        for message in messages {
            let (topic, payload, options) = message.into_parts();
            results.push(self.publish(topic, payload, options).await?);
        }
        Ok(results)
    }

    fn prepare_qos0_options(&self, options: PublishOptions) -> PublishOptions {
        let options = self.resolve_effective_qos(options);

        #[cfg(feature = "opentelemetry")]
        let options = {
            let mut options = options;
            crate::telemetry::propagation::inject_trace_context(
                &mut options.properties.user_properties,
            );
            options
        };

        options
    }
}

use bytes::BytesMut;

use crate::encoding::{encoded_variable_int_len, VARIABLE_INT_MAX};
use crate::packet::publish::PublishPacket;
use crate::packet::MqttPacket;
use crate::{QoS, Result};

pub(super) fn publish_packet_size(publish: &PublishPacket) -> Result<usize> {
    if publish.qos == QoS::AtMostOnce
        && publish.properties.is_empty()
        && u16::try_from(publish.topic_name.len()).is_ok()
    {
        let body_size = publish.body_encoded_size();
        if body_size <= VARIABLE_INT_MAX as usize {
            return Ok(1
                + encoded_variable_int_len(
                    u32::try_from(body_size).expect("bounded MQTT length"),
                )
                + body_size);
        }
    }

    // Для остальных пакетов кодирование сохраняет прежнюю проверку формата.
    let mut buf = BytesMut::new();
    publish.encode(&mut buf)?;
    Ok(buf.len())
}

#[cfg(test)]
#[path = "publish_size_tests.rs"]
mod tests;

use super::subscribe::prepare_retained_message;
use crate::packet::publish::PublishPacket;
use crate::packet::{FixedHeader, Packet, PacketType};
use crate::transport::packet_io::{decode_packet_body_with_version, encode_packet_to_buffer};
use crate::QoS;
use bytes::{Bytes, BytesMut};

#[test]
fn retained_v5_message_for_v311_subscriber_keeps_payload_without_property_length_byte() {
    let retained = PublishPacket::new(
        "$SYS/broker/uptime",
        Bytes::from_static(b"1630"),
        QoS::AtMostOnce,
    )
    .with_retain(true);
    let prepared = prepare_retained_message(retained, 4);
    let mut encoded = BytesMut::new();
    encode_packet_to_buffer(&Packet::Publish(prepared), &mut encoded).expect("encode retained");
    let fixed_header = FixedHeader::decode(&mut encoded).expect("decode fixed header");

    let decoded =
        decode_packet_body_with_version(PacketType::Publish, &fixed_header, &mut encoded, 4)
            .expect("decode retained as MQTT 3.1.1");
    let Packet::Publish(publish) = decoded else {
        panic!("expected retained PUBLISH");
    };

    assert_eq!(&publish.payload[..], b"1630");
}

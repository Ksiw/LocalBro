use super::*;

#[test]
fn qos0_packet_size_matches_encoding_at_length_boundaries() {
    for payload_len in [0, 1, 116, 117, 118, 16_372, 16_373, 16_383, 16_384] {
        for publish in [
            PublishPacket::new("Звук", vec![1; payload_len], QoS::AtMostOnce),
            PublishPacket::new_v311("Звук", vec![1; payload_len], QoS::AtMostOnce),
        ] {
            let mut encoded = BytesMut::new();
            publish.encode(&mut encoded).expect("encode");
            assert_eq!(
                publish_packet_size(&publish).expect("packet size"),
                encoded.len()
            );
        }
    }
}

#[test]
fn oversized_topic_keeps_encoding_error() {
    let publish = PublishPacket::new(
        "a".repeat(usize::from(u16::MAX) + 1),
        &b"1"[..],
        QoS::AtMostOnce,
    );

    assert!(publish_packet_size(&publish).is_err());
}

#[test]
fn packet_size_with_properties_keeps_encoding_validation() {
    let mut publish = PublishPacket::new("Звук", &b"1"[..], QoS::AtMostOnce);
    publish.properties.inject_client_id(Some("publisher"));
    let mut encoded = BytesMut::new();
    publish.encode(&mut encoded).expect("encode");

    assert_eq!(
        publish_packet_size(&publish).expect("packet size"),
        encoded.len()
    );
}

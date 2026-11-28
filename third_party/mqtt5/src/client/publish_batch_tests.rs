use tokio::net::TcpListener;
use tokio::time::{timeout, Duration};

use super::{MqttClient, PublishBatchItem};
use crate::error::MqttError;
#[cfg(feature = "transport-websocket")]
use crate::error::Result;
use crate::packet::connack::ConnAckPacket;
use crate::packet::publish::PublishPacket;
#[cfg(feature = "transport-websocket")]
use crate::packet::FixedHeader;
use crate::packet::Packet;
use crate::protocol::v5::properties::Properties;
use crate::protocol::v5::reason_codes::ReasonCode;
#[cfg(feature = "transport-websocket")]
use crate::transport::packet_io::{decode_packet_body_with_version, encode_packet_to_buffer};
use crate::transport::{PacketReader, PacketWriter};
use crate::types::{PublishOptions, PublishResult};
use crate::QoS;

const TEST_TIMEOUT: Duration = Duration::from_secs(5);

fn test_messages() -> Vec<PublishBatchItem> {
    vec![
        PublishBatchItem::new("batch/first", b"one"),
        PublishBatchItem::new("batch/second", b"two").with_options(PublishOptions {
            retain: true,
            ..PublishOptions::default()
        }),
        PublishBatchItem::new("batch/third", b"three"),
    ]
}

fn successful_connack() -> Packet {
    Packet::ConnAck(ConnAckPacket {
        protocol_version: 5,
        session_present: false,
        reason_code: ReasonCode::Success,
        properties: Properties::default(),
    })
}

#[cfg(feature = "transport-websocket")]
fn decode_frame(mut encoded: &[u8]) -> Result<Vec<Packet>> {
    let mut packets = Vec::new();
    while !encoded.is_empty() {
        let original_len = encoded.len();
        let mut after_header = encoded;
        let fixed_header = FixedHeader::decode(&mut after_header)?;
        let header_len = original_len - after_header.len();
        let packet_len = header_len.saturating_add(fixed_header.remaining_length as usize);
        if encoded.len() < packet_len {
            return Err(MqttError::MalformedPacket(
                "WebSocket frame contains an incomplete MQTT packet".to_string(),
            ));
        }

        let mut body = &encoded[header_len..packet_len];
        packets.push(decode_packet_body_with_version(
            fixed_header.packet_type,
            &fixed_header,
            &mut body,
            5,
        )?);
        encoded = &encoded[packet_len..];
    }
    Ok(packets)
}

#[cfg(feature = "transport-websocket")]
fn extract_publishes(packets: Vec<Packet>) -> Vec<PublishPacket> {
    packets
        .into_iter()
        .map(|packet| match packet {
            Packet::Publish(publish) => publish,
            other => panic!("expected PUBLISH, got {other:?}"),
        })
        .collect()
}

fn assert_test_publishes(publishes: &[PublishPacket]) {
    assert_eq!(publishes.len(), 3);
    assert_eq!(publishes[0].topic_name, "batch/first");
    assert_eq!(publishes[0].payload.as_ref(), b"one");
    assert_eq!(publishes[1].topic_name, "batch/second");
    assert_eq!(publishes[1].payload.as_ref(), b"two");
    assert!(publishes[1].retain);
    assert_eq!(publishes[2].topic_name, "batch/third");
    assert_eq!(publishes[2].payload.as_ref(), b"three");
    assert!(publishes
        .iter()
        .all(|publish| publish.qos == QoS::AtMostOnce && publish.packet_id.is_none()));
}

#[tokio::test]
async fn publish_batch_should_accept_empty_batch_without_connection() {
    let client = MqttClient::new("batch-empty");

    let results = client.publish_batch(Vec::new()).await.unwrap();

    assert!(results.is_empty());
}

#[tokio::test]
async fn publish_batch_should_reject_non_empty_batch_without_connection() {
    let client = MqttClient::new("batch-not-connected");

    let result = client.publish_batch(test_messages()).await;

    assert!(matches!(result, Err(MqttError::NotConnected)));
}

#[tokio::test]
async fn publish_batch_should_deliver_multiple_packets_over_single_tcp_batch() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(run_tcp_test_server(listener));
    let client = MqttClient::new("batch-tcp");

    client.connect(&format!("mqtt://{address}")).await.unwrap();
    let results = client.publish_batch(test_messages()).await.unwrap();
    client.disconnect().await.unwrap();

    assert_eq!(results, vec![PublishResult::QoS0; 3]);
    let publishes = timeout(TEST_TIMEOUT, server).await.unwrap().unwrap();
    assert_test_publishes(&publishes);
}

async fn run_tcp_test_server(listener: TcpListener) -> Vec<PublishPacket> {
    let (stream, _peer) = timeout(TEST_TIMEOUT, listener.accept())
        .await
        .unwrap()
        .unwrap();
    let (mut reader, mut writer) = stream.into_split();

    let connect = timeout(TEST_TIMEOUT, reader.read_packet(5))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(connect, Packet::Connect(_)));
    writer.write_packet(successful_connack()).await.unwrap();

    let mut publishes = Vec::with_capacity(3);
    for _ in 0..3 {
        let packet = timeout(TEST_TIMEOUT, reader.read_packet(5))
            .await
            .unwrap()
            .unwrap();
        let Packet::Publish(publish) = packet else {
            panic!("expected PUBLISH packet");
        };
        publishes.push(publish);
    }

    let disconnect = timeout(TEST_TIMEOUT, reader.read_packet(5))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(disconnect, Packet::Disconnect(_)));
    publishes
}

#[cfg(feature = "transport-websocket")]
#[tokio::test]
async fn publish_batch_should_place_multiple_packets_in_one_websocket_frame() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
    use tokio_tungstenite::tungstenite::http::{header, HeaderValue};
    use tokio_tungstenite::tungstenite::Message;

    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (stream, _peer) = timeout(TEST_TIMEOUT, listener.accept())
            .await
            .unwrap()
            .unwrap();
        let mut websocket = tokio_tungstenite::accept_hdr_async(
            stream,
            |_request: &Request, mut response: Response| {
                response.headers_mut().insert(
                    header::SEC_WEBSOCKET_PROTOCOL,
                    HeaderValue::from_static("mqtt"),
                );
                Ok(response)
            },
        )
        .await
        .unwrap();

        let connect_frame = timeout(TEST_TIMEOUT, websocket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let Message::Binary(connect_bytes) = connect_frame else {
            panic!("expected binary CONNECT frame");
        };
        let connect_packets = decode_frame(&connect_bytes).unwrap();
        assert_eq!(connect_packets.len(), 1);
        assert!(matches!(connect_packets[0], Packet::Connect(_)));

        let mut connack = bytes::BytesMut::new();
        encode_packet_to_buffer(&successful_connack(), &mut connack).unwrap();
        websocket
            .send(Message::Binary(connack.freeze()))
            .await
            .unwrap();

        let publish_frame = timeout(TEST_TIMEOUT, websocket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let Message::Binary(publish_bytes) = publish_frame else {
            panic!("expected binary PUBLISH frame");
        };
        let publishes = extract_publishes(decode_frame(&publish_bytes).unwrap());

        let disconnect_frame = timeout(TEST_TIMEOUT, websocket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let Message::Binary(disconnect_bytes) = disconnect_frame else {
            panic!("expected binary DISCONNECT frame");
        };
        let disconnect_packets = decode_frame(&disconnect_bytes).unwrap();
        assert_eq!(disconnect_packets.len(), 1);
        assert!(matches!(disconnect_packets[0], Packet::Disconnect(_)));
        publishes
    });
    let client = MqttClient::new("batch-websocket");

    client
        .connect(&format!("ws://{address}/mqtt"))
        .await
        .unwrap();
    let results = client.publish_batch(test_messages()).await.unwrap();
    client.disconnect().await.unwrap();

    assert_eq!(results, vec![PublishResult::QoS0; 3]);
    let publishes = timeout(TEST_TIMEOUT, server).await.unwrap().unwrap();
    assert_test_publishes(&publishes);
}

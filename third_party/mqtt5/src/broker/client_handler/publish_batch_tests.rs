use super::*;
use crate::broker::auth::AllowAllAuthProvider;
use crate::broker::config::BrokerConfig;
use crate::broker::resource_monitor::ResourceMonitor;
use crate::broker::router::MessageRouter;
use crate::broker::sys_topics::BrokerStats;
use crate::broker::transport::BrokerTransport;
use bytes::{Bytes, BytesMut};
use std::sync::atomic::Ordering;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};

#[tokio::test]
async fn outbound_batch_preserves_order_and_counts_only_sent_packets() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (peer, accepted) = tokio::join!(TcpStream::connect(addr), listener.accept());
    let mut peer = peer.unwrap();
    let (stream, peer_addr) = accepted.unwrap();
    let (shutdown, _) = tokio::sync::broadcast::channel(1);
    let stats = Arc::new(BrokerStats::new());
    let mut handler = ClientHandler::new(
        BrokerTransport::tcp(stream),
        peer_addr,
        Arc::new(BrokerConfig::default()),
        Arc::new(MessageRouter::new()),
        Arc::new(AllowAllAuthProvider),
        None,
        Arc::clone(&stats),
        Arc::new(ResourceMonitor::new(Default::default())),
        shutdown.subscribe(),
    );
    handler.client_max_packet_size = Some(200 * 1024);

    let first = PublishPacket::new("first", Bytes::from(vec![1; 140 * 1024]), QoS::AtMostOnce);
    let oversized = PublishPacket::new("skip", Bytes::from(vec![2; 200 * 1024]), QoS::AtMostOnce);
    let second = PublishPacket::new("second", Bytes::from(vec![3; 140 * 1024]), QoS::AtMostOnce);
    let last = PublishPacket::new("last", Bytes::new(), QoS::AtMostOnce);
    let mut expected = BytesMut::new();
    for publish in [&first, &second, &last] {
        encode_packet_to_buffer(&Packet::Publish(publish.clone()), &mut expected).unwrap();
    }
    let mut messages = [first, oversized, second, last]
        .into_iter()
        .map(|publish| RoutableMessage {
            publish,
            target_flow: None,
        })
        .collect();
    let mut received = vec![0; expected.len()];
    let (sent, read) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(
            handler.send_routable_batch(&mut messages),
            peer.read_exact(&mut received)
        )
    })
    .await
    .expect("batch completes");
    sent.unwrap();
    read.unwrap();
    assert_eq!(received.as_slice(), expected.as_ref());
    assert_eq!(stats.publish_sent.load(Ordering::Relaxed), 3);
    assert_eq!(stats.messages_sent.load(Ordering::Relaxed), 3);
    assert_eq!(stats.bytes_sent.load(Ordering::Relaxed), 280 * 1024);
}

#[tokio::test]
async fn outbound_window_keeps_qos2_and_skips_occupied_ids_after_wrap() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (peer, accepted) = tokio::join!(
        TcpStream::connect(listener.local_addr().unwrap()),
        listener.accept()
    );
    let _peer = peer.unwrap();
    let (stream, addr) = accepted.unwrap();
    let (shutdown, _) = tokio::sync::broadcast::channel(1);
    let mut handler = ClientHandler::new(
        BrokerTransport::tcp(stream),
        addr,
        Arc::new(BrokerConfig::default()),
        Arc::new(MessageRouter::new()),
        Arc::new(AllowAllAuthProvider),
        None,
        Arc::new(BrokerStats::new()),
        Arc::new(ResourceMonitor::new(Default::default())),
        shutdown.subscribe(),
    );
    handler.client_max_packet_size = Some(64);
    handler.client_receive_maximum = 3;
    handler.next_packet_id = u16::MAX;
    let mut packets = Vec::new();
    for (id, qos, size) in [
        (Some(63), QoS::AtLeastOnce, 128),
        (Some(1), QoS::ExactlyOnce, 1),
        (None, QoS::AtLeastOnce, 1),
    ] {
        let mut publish = PublishPacket::new("test", Bytes::from(vec![7; size]), qos);
        publish.packet_id = id;
        packets.push(RoutableMessage {
            publish,
            target_flow: None,
        });
    }
    handler.send_routable_batch(&mut packets).await.unwrap();
    assert_eq!(handler.outbound_ids.len(), 2);
    assert!(handler.outbound_ids.contains(&65535));
    assert_eq!(handler.outbound_qos2.len(), 1);
    assert!(handler.outbound_qos2.contains_key(&1));
    handler
        .send_publish(PublishPacket::new("test", Bytes::new(), QoS::AtLeastOnce))
        .await
        .unwrap();
    assert!(handler.outbound_ids.contains(&2));
    handler.handle_puback(&PubAckPacket::new(1)).await;
    assert_eq!(handler.outbound_ids.len(), 3);
    handler.handle_puback(&PubAckPacket::new(65535)).await;
    handler.handle_puback(&PubAckPacket::new(65535)).await;
    assert_eq!(handler.outbound_ids.len(), 2);
    handler
        .handle_pubcomp(&PubCompPacket::new_with_reason(1, ReasonCode::Success))
        .await;
    assert!(handler.outbound_qos2.is_empty());
    assert_eq!(handler.outbound_ids.len(), 1);
    assert_eq!(handler.outbound_packet_id(Some(1)).unwrap(), 1);
}

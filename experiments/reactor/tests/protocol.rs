use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::process::{Child, ChildStderr, Command, Stdio};
use std::thread;
use std::time::Duration;

struct Broker {
    child: Child,
    _stderr: BufReader<ChildStderr>,
}
impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn start_broker(workers: usize) -> (Broker, SocketAddr) {
    start_broker_with_retained(workers, None)
}
fn start_broker_with_retained(
    workers: usize,
    directory: Option<&std::path::Path>,
) -> (Broker, SocketAddr) {
    start_broker_with_retained_interval(workers, directory, 1)
}
fn start_broker_with_retained_interval(
    workers: usize,
    directory: Option<&std::path::Path>,
    interval: u64,
) -> (Broker, SocketAddr) {
    start_broker_with_options(workers, directory, interval, false)
}
fn start_broker_with_options(
    workers: usize,
    directory: Option<&std::path::Path>,
    interval: u64,
    experimental_qos2: bool,
) -> (Broker, SocketAddr) {
    start_broker_with_all_options(workers, directory, interval, experimental_qos2, false)
}
fn start_broker_with_all_options(
    workers: usize,
    directory: Option<&std::path::Path>,
    interval: u64,
    experimental_qos2: bool,
    experimental_mqtt5: bool,
) -> (Broker, SocketAddr) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_localbro-reactor-experiment"));
    command.arg("127.0.0.1:0").arg(workers.to_string());
    if experimental_mqtt5 {
        command.env("LOCALBRO_EXPERIMENTAL_MQTT5", "1");
    } else {
        command.env_remove("LOCALBRO_EXPERIMENTAL_MQTT5");
    }
    if experimental_qos2 {
        command.env("LOCALBRO_EXPERIMENTAL_QOS2_INBOUND", "1");
    } else {
        command.env_remove("LOCALBRO_EXPERIMENTAL_QOS2_INBOUND");
    }
    if let Some(directory) = directory {
        command.arg(directory).arg(interval.to_string());
    }
    let mut child = command
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stderr = BufReader::new(child.stderr.take().unwrap());
    let mut line = String::new();
    assert_ne!(
        stderr.read_line(&mut line).unwrap(),
        0,
        "reactor failed to start"
    );
    let address = line
        .split_once(" on ")
        .unwrap()
        .1
        .split_once(", ")
        .unwrap()
        .0;
    let addr = address.parse().unwrap();
    (
        Broker {
            child,
            _stderr: stderr,
        },
        addr,
    )
}

fn connect(addr: SocketAddr, name: &[u8], keepalive: u16) -> TcpStream {
    connect_session(addr, name, keepalive, true, false)
}

fn connect_session(
    addr: SocketAddr,
    name: &[u8],
    keepalive: u16,
    clean: bool,
    session_present: bool,
) -> TcpStream {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let mut body = b"\0\x04MQTT\x04".to_vec();
    body.push(if clean { 2 } else { 0 });
    body.extend_from_slice(&keepalive.to_be_bytes());
    body.extend_from_slice(&(name.len() as u16).to_be_bytes());
    body.extend_from_slice(name);
    let mut packet = vec![0x10, body.len() as u8];
    packet.extend_from_slice(&body);
    stream.write_all(&packet).unwrap();
    let mut ack = [0; 4];
    stream.read_exact(&mut ack).unwrap();
    assert_eq!(ack, [0x20, 2, u8::from(session_present), 0]);
    stream
}

fn receive(stream: &mut impl Read) -> Vec<u8> {
    let mut first = [0; 1];
    stream.read_exact(&mut first).unwrap();
    let mut result = first.to_vec();
    let mut length = 0usize;
    let mut multiplier = 1usize;
    loop {
        let mut byte = [0; 1];
        stream.read_exact(&mut byte).unwrap();
        result.push(byte[0]);
        length += usize::from(byte[0] & 127) * multiplier;
        if byte[0] & 128 == 0 {
            break;
        }
        multiplier *= 128;
        assert!(multiplier <= 128 * 128 * 128);
    }
    let mut body = vec![0; length];
    stream.read_exact(&mut body).unwrap();
    result.extend_from_slice(&body);
    result
}

#[test]
fn wildcard_retained_unsubscribe_and_keepalive() {
    let (_broker, addr) = start_broker(2);
    let mut publisher = connect(addr, b"publisher", 0);
    publisher.write_all(b"\x31\x07\0\x03a/bhi").unwrap();
    let mut subscriber = connect(addr, b"subscriber", 0);
    subscriber
        .write_all(b"\x82\x08\0\x01\0\x03a/+\x01")
        .unwrap();
    assert_eq!(receive(&mut subscriber), b"\x90\x03\0\x01\x01");
    assert_eq!(receive(&mut subscriber), b"\x31\x07\0\x03a/bhi");

    let mut second = connect(addr, b"second", 0);
    second.write_all(b"\x82\x08\0\x03\0\x03a/#\x01").unwrap();
    assert_eq!(receive(&mut second), b"\x90\x03\0\x03\x01");
    assert_eq!(receive(&mut second), b"\x31\x07\0\x03a/bhi");

    publisher.write_all(b"\x32\x09\0\x03a/b\0\x09ok").unwrap();
    assert_eq!(receive(&mut publisher), b"\x40\x02\0\x09");
    let delivered = receive(&mut subscriber);
    assert_eq!(&delivered[..7], b"\x32\x09\0\x03a/b");
    assert_eq!(&delivered[9..], b"ok");
    subscriber
        .write_all(&[0x40, 2, delivered[7], delivered[8]])
        .unwrap();
    let second_delivery = receive(&mut second);
    assert_eq!(&second_delivery[..7], b"\x32\x09\0\x03a/b");
    assert_eq!(&second_delivery[9..], b"ok");
    second
        .write_all(&[0x40, 2, second_delivery[7], second_delivery[8]])
        .unwrap();

    subscriber.write_all(b"\xa2\x07\0\x02\0\x03a/+").unwrap();
    assert_eq!(receive(&mut subscriber), b"\xb0\x02\0\x02");
    let mut previous = connect(addr, b"same-id", 0);
    let mut replacement = connect(addr, b"same-id", 0);
    let mut closed = [0; 1];
    assert_eq!(previous.read(&mut closed).unwrap(), 0);
    replacement.write_all(b"\xc0\x00").unwrap();
    assert_eq!(receive(&mut replacement), b"\xd0\x00");

    let mut idle = connect(addr, b"idle", 1);
    let mut byte = [0; 1];
    assert_eq!(idle.read(&mut byte).unwrap(), 0);
}

#[test]
fn qos1_fanout_preserves_each_message_and_acknowledgement() {
    let (_broker, addr) = start_broker(3);

    let mut subscribers = Vec::new();
    for name in [b"sub-a".as_slice(), b"sub-b".as_slice()] {
        let mut subscriber = connect(addr, name, 0);
        subscriber
            .write_all(b"\x82\x08\0\x01\0\x03a/b\x01")
            .unwrap();
        assert_eq!(receive(&mut subscriber), b"\x90\x03\0\x01\x01");
        subscribers.push(subscriber);
    }

    let mut workers = Vec::new();
    for mut subscriber in subscribers {
        workers.push(thread::spawn(move || {
            for sequence in 1u16..=512 {
                let delivered = receive(&mut subscriber);
                assert_eq!(&delivered[..7], b"\x32\x09\0\x03a/b");
                assert_eq!(&delivered[9..], &sequence.to_be_bytes());
                subscriber
                    .write_all(&[0x40, 2, delivered[7], delivered[8]])
                    .unwrap();
            }
        }));
    }

    let mut publisher = connect(addr, b"many", 0);
    for sequence in 1u16..=512 {
        let [high, low] = sequence.to_be_bytes();
        publisher
            .write_all(&[0x32, 9, 0, 3, b'a', b'/', b'b', high, low, high, low])
            .unwrap();
    }
    for sequence in 1u16..=512 {
        let [high, low] = sequence.to_be_bytes();
        assert_eq!(receive(&mut publisher), [0x40, 2, high, low]);
    }
    for worker in workers {
        worker.join().unwrap();
    }
}

#[test]
fn slow_qos1_subscriber_does_not_cause_false_ack_on_queue_overflow() {
    let (_broker, addr) = start_broker(2);
    let mut subscriber = connect(addr, b"slow", 0);
    subscriber
        .write_all(b"\x82\x08\0\x01\0\x03a/b\x01")
        .unwrap();
    assert_eq!(receive(&mut subscriber), b"\x90\x03\0\x01\x01");

    let mut publisher = connect(addr, b"sender", 0);
    publisher
        .set_write_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let payload = vec![b'x'; 128 * 1024];
    let mut packet = vec![0x32];
    let mut length = 2 + 3 + 2 + payload.len();
    loop {
        let mut byte = (length % 128) as u8;
        length /= 128;
        if length != 0 {
            byte |= 0x80;
        }
        packet.push(byte);
        if length == 0 {
            break;
        }
    }
    packet.extend_from_slice(b"\0\x03a/b");
    let packet_id_pos = packet.len();
    packet.extend_from_slice(&[0, 0]);
    packet.extend_from_slice(&payload);

    let mut accepted = 0;
    let mut disconnected = false;
    for id in 1u16..=512 {
        packet[packet_id_pos..packet_id_pos + 2].copy_from_slice(&id.to_be_bytes());
        if publisher.write_all(&packet).is_err() {
            disconnected = true;
            break;
        }
        let mut ack = [0; 4];
        match publisher.read_exact(&mut ack) {
            Ok(()) => {
                let [hi, lo] = id.to_be_bytes();
                assert_eq!(ack, [0x40, 2, hi, lo]);
                accepted += 1;
            }
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::UnexpectedEof
                        | std::io::ErrorKind::ConnectionReset
                        | std::io::ErrorKind::BrokenPipe
                ) =>
            {
                disconnected = true;
                break;
            }
            Err(error) => panic!("publisher timed out instead of being disconnected: {error}"),
        }
    }
    assert!(accepted > 0, "the broker never accepted a message");
    assert!(
        disconnected,
        "the bounded slow subscriber was never disconnected"
    );
}

#[test]
fn persistent_session_redelivers_unacked_and_queues_offline_qos1() {
    let (_broker, addr) = start_broker(2);

    let mut subscriber = connect_session(addr, b"persistent", 0, false, false);
    subscriber
        .write_all(b"\x82\x08\0\x01\0\x03a/b\x01")
        .unwrap();
    assert_eq!(receive(&mut subscriber), b"\x90\x03\0\x01\x01");
    let mut publisher = connect(addr, b"publisher", 0);
    publisher.write_all(b"\x32\x0a\0\x03a/b\0\x01one").unwrap();
    assert_eq!(receive(&mut publisher), b"\x40\x02\0\x01");
    let first = receive(&mut subscriber);
    assert_eq!(&first[..7], b"\x32\x0a\0\x03a/b");
    assert_eq!(&first[9..], b"one");
    subscriber.write_all(b"\xe0\x00").unwrap();
    drop(subscriber);

    publisher.write_all(b"\x32\x0a\0\x03a/b\0\x02two").unwrap();
    assert_eq!(receive(&mut publisher), b"\x40\x02\0\x02");

    let mut restored = connect_session(addr, b"persistent", 0, false, true);
    let replay = receive(&mut restored);
    assert_eq!(
        replay[0], 0x3a,
        "unacknowledged message must be resent with DUP"
    );
    assert_eq!(&replay[2..], &first[2..]);
    let offline = receive(&mut restored);
    assert_eq!(&offline[2..7], b"\0\x03a/b");
    assert_eq!(&offline[9..], b"two");
    assert_ne!(&offline[7..9], &replay[7..9]);
    restored
        .write_all(&[
            0x40, 2, replay[7], replay[8], 0x40, 2, offline[7], offline[8],
        ])
        .unwrap();
    restored.write_all(b"\xe0\x00").unwrap();
    drop(restored);

    let mut clean = connect_session(addr, b"persistent", 0, true, false);
    clean.write_all(b"\xe0\x00").unwrap();
    drop(clean);
    let mut fresh = connect_session(addr, b"persistent", 0, false, false);
    fresh
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    let mut byte = [0; 1];
    assert!(
        fresh.read(&mut byte).is_err(),
        "clean session must discard old messages"
    );
}

#[test]
fn persistent_takeover_replays_inflight_and_keeps_subscription() {
    let (_broker, addr) = start_broker(2);
    let mut old = connect_session(addr, b"session", 0, false, false);
    old.write_all(b"\x82\x08\0\x01\0\x03a/b\x01").unwrap();
    assert_eq!(receive(&mut old), b"\x90\x03\0\x01\x01");
    let mut publisher = connect(addr, b"sender", 0);
    publisher.write_all(b"\x32\x08\0\x03a/b\0\x01x").unwrap();
    assert_eq!(receive(&mut publisher), b"\x40\x02\0\x01");
    let original = receive(&mut old);

    let mut current = connect_session(addr, b"session", 0, false, true);
    let replay = receive(&mut current);
    assert_eq!(replay[0], 0x3a);
    assert_eq!(&replay[2..], &original[2..]);
    let mut byte = [0; 1];
    assert_eq!(old.read(&mut byte).unwrap(), 0);
    current.write_all(&[0x40, 2, replay[7], replay[8]]).unwrap();

    publisher.write_all(b"\x32\x08\0\x03a/b\0\x02y").unwrap();
    assert_eq!(receive(&mut publisher), b"\x40\x02\0\x02");
    let next = receive(&mut current);
    assert_eq!(&next[9..], b"y");
    current.write_all(&[0x40, 2, next[7], next[8]]).unwrap();
}

#[test]
fn offline_persistent_queue_overflow_does_not_ack_rejected_publish() {
    let (_broker, addr) = start_broker(2);
    let mut subscriber = connect_session(addr, b"offline", 0, false, false);
    subscriber
        .write_all(b"\x82\x08\0\x01\0\x03a/b\x01")
        .unwrap();
    assert_eq!(receive(&mut subscriber), b"\x90\x03\0\x01\x01");
    subscriber.write_all(b"\xe0\x00").unwrap();
    drop(subscriber);

    let mut publisher = connect(addr, b"offline-sender", 0);
    publisher
        .set_write_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let payload = vec![b'z'; 1024 * 1024];
    let mut packet = vec![0x32];
    let mut length = 2 + 3 + 2 + payload.len();
    loop {
        let mut byte = (length % 128) as u8;
        length /= 128;
        if length != 0 {
            byte |= 0x80;
        }
        packet.push(byte);
        if length == 0 {
            break;
        }
    }
    packet.extend_from_slice(b"\0\x03a/b");
    let packet_id_pos = packet.len();
    packet.extend_from_slice(&[0, 0]);
    packet.extend_from_slice(&payload);

    let mut accepted = 0u16;
    let mut disconnected = false;
    for id in 1u16..=8 {
        packet[packet_id_pos..packet_id_pos + 2].copy_from_slice(&id.to_be_bytes());
        if publisher.write_all(&packet).is_err() {
            disconnected = true;
            break;
        }
        let mut ack = [0; 4];
        match publisher.read_exact(&mut ack) {
            Ok(()) => {
                let [hi, lo] = id.to_be_bytes();
                assert_eq!(ack, [0x40, 2, hi, lo]);
                accepted += 1;
            }
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::UnexpectedEof
                        | std::io::ErrorKind::ConnectionReset
                        | std::io::ErrorKind::BrokenPipe
                ) =>
            {
                disconnected = true;
                break;
            }
            Err(error) => panic!("publisher timed out: {error}"),
        }
    }
    assert!(accepted > 0);
    assert!(disconnected, "offline queue must apply its size limit");

    let mut restored = connect_session(addr, b"offline", 0, false, true);
    for _ in 0..accepted {
        let delivered = receive(&mut restored);
        assert_eq!(delivered[0] & 0x06, 0x02);
        assert_eq!(&delivered[4..9], b"\0\x03a/b");
        let packet_id = [delivered[9], delivered[10]];
        assert!(delivered[11..].iter().all(|&byte| byte == b'z'));
        restored
            .write_all(&[0x40, 2, packet_id[0], packet_id[1]])
            .unwrap();
    }
}

#[test]
fn persistent_session_preserves_order_across_disconnect_and_reconnect() {
    let (_broker, addr) = start_broker(3);

    let mut subscriber = connect_session(addr, b"ordered", 0, false, false);
    subscriber
        .write_all(b"\x82\x08\0\x01\0\x03a/b\x01")
        .unwrap();
    assert_eq!(receive(&mut subscriber), b"\x90\x03\0\x01\x01");
    let mut publisher = connect(addr, b"ordered-source", 0);
    for sequence in 1u16..=128 {
        let [hi, lo] = sequence.to_be_bytes();
        publisher
            .write_all(&[0x32, 9, 0, 3, b'a', b'/', b'b', hi, lo, hi, lo])
            .unwrap();
        assert_eq!(receive(&mut publisher), [0x40, 2, hi, lo]);
    }
    for sequence in 1u16..=128 {
        let message = receive(&mut subscriber);
        assert_eq!(&message[9..], &sequence.to_be_bytes());
        if sequence <= 64 {
            subscriber
                .write_all(&[0x40, 2, message[7], message[8]])
                .unwrap();
        }
    }
    subscriber.write_all(b"\xc0\x00").unwrap();
    assert_eq!(receive(&mut subscriber), b"\xd0\x00");
    subscriber.write_all(b"\xe0\x00").unwrap();
    drop(subscriber);

    for sequence in 129u16..=256 {
        let [hi, lo] = sequence.to_be_bytes();
        publisher
            .write_all(&[0x32, 9, 0, 3, b'a', b'/', b'b', hi, lo, hi, lo])
            .unwrap();
        assert_eq!(receive(&mut publisher), [0x40, 2, hi, lo]);
    }

    let mut restored = connect_session(addr, b"ordered", 0, false, true);
    for sequence in 65u16..=256 {
        let message = receive(&mut restored);
        assert_eq!(&message[9..], &sequence.to_be_bytes());
        if sequence <= 128 {
            assert_eq!(
                message[0] & 0x08,
                0x08,
                "unacknowledged delivery must be marked DUP"
            );
        }
        restored
            .write_all(&[0x40, 2, message[7], message[8]])
            .unwrap();
    }
}

#[test]
fn retained_snapshot_restores_and_persists_deletion() {
    let directory = std::env::temp_dir().join(format!("localbro-retained-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let snapshot = directory.join("retained.bin");
    let (broker, addr) = start_broker_with_retained(2, Some(&directory));
    let second = Command::new(env!("CARGO_BIN_EXE_localbro-reactor-experiment"))
        .args(["127.0.0.1:0", "2"])
        .arg(&directory)
        .output()
        .unwrap();
    assert!(
        !second.status.success(),
        "another broker must not share the snapshot"
    );
    let mut publisher = connect(addr, b"retained-source", 0);
    publisher.write_all(b"\x31\x07\0\x03a/bhi").unwrap();
    publisher.write_all(b"\xc0\x00").unwrap();
    assert_eq!(receive(&mut publisher), b"\xd0\x00");
    assert!(
        !snapshot.exists(),
        "publish must not synchronously write the snapshot"
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !snapshot.exists() {
        assert!(std::time::Instant::now() < deadline);
        thread::sleep(Duration::from_millis(20));
    }
    let before = std::fs::read(&snapshot).unwrap();
    drop(broker);
    drop(publisher);
    let (broker, addr) = start_broker_with_retained(2, Some(&directory));
    let mut subscriber = connect(addr, b"retained-check", 0);
    subscriber
        .write_all(b"\x82\x08\0\x01\0\x03a/b\x01")
        .unwrap();
    assert_eq!(receive(&mut subscriber), b"\x90\x03\0\x01\x01");
    assert_eq!(receive(&mut subscriber), b"\x31\x07\0\x03a/bhi");
    let mut publisher = connect(addr, b"retained-clear", 0);
    publisher.write_all(b"\x31\x05\0\x03a/b").unwrap();
    publisher.write_all(b"\xc0\x00").unwrap();
    assert_eq!(receive(&mut publisher), b"\xd0\x00");
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while std::fs::read(&snapshot).unwrap() == before {
        assert!(std::time::Instant::now() < deadline);
        thread::sleep(Duration::from_millis(20));
    }
    drop(broker);
    drop(publisher);
    drop(subscriber);
    let (broker, addr) = start_broker_with_retained(2, Some(&directory));
    let mut subscriber = connect(addr, b"retained-check", 0);
    subscriber
        .write_all(b"\x82\x08\0\x01\0\x03a/b\x01")
        .unwrap();
    assert_eq!(receive(&mut subscriber), b"\x90\x03\0\x01\x01");
    subscriber
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    let mut byte = [0; 1];
    assert!(subscriber.read(&mut byte).is_err());
    drop(subscriber);
    drop(broker);
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn graceful_shutdown_flushes_retained_before_interval() {
    let directory =
        std::env::temp_dir().join(format!("localbro-retained-shutdown-{}", std::process::id()));
    let (mut broker, addr) = start_broker_with_retained_interval(2, Some(&directory), 600);
    let mut publisher = connect(addr, b"shutdown-source", 0);
    publisher.write_all(b"\x31\x07\0\x03a/bhi\xc0\x00").unwrap();
    assert_eq!(receive(&mut publisher), b"\xd0\x00");
    assert!(!directory.join("retained.bin").exists());
    assert!(Command::new("kill")
        .args(["-TERM", &broker.child.id().to_string()])
        .status()
        .unwrap()
        .success());
    assert!(broker.child.wait().unwrap().success());
    assert!(directory.join("retained.bin").exists());
    drop(broker);
    drop(publisher);
    let (broker, addr) = start_broker_with_retained_interval(2, Some(&directory), 600);
    let mut subscriber = connect(addr, b"shutdown-check", 0);
    subscriber
        .write_all(b"\x82\x08\0\x01\0\x03a/b\x01")
        .unwrap();
    assert_eq!(receive(&mut subscriber), b"\x90\x03\0\x01\x01");
    assert_eq!(receive(&mut subscriber), b"\x31\x07\0\x03a/bhi");
    drop(subscriber);
    drop(broker);
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn final_publish_is_routed_when_publisher_half_closes() {
    let (_broker, addr) = start_broker(2);
    let mut subscriber = connect(addr, b"half-sub", 0);
    subscriber
        .write_all(b"\x82\x08\0\x01\0\x03a/b\x01")
        .unwrap();
    assert_eq!(receive(&mut subscriber), b"\x90\x03\0\x01\x01");
    let mut publisher = connect(addr, b"half-pub", 0);
    publisher.write_all(b"\x30\x07\0\x03a/bhi").unwrap();
    publisher.shutdown(std::net::Shutdown::Write).unwrap();
    let message = receive(&mut subscriber);
    assert_eq!(message, b"\x30\x07\0\x03a/bhi");
}

#[test]
fn half_close_preserves_order_across_many_read_slices() {
    check_half_close_order(2);
}

#[test]
fn local_half_close_preserves_order_across_many_read_slices() {
    check_half_close_order(1);
}

fn check_half_close_order(workers: usize) {
    let (_broker, addr) = start_broker(workers);
    let mut subscriber = connect(addr, b"burst-sub", 0);
    subscriber
        .write_all(b"\x82\x08\0\x01\0\x03a/b\x00")
        .unwrap();
    assert_eq!(receive(&mut subscriber), b"\x90\x03\0\x01\x00");
    let mut publisher = connect(addr, b"burst-pub", 0);
    let mut frames = Vec::new();
    for id in 0..50000u32 {
        frames.extend_from_slice(b"\x30\x09\0\x03a/b");
        frames.extend_from_slice(&id.to_be_bytes());
    }
    publisher.write_all(&frames).unwrap();
    publisher.shutdown(std::net::Shutdown::Write).unwrap();
    let mut received = vec![0; frames.len()];
    subscriber.read_exact(&mut received).unwrap();
    assert!(received == frames, "publication sequence changed");
}

#[test]
fn zero_packet_identifiers_are_rejected() {
    let (_broker, addr) = start_broker(2);
    for (name, packet) in [
        (
            b"zero-sub".as_slice(),
            b"\x82\x08\0\0\0\x03a/b\x01".as_slice(),
        ),
        (
            b"zero-unsub".as_slice(),
            b"\xa2\x07\0\0\0\x03a/b".as_slice(),
        ),
    ] {
        let mut client = connect(addr, name, 0);
        client.write_all(packet).unwrap();
        let mut byte = [0; 1];
        assert_eq!(client.read(&mut byte).unwrap(), 0);
    }
}

#[test]
fn qos1_ack_is_delivered_after_publisher_half_closes() {
    let (_broker, addr) = start_broker(2);
    let mut subscriber = connect(addr, b"half-qos1-sub", 0);
    subscriber
        .write_all(b"\x82\x08\0\x01\0\x03a/b\x01")
        .unwrap();
    assert_eq!(receive(&mut subscriber), b"\x90\x03\0\x01\x01");
    let mut publisher = connect(addr, b"half-qos1-pub", 0);
    publisher.write_all(b"\x32\x09\0\x03a/b\0\x01hi").unwrap();
    publisher.shutdown(std::net::Shutdown::Write).unwrap();
    assert_eq!(receive(&mut publisher), b"\x40\x02\0\x01");
    let message = receive(&mut subscriber);
    assert_eq!(&message[9..], b"hi");
}

#[test]
fn qos1_duplicate_before_ack_does_not_disconnect_publisher() {
    let (_broker, addr) = start_broker(2);
    let mut subscriber = connect(addr, b"dup-sub", 0);
    subscriber
        .write_all(b"\x82\x08\0\x01\0\x03a/b\x01")
        .unwrap();
    assert_eq!(receive(&mut subscriber), b"\x90\x03\0\x01\x01");
    let mut publisher = connect(addr, b"dup-pub", 0);
    publisher
        .write_all(b"\x32\x09\0\x03a/b\0\x01hi\x3a\x09\0\x03a/b\0\x01hi")
        .unwrap();
    assert_eq!(receive(&mut publisher), b"\x40\x02\0\x01");
    let message = receive(&mut subscriber);
    assert_eq!(&message[9..], b"hi");
    publisher.write_all(b"\xc0\0").unwrap();
    assert_eq!(receive(&mut publisher), b"\xd0\0");
}

#[test]
fn experimental_qos2_publish_is_resumed_after_reconnect() {
    let (_broker, addr) = start_broker_with_options(2, None, 1, true);
    let mut publisher = connect_session(addr, b"qos2-source", 0, false, false);
    let original = b"\x34\x09\0\x03a/b\0\x01hi";
    publisher.write_all(original).unwrap();
    assert_eq!(receive(&mut publisher), b"\x50\x02\0\x01");
    publisher.write_all(b"\x3c\x09\0\x03a/b\0\x01hi").unwrap();
    assert_eq!(receive(&mut publisher), b"\x50\x02\0\x01");
    drop(publisher);
    let mut publisher = connect_session(addr, b"qos2-source", 0, false, true);
    publisher.write_all(b"\x62\x02\0\x01").unwrap();
    assert_eq!(receive(&mut publisher), b"\x70\x02\0\x01");
    publisher.write_all(b"\x62\x02\0\x01").unwrap();
    assert_eq!(receive(&mut publisher), b"\x70\x02\0\x01");
    publisher.write_all(original).unwrap();
    assert_eq!(receive(&mut publisher), b"\x50\x02\0\x01");
}

#[test]
fn qos2_without_opt_in_is_rejected() {
    let (_broker, addr) = start_broker(2);
    let mut publisher = connect(addr, b"qos2-disabled", 0);
    publisher.write_all(b"\x34\x09\0\x03a/b\0\x01hi").unwrap();
    let mut byte = [0; 1];
    assert_eq!(publisher.read(&mut byte).unwrap(), 0);
}

fn make_publish(header: u8, topic: &[u8], id: u16, payload: &[u8]) -> Vec<u8> {
    let mut packet = vec![header];
    let mut length = 2 + topic.len() + 2 + payload.len();
    loop {
        let mut byte = (length % 128) as u8;
        length /= 128;
        if length != 0 {
            byte |= 0x80;
        }
        packet.push(byte);
        if length == 0 {
            break;
        }
    }
    packet.extend_from_slice(&(topic.len() as u16).to_be_bytes());
    packet.extend_from_slice(topic);
    packet.extend_from_slice(&id.to_be_bytes());
    packet.extend_from_slice(payload);
    packet
}

#[test]
fn experimental_qos2_routes_once_to_persistent_qos1_subscribers() {
    let (_broker, addr) = start_broker_with_options(3, None, 1, true);
    for name in [b"q2-target-one".as_slice(), b"q2-target-two".as_slice()] {
        let mut subscriber = connect_session(addr, name, 0, false, false);
        subscriber
            .write_all(b"\x82\x08\0\x01\0\x03a/b\x01")
            .unwrap();
        assert_eq!(receive(&mut subscriber), b"\x90\x03\0\x01\x01");
        subscriber.write_all(b"\xe0\0").unwrap();
    }
    let mut publisher = connect_session(addr, b"q2-source", 0, false, false);
    publisher.write_all(b"\x34\x09\0\x03a/b\0\x01hi").unwrap();
    assert_eq!(receive(&mut publisher), b"\x50\x02\0\x01");
    drop(publisher);
    let mut publisher = connect_session(addr, b"q2-source", 0, false, true);
    publisher
        .write_all(b"\x62\x02\0\x01\x62\x02\0\x01")
        .unwrap();
    assert_eq!(receive(&mut publisher), b"\x70\x02\0\x01");
    assert_eq!(receive(&mut publisher), b"\x70\x02\0\x01");
    for name in [b"q2-target-one".as_slice(), b"q2-target-two".as_slice()] {
        let mut subscriber = connect_session(addr, name, 0, false, true);
        let message = receive(&mut subscriber);
        assert_eq!(message[0] & 0x06, 0x02);
        assert_eq!(&message[9..], b"hi");
        subscriber
            .write_all(&[0x40, 2, message[7], message[8], 0xc0, 0])
            .unwrap();
        assert_eq!(receive(&mut subscriber), b"\xd0\0");
        subscriber
            .set_read_timeout(Some(Duration::from_millis(100)))
            .unwrap();
        let mut byte = [0; 1];
        assert!(subscriber.read(&mut byte).is_err());
    }
}

#[test]
fn experimental_qos2_retries_full_persistent_recipient_without_false_pubrec() {
    let (_broker, addr) = start_broker_with_options(3, None, 1, true);
    let mut subscriber = connect_session(addr, b"q2-full-target", 0, false, false);
    subscriber
        .write_all(b"\x82\x08\0\x01\0\x03a/b\x01")
        .unwrap();
    assert_eq!(receive(&mut subscriber), b"\x90\x03\0\x01\x01");
    subscriber.write_all(b"\xe0\0").unwrap();
    drop(subscriber);
    let large = vec![b'z'; 1024 * 1024];
    let mut filler = connect(addr, b"q2-filler", 0);
    for id in 1..=3u16 {
        filler
            .write_all(&make_publish(0x32, b"a/b", id, &large))
            .unwrap();
        assert_eq!(receive(&mut filler), [0x40, 2, 0, id as u8]);
    }
    let mut publisher = connect_session(addr, b"q2-full-source", 0, false, false);
    publisher
        .write_all(&make_publish(0x34, b"a/b", 9, &large))
        .unwrap();
    let mut byte = [0; 1];
    assert_eq!(
        publisher.read(&mut byte).unwrap(),
        0,
        "full recipient must prevent PUBREC"
    );
    let mut subscriber = connect_session(addr, b"q2-full-target", 0, false, true);
    for _ in 0..3 {
        let delivered = receive(&mut subscriber);
        assert_eq!(delivered.len(), large.len() + 11);
        subscriber
            .write_all(&[0x40, 2, delivered[9], delivered[10]])
            .unwrap();
    }
    subscriber.write_all(b"\xc0\0").unwrap();
    assert_eq!(receive(&mut subscriber), b"\xd0\0");
    let mut publisher = connect_session(addr, b"q2-full-source", 0, false, true);
    publisher
        .write_all(&make_publish(0x3c, b"a/b", 9, &large))
        .unwrap();
    assert_eq!(receive(&mut publisher), b"\x50\x02\0\x09");
    publisher.write_all(b"\x62\x02\0\x09").unwrap();
    assert_eq!(receive(&mut publisher), b"\x70\x02\0\x09");
    let delivered = receive(&mut subscriber);
    assert_eq!(delivered.len(), large.len() + 11);
    assert_eq!(&delivered[11..], &large);
}

#[test]
fn experimental_qos2_end_to_end_reconnects_in_both_delivery_phases() {
    let (_broker, addr) = start_broker_with_options(3, None, 1, true);
    let mut subscriber = connect_session(addr, b"q2-both-target", 0, false, false);
    subscriber
        .write_all(b"\x82\x08\0\x01\0\x03a/b\x02")
        .unwrap();
    assert_eq!(receive(&mut subscriber), b"\x90\x03\0\x01\x02");
    let mut publisher = connect_session(addr, b"q2-both-source", 0, false, false);
    publisher.write_all(b"\x34\x09\0\x03a/b\0\x09hi").unwrap();
    assert_eq!(receive(&mut publisher), b"\x50\x02\0\x09");
    publisher.write_all(b"\x62\x02\0\x09").unwrap();
    assert_eq!(receive(&mut publisher), b"\x70\x02\0\x09");
    let initial = receive(&mut subscriber);
    assert_eq!(initial[0], 0x34);
    assert_eq!(&initial[9..], b"hi");
    let pid = [initial[7], initial[8]];
    drop(subscriber);

    let mut subscriber = connect_session(addr, b"q2-both-target", 0, false, true);
    let replay = receive(&mut subscriber);
    assert_eq!(replay[0], 0x3c);
    assert_eq!(&replay[2..], &initial[2..]);
    subscriber
        .write_all(&[0x50, 2, pid[0], pid[1], 0x50, 2, pid[0], pid[1]])
        .unwrap();
    assert_eq!(receive(&mut subscriber), [0x62, 2, pid[0], pid[1]]);
    assert_eq!(receive(&mut subscriber), [0x62, 2, pid[0], pid[1]]);
    drop(subscriber);

    let mut subscriber = connect_session(addr, b"q2-both-target", 0, false, true);
    assert_eq!(receive(&mut subscriber), [0x62, 2, pid[0], pid[1]]);
    subscriber
        .write_all(&[0x70, 2, pid[0], pid[1], 0xc0, 0])
        .unwrap();
    assert_eq!(receive(&mut subscriber), b"\xd0\0");
    drop(subscriber);
    let mut subscriber = connect_session(addr, b"q2-both-target", 0, false, true);
    subscriber
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    let mut byte = [0; 1];
    assert!(subscriber.read(&mut byte).is_err());
}

#[test]
fn experimental_qos2_subscription_obeys_published_qos() {
    let (_broker, addr) = start_broker_with_options(2, None, 1, true);
    let mut subscriber = connect_session(addr, b"q2-mixed-target", 0, false, false);
    subscriber
        .write_all(b"\x82\x08\0\x01\0\x03a/b\x02")
        .unwrap();
    assert_eq!(receive(&mut subscriber), b"\x90\x03\0\x01\x02");
    let mut publisher = connect(addr, b"q2-mixed-source", 0);
    publisher.write_all(b"\x32\x09\0\x03a/b\0\x01hi").unwrap();
    assert_eq!(receive(&mut publisher), b"\x40\x02\0\x01");
    let message = receive(&mut subscriber);
    assert_eq!(message[0] & 0x06, 0x02);
    assert_eq!(&message[9..], b"hi");
    subscriber
        .write_all(&[0x40, 2, message[7], message[8]])
        .unwrap();
}

#[test]
fn experimental_qos2_retained_message_replays_with_retained_flag() {
    let (_broker, addr) = start_broker_with_options(2, None, 1, true);
    let mut publisher = connect(addr, b"q2-retained-pub", 0);
    publisher.write_all(b"\x35\x09\0\x03a/b\0\x01hi").unwrap();
    assert_eq!(receive(&mut publisher), b"\x50\x02\0\x01");
    publisher.write_all(b"\x62\x02\0\x01").unwrap();
    assert_eq!(receive(&mut publisher), b"\x70\x02\0\x01");
    let mut subscriber = connect_session(addr, b"q2-retained-sub", 0, false, false);
    subscriber
        .write_all(b"\x82\x08\0\x01\0\x03a/b\x02")
        .unwrap();
    assert_eq!(receive(&mut subscriber), b"\x90\x03\0\x01\x02");
    let message = receive(&mut subscriber);
    assert_eq!(message[0], 0x35);
    assert_eq!(&message[9..], b"hi");
    subscriber
        .write_all(&[0x50, 2, message[7], message[8]])
        .unwrap();
    assert_eq!(receive(&mut subscriber), [0x62, 2, message[7], message[8]]);
    subscriber
        .write_all(&[0x70, 2, message[7], message[8]])
        .unwrap();
}

#[test]
fn experimental_qos2_does_not_route_to_a_recreated_session() {
    let (_broker, addr) = start_broker_with_options(2, None, 1, true);
    let mut subscriber = connect_session(addr, b"q2-recreated", 0, false, false);
    subscriber
        .write_all(b"\x82\x08\0\x01\0\x03a/b\x01")
        .unwrap();
    assert_eq!(receive(&mut subscriber), b"\x90\x03\0\x01\x01");
    let mut publisher = connect_session(addr, b"q2-recreated-pub", 0, false, false);
    publisher.write_all(b"\x34\x09\0\x03a/b\0\x01hi").unwrap();
    assert_eq!(receive(&mut publisher), b"\x50\x02\0\x01");
    let mut clean = connect_session(addr, b"q2-recreated", 0, true, false);
    clean.write_all(b"\xe0\0").unwrap();
    drop(clean);
    drop(subscriber);
    let mut subscriber = connect_session(addr, b"q2-recreated", 0, false, false);
    subscriber
        .write_all(b"\x82\x08\0\x01\0\x03a/b\x01")
        .unwrap();
    assert_eq!(receive(&mut subscriber), b"\x90\x03\0\x01\x01");
    publisher.write_all(b"\x62\x02\0\x01").unwrap();
    assert_eq!(receive(&mut publisher), b"\x70\x02\0\x01");
    subscriber
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    let mut byte = [0; 1];
    assert!(subscriber.read(&mut byte).is_err());
}

#[test]
fn experimental_qos2_routes_to_clean_subscribers_at_each_qos() {
    let (_broker, addr) = start_broker_with_options(3, None, 1, true);
    let mut subscribers = Vec::new();
    for (name, qos) in [
        (b"q2-clean-zero".as_slice(), 0u8),
        (b"q2-clean-one".as_slice(), 1),
        (b"q2-clean-two".as_slice(), 2),
    ] {
        let mut subscriber = connect(addr, name, 0);
        subscriber
            .write_all(&[0x82, 8, 0, 1, 0, 3, b'a', b'/', b'b', qos])
            .unwrap();
        assert_eq!(receive(&mut subscriber), [0x90, 3, 0, 1, qos]);
        subscribers.push((subscriber, qos));
    }
    let mut publisher = connect_session(addr, b"q2-clean-source", 0, false, false);
    publisher.write_all(b"\x34\x09\0\x03a/b\0\x01hi").unwrap();
    assert_eq!(receive(&mut publisher), b"\x50\x02\0\x01");
    publisher.write_all(b"\x62\x02\0\x01").unwrap();
    assert_eq!(receive(&mut publisher), b"\x70\x02\0\x01");
    for (mut subscriber, qos) in subscribers {
        let message = receive(&mut subscriber);
        assert_eq!((message[0] >> 1) & 3, qos);
        if qos == 0 {
            assert_eq!(&message[7..], b"hi");
        } else {
            assert_eq!(&message[9..], b"hi");
            let pid = [message[7], message[8]];
            if qos == 1 {
                subscriber.write_all(&[0x40, 2, pid[0], pid[1]]).unwrap();
            } else {
                subscriber.write_all(&[0x50, 2, pid[0], pid[1]]).unwrap();
                assert_eq!(receive(&mut subscriber), [0x62, 2, pid[0], pid[1]]);
                subscriber.write_all(&[0x70, 2, pid[0], pid[1]]).unwrap();
            }
        }
    }
}

#[test]
fn qos2_clean_publisher_disconnect_after_pubrec_keeps_offline_delivery() {
    let (_broker, addr) = start_broker_with_options(2, None, 1, true);
    let mut subscriber = connect_session(addr, b"q2-offline-owner", 0, false, false);
    subscriber
        .write_all(b"\x82\x08\0\x01\0\x03a/b\x02")
        .unwrap();
    assert_eq!(receive(&mut subscriber), b"\x90\x03\0\x01\x02");
    subscriber.write_all(b"\xe0\0").unwrap();
    drop(subscriber);
    let mut publisher = connect(addr, b"q2-clean-owner", 0);
    publisher.write_all(b"\x34\x09\0\x03a/b\0\x01hi").unwrap();
    assert_eq!(receive(&mut publisher), b"\x50\x02\0\x01");
    drop(publisher); // no PUBREL: clean publisher session is destroyed.
    let mut subscriber = connect_session(addr, b"q2-offline-owner", 0, false, true);
    let message = receive(&mut subscriber);
    assert_eq!(message[0], 0x34);
    assert_eq!(&message[9..], b"hi");
    subscriber
        .write_all(&[0x50, 2, message[7], message[8]])
        .unwrap();
    assert_eq!(receive(&mut subscriber), [0x62, 2, message[7], message[8]]);
    subscriber
        .write_all(&[0x70, 2, message[7], message[8]])
        .unwrap();
}

#[test]
fn qos2_partial_fanout_retry_does_not_duplicate_accepted_persistent_target() {
    let (_broker, addr) = start_broker_with_options(3, None, 1, true);
    let mut full = connect_session(addr, b"partial-full", 0, false, false);
    full.write_all(b"\x82\x08\0\x01\0\x03a/b\x01").unwrap();
    assert_eq!(receive(&mut full), b"\x90\x03\0\x01\x01");
    full.write_all(b"\xe0\0").unwrap();
    drop(full);
    let large = vec![b'z'; 1024 * 1024];
    let mut filler = connect(addr, b"partial-filler", 0);
    for id in 1..=3u16 {
        filler
            .write_all(&make_publish(0x32, b"a/b", id, &large))
            .unwrap();
        assert_eq!(receive(&mut filler), [0x40, 2, 0, id as u8]);
    }
    let mut other = connect_session(addr, b"partial-other", 0, false, false);
    other.write_all(b"\x82\x08\0\x01\0\x03a/b\x01").unwrap();
    assert_eq!(receive(&mut other), b"\x90\x03\0\x01\x01");
    other.write_all(b"\xe0\0").unwrap();
    drop(other);

    let mut publisher = connect_session(addr, b"partial-source", 0, false, false);
    publisher
        .write_all(&make_publish(0x34, b"a/b", 9, &large))
        .unwrap();
    let mut byte = [0; 1];
    assert_eq!(
        publisher.read(&mut byte).unwrap(),
        0,
        "partial fanout must not emit PUBREC"
    );

    let mut full = connect_session(addr, b"partial-full", 0, false, true);
    for _ in 0..3 {
        let message = receive(&mut full);
        full.write_all(&[0x40, 2, message[9], message[10]]).unwrap();
    }
    full.write_all(b"\xc0\0").unwrap();
    assert_eq!(receive(&mut full), b"\xd0\0");
    let mut publisher = connect_session(addr, b"partial-source", 0, false, true);
    publisher
        .write_all(&make_publish(0x3c, b"a/b", 9, &large))
        .unwrap();
    assert_eq!(receive(&mut publisher), b"\x50\x02\0\x09");
    publisher.write_all(b"\x62\x02\0\x09").unwrap();
    assert_eq!(receive(&mut publisher), b"\x70\x02\0\x09");
    let message = receive(&mut full);
    assert_eq!(&message[11..], &large);
    let mut other = connect_session(addr, b"partial-other", 0, false, true);
    let message = receive(&mut other);
    assert_eq!(&message[11..], &large);
    other
        .write_all(&[0x40, 2, message[9], message[10], 0xc0, 0])
        .unwrap();
    assert_eq!(receive(&mut other), b"\xd0\0");
    other
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    assert!(
        other.read(&mut byte).is_err(),
        "accepted target must not be duplicated on retry"
    );
}

#[test]
fn qos2_pubrec_order_follows_publish_order_for_clean_recipients() {
    let (_broker, addr) = start_broker_with_options(3, None, 1, true);
    let mut subscriber = connect(addr, b"q2-order-sub", 0);
    subscriber
        .write_all(b"\x82\x08\0\x01\0\x03a/b\x02")
        .unwrap();
    assert_eq!(receive(&mut subscriber), b"\x90\x03\0\x01\x02");
    let mut publisher = connect(addr, b"q2-order-pub", 0);
    publisher
        .write_all(b"\x34\x08\0\x03a/b\0\x01a\x34\x08\0\x03a/b\0\x02b")
        .unwrap();
    assert_eq!(receive(&mut publisher), b"\x50\x02\0\x01");
    assert_eq!(receive(&mut publisher), b"\x50\x02\0\x02");
    let first = receive(&mut subscriber);
    let second = receive(&mut subscriber);
    assert_eq!(&first[9..], b"a");
    assert_eq!(&second[9..], b"b");
}

#[test]
fn anonymous_clean_client_ids_are_unique_under_concurrent_connections() {
    let (_broker, addr) = start_broker(3);
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(24));
    let mut threads = Vec::new();
    for _ in 0..24 {
        let barrier = barrier.clone();
        threads.push(std::thread::spawn(move || {
            let mut client = connect_session(addr, b"", 0, true, false);
            barrier.wait();
            client.write_all(b"\xc0\0").unwrap();
            assert_eq!(receive(&mut client), b"\xd0\0");
        }));
    }
    for thread in threads {
        thread.join().unwrap();
    }
}

#[test]
fn anonymous_persistent_client_id_receives_identifier_rejected() {
    let (_broker, addr) = start_broker(2);
    let mut client = TcpStream::connect(addr).unwrap();
    client
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    client
        .write_all(b"\x10\x0c\0\x04MQTT\x04\0\0\0\0\0")
        .unwrap();
    assert_eq!(receive(&mut client), b"\x20\x02\0\x02");
    let mut byte = [0; 1];
    assert_eq!(client.read(&mut byte).unwrap(), 0);
}

#[test]
fn qos2_back_to_back_duplicate_publishes_each_receive_pubrec() {
    let (_broker, addr) = start_broker_with_options(2, None, 1, true);
    let mut subscriber = connect(addr, b"q2-pending-dup-sub", 0);
    subscriber
        .write_all(b"\x82\x08\0\x01\0\x03a/b\x02")
        .unwrap();
    assert_eq!(receive(&mut subscriber), b"\x90\x03\0\x01\x02");
    let mut publisher = connect(addr, b"q2-pending-dup-pub", 0);
    publisher
        .write_all(b"\x34\x09\0\x03a/b\0\x01hi\x3c\x09\0\x03a/b\0\x01hi")
        .unwrap();
    assert_eq!(receive(&mut publisher), b"\x50\x02\0\x01");
    assert_eq!(receive(&mut publisher), b"\x50\x02\0\x01");
    let message = receive(&mut subscriber);
    assert_eq!(&message[9..], b"hi");
    subscriber
        .write_all(&[0x50, 2, message[7], message[8]])
        .unwrap();
    assert_eq!(receive(&mut subscriber), [0x62, 2, message[7], message[8]]);
    subscriber
        .write_all(&[0x70, 2, message[7], message[8], 0xc0, 0])
        .unwrap();
    assert_eq!(receive(&mut subscriber), b"\xd0\0");
    subscriber
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    let mut byte = [0; 1];
    assert!(subscriber.read(&mut byte).is_err());
}

#[test]
fn qos2_repeated_publisher_reconnect_delivers_once() {
    let (_broker, addr) = start_broker_with_options(3, None, 1, true);
    let mut subscriber = connect(addr, b"q2-reconnect-stress-target", 0);
    subscriber
        .write_all(b"\x82\x08\0\x01\0\x03a/b\x02")
        .unwrap();
    assert_eq!(receive(&mut subscriber), b"\x90\x03\0\x01\x02");
    let mut publisher = connect_session(addr, b"q2-reconnect-stress-source", 0, false, false);
    for sequence in 1u16..=32 {
        publisher
            .write_all(&make_publish(
                0x34,
                b"a/b",
                sequence,
                &sequence.to_be_bytes(),
            ))
            .unwrap();
        drop(publisher);
        publisher = connect_session(addr, b"q2-reconnect-stress-source", 0, false, true);
        publisher
            .write_all(&make_publish(
                0x3c,
                b"a/b",
                sequence,
                &sequence.to_be_bytes(),
            ))
            .unwrap();
        let [hi, lo] = sequence.to_be_bytes();
        assert_eq!(receive(&mut publisher), [0x50, 2, hi, lo]);
        publisher.write_all(&[0x62, 2, hi, lo]).unwrap();
        assert_eq!(receive(&mut publisher), [0x70, 2, hi, lo]);
        let delivered = receive(&mut subscriber);
        assert_eq!(delivered[0], 0x34);
        assert_eq!(&delivered[9..], &sequence.to_be_bytes());
        let pid = [delivered[7], delivered[8]];
        subscriber.write_all(&[0x50, 2, pid[0], pid[1]]).unwrap();
        assert_eq!(receive(&mut subscriber), [0x62, 2, pid[0], pid[1]]);
        subscriber.write_all(&[0x70, 2, pid[0], pid[1]]).unwrap();
    }
    subscriber
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    let mut byte = [0; 1];
    assert!(subscriber.read(&mut byte).is_err());
}

#[test]
fn qos2_retained_snapshot_restores_after_broker_restart() {
    let directory =
        std::env::temp_dir().join(format!("localbro-qos2-retained-{}", std::process::id()));
    let (broker, addr) = start_broker_with_options(2, Some(&directory), 1, true);
    let mut publisher = connect(addr, b"q2-snapshot-source", 0);
    publisher.write_all(b"\x35\x09\0\x03a/b\0\x01hi").unwrap();
    assert_eq!(receive(&mut publisher), b"\x50\x02\0\x01");
    publisher.write_all(b"\x62\x02\0\x01").unwrap();
    assert_eq!(receive(&mut publisher), b"\x70\x02\0\x01");
    let snapshot = directory.join("retained.bin");
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !snapshot.exists() {
        assert!(std::time::Instant::now() < deadline);
        thread::sleep(Duration::from_millis(20));
    }
    drop(broker);
    drop(publisher);
    let (broker, addr) = start_broker_with_options(2, Some(&directory), 1, true);
    let mut subscriber = connect(addr, b"q2-snapshot-target", 0);
    subscriber
        .write_all(b"\x82\x08\0\x01\0\x03a/b\x02")
        .unwrap();
    assert_eq!(receive(&mut subscriber), b"\x90\x03\0\x01\x02");
    let message = receive(&mut subscriber);
    assert_eq!(message[0], 0x35);
    assert_eq!(&message[9..], b"hi");
    drop(subscriber);
    drop(broker);
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn qos2_publisher_reconnect_after_pubrel_resends_pubcomp_without_redelivery() {
    let (_broker, addr) = start_broker_with_options(3, None, 1, true);
    let mut subscriber = connect_session(addr, b"q2-rel-target", 0, false, false);
    subscriber
        .write_all(b"\x82\x08\0\x01\0\x03a/b\x02")
        .unwrap();
    assert_eq!(receive(&mut subscriber), b"\x90\x03\0\x01\x02");
    subscriber.write_all(b"\xe0\0").unwrap();
    drop(subscriber);
    let mut publisher = connect_session(addr, b"q2-rel-source", 0, false, false);
    publisher.write_all(b"\x34\x09\0\x03a/b\0\x07hi").unwrap();
    assert_eq!(receive(&mut publisher), b"\x50\x02\0\x07");
    publisher.write_all(b"\x62\x02\0\x07").unwrap();
    drop(publisher); // PUBCOMP may or may not have reached the old socket.
    let mut publisher = connect_session(addr, b"q2-rel-source", 0, false, true);
    publisher.write_all(b"\x62\x02\0\x07").unwrap();
    assert_eq!(receive(&mut publisher), b"\x70\x02\0\x07");
    let mut subscriber = connect_session(addr, b"q2-rel-target", 0, false, true);
    let message = receive(&mut subscriber);
    assert_eq!(&message[9..], b"hi");
    subscriber
        .write_all(&[0x50, 2, message[7], message[8]])
        .unwrap();
    assert_eq!(receive(&mut subscriber), [0x62, 2, message[7], message[8]]);
    subscriber
        .write_all(&[0x70, 2, message[7], message[8], 0xc0, 0])
        .unwrap();
    assert_eq!(receive(&mut subscriber), b"\xd0\0");
    subscriber
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    let mut byte = [0; 1];
    assert!(subscriber.read(&mut byte).is_err());
}

#[test]
fn qos2_subscription_is_not_granted_without_opt_in() {
    let (_broker, addr) = start_broker(2);
    let mut subscriber = connect(addr, b"q2-disabled-sub", 0);
    subscriber
        .write_all(b"\x82\x08\0\x01\0\x03a/b\x02")
        .unwrap();
    assert_eq!(receive(&mut subscriber), b"\x90\x03\0\x01\x80");
}

#[cfg(feature = "security-preparation")]
fn auth_connect_packet(id: &str, clean: bool, username: &str, password: &str) -> Vec<u8> {
    let mut body = b"\0\x04MQTT\x04".to_vec();
    body.push(0xc0 | if clean { 2 } else { 0 });
    body.extend_from_slice(&0u16.to_be_bytes());
    for value in [id, username, password] {
        body.extend_from_slice(&(value.len() as u16).to_be_bytes());
        body.extend_from_slice(value.as_bytes());
    }
    assert!(body.len() < 128);
    let mut packet = vec![0x10, body.len() as u8];
    packet.extend_from_slice(&body);
    packet
}

#[cfg(feature = "security-preparation")]
fn start_auth_broker(directory: &std::path::Path) -> (Broker, SocketAddr) {
    start_auth_broker_with_qos2(directory, false)
}
#[cfg(feature = "security-preparation")]
fn start_auth_broker_with_qos2(directory: &std::path::Path, qos2: bool) -> (Broker, SocketAddr) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_localbro-reactor-experiment"))
        .args(["127.0.0.1:0", "2"])
        .env("LOCALBRO_EXPERIMENTAL_AUTH", "1")
        .env("LOCALBRO_EXPERIMENTAL_MQTT5", "1")
        .env("LOCALBRO_AUTH_PASSWORDS", directory.join("passwords.txt"))
        .env("LOCALBRO_AUTH_ACL", directory.join("acl.txt"))
        .env_remove("LOCALBRO_AUTH_ALLOW_ANONYMOUS")
        .env(
            "LOCALBRO_EXPERIMENTAL_QOS2_INBOUND",
            if qos2 { "1" } else { "0" },
        )
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stderr = BufReader::new(child.stderr.take().unwrap());
    let mut line = String::new();
    assert_ne!(
        stderr.read_line(&mut line).unwrap(),
        0,
        "auth broker failed to start"
    );
    let address = line
        .split_once(" on ")
        .unwrap()
        .1
        .split_once(", ")
        .unwrap()
        .0;
    let addr = address.parse().unwrap();
    (
        Broker {
            child,
            _stderr: stderr,
        },
        addr,
    )
}

#[cfg(feature = "security-preparation")]
fn auth_socket(
    addr: SocketAddr,
    id: &str,
    clean: bool,
    username: &str,
    password: &str,
) -> TcpStream {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream
        .write_all(&auth_connect_packet(id, clean, username, password))
        .unwrap();
    stream
}

#[cfg(feature = "security-preparation")]
#[test]
fn auth_acl_pipeline_and_session_owner_are_fail_closed() {
    use bro_core::broker::auth::PasswordAuthProvider;
    let directory =
        std::env::temp_dir().join(format!("localbro-auth-network-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let alice = PasswordAuthProvider::hash_password("alice-pass").unwrap();
    let bob = PasswordAuthProvider::hash_password("bob-pass").unwrap();
    std::fs::write(
        directory.join("passwords.txt"),
        format!("alice:{alice}\nbob:{bob}\n"),
    )
    .unwrap();
    std::fs::write(directory.join("acl.txt"), "user alice topic allowed/# permission readwrite\nuser bob topic allowed/# permission readwrite\n").unwrap();
    let (broker, addr) = start_auth_broker(&directory);

    for (password, success) in [("bad", false), ("alice-pass", true)] {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut bytes = auth_connect_packet("v5-auth", true, "alice", password);
        bytes[8] = 5;
        bytes.insert(12, 0);
        bytes[1] += 1;
        bytes.extend_from_slice(b"\x32\x0f\0\x09allowed/a\0\x01\0x");
        stream.write_all(&bytes).unwrap();
        if success {
            assert_eq!(receive(&mut stream), b"\x20\x08\0\0\x05\x24\x01\x22\0\x10");
            assert_eq!(receive(&mut stream), b"\x40\x02\0\x01");
        } else {
            assert_eq!(receive(&mut stream), b"\x20\x03\0\x87\0");
        }
    }

    let mut denied_will = TcpStream::connect(addr).unwrap();
    denied_will
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut bad = auth_connect_packet("dev", true, "alice", "alice-pass");
    bad[9] |= 4;
    bad.splice(17..17, [0, 1, b'x', 0, 1, b'y']);
    bad[1] += 6;
    denied_will.write_all(&bad).unwrap();
    assert_eq!(receive(&mut denied_will), [32, 2, 0, 5]);

    // A failed CONNECT may be followed immediately by a retained PUBLISH, but
    // that publication must never be processed after authentication fails.
    let mut denied = TcpStream::connect(addr).unwrap();
    denied
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut bytes = auth_connect_packet("bad", true, "alice", "wrong");
    bytes.extend_from_slice(b"\x31\x0f\0\x0callowed/testx");
    denied.write_all(&bytes).unwrap();
    assert_eq!(receive(&mut denied), b"\x20\x02\0\x05");
    let mut byte = [0; 1];
    assert_eq!(denied.read(&mut byte).unwrap(), 0);

    // Successful clients may pipeline SUBSCRIBE before CONNACK.
    let mut alice_client = TcpStream::connect(addr).unwrap();
    alice_client
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut bytes = auth_connect_packet("owned", false, "alice", "alice-pass");
    bytes.extend_from_slice(b"\x82\x11\0\x01\0\x0callowed/test\x01");
    alice_client.write_all(&bytes).unwrap();
    assert_eq!(receive(&mut alice_client), b"\x20\x02\0\0");
    assert_eq!(receive(&mut alice_client), b"\x90\x03\0\x01\x01");
    alice_client
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    assert!(
        alice_client.read(&mut byte).is_err(),
        "failed authentication must not write retained message"
    );
    alice_client
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    alice_client
        .write_all(b"\x82\x11\0\x02\0\x0cblocked/test\x01")
        .unwrap();
    assert_eq!(receive(&mut alice_client), b"\x90\x03\0\x02\x80");

    let mut bob_client = auth_socket(addr, "owned", true, "bob", "bob-pass");
    assert_eq!(receive(&mut bob_client), b"\x20\x02\0\x05");
    alice_client.write_all(b"\xc0\0").unwrap();
    assert_eq!(receive(&mut alice_client), b"\xd0\0");

    let mut writer = auth_socket(addr, "writer", true, "alice", "alice-pass");
    assert_eq!(receive(&mut writer), b"\x20\x02\0\0");
    writer.write_all(b"\x30\x0f\0\x0cblocked/testx").unwrap();
    assert_eq!(
        writer.read(&mut byte).unwrap(),
        0,
        "unauthorized publication must close connection"
    );

    drop(writer);
    drop(bob_client);
    drop(alice_client);
    drop(denied);
    drop(broker);
    std::fs::remove_dir_all(directory).unwrap();
}

#[cfg(feature = "security-preparation")]
fn subscribe_filter(id: u16, filter: &str, qos: u8) -> Vec<u8> {
    let mut body = id.to_be_bytes().to_vec();
    body.extend_from_slice(&(filter.len() as u16).to_be_bytes());
    body.extend_from_slice(filter.as_bytes());
    body.push(qos);
    assert!(body.len() < 128);
    let mut packet = vec![0x82, body.len() as u8];
    packet.extend_from_slice(&body);
    packet
}

#[cfg(feature = "security-preparation")]
fn ack_publish(stream: &mut TcpStream, packet: &[u8]) {
    let mut pos = 1;
    while packet[pos] & 0x80 != 0 {
        pos += 1;
    }
    pos += 1;
    let topic_len = u16::from_be_bytes([packet[pos], packet[pos + 1]]) as usize;
    let pid = pos + 2 + topic_len;
    stream
        .write_all(&[0x40, 2, packet[pid], packet[pid + 1]])
        .unwrap();
}

#[cfg(feature = "security-preparation")]
#[test]
fn acl_deny_overrides_wildcards_for_live_retained_offline_and_qos2() {
    use bro_core::broker::auth::PasswordAuthProvider;
    let directory =
        std::env::temp_dir().join(format!("localbro-auth-acl-specific-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let reader = PasswordAuthProvider::hash_password("reader-pass").unwrap();
    let writer = PasswordAuthProvider::hash_password("writer-pass").unwrap();
    std::fs::write(
        directory.join("passwords.txt"),
        format!("reader:{reader}\nwriter:{writer}\n"),
    )
    .unwrap();
    std::fs::write(directory.join("acl.txt"), "user reader topic foo/# permission read\nuser reader topic foo/secret permission deny\nuser writer topic # permission readwrite\n").unwrap();
    let (broker, addr) = start_auth_broker_with_qos2(&directory, true);
    let mut publisher = auth_socket(addr, "acl-writer", true, "writer", "writer-pass");
    assert_eq!(receive(&mut publisher), b"\x20\x02\0\0");
    for (id, topic, payload) in [
        (1, b"foo/open".as_slice(), b"retained-open".as_slice()),
        (2, b"foo/secret".as_slice(), b"retained-secret".as_slice()),
    ] {
        publisher
            .write_all(&make_publish(0x33, topic, id, payload))
            .unwrap();
        assert_eq!(receive(&mut publisher), [0x40, 2, 0, id as u8]);
    }
    let mut subscriber = auth_socket(addr, "acl-reader", false, "reader", "reader-pass");
    assert_eq!(receive(&mut subscriber), b"\x20\x02\0\0");
    for (id, filter) in [(1, "foo/#"), (2, "foo/+")] {
        subscriber
            .write_all(&subscribe_filter(id, filter, 1))
            .unwrap();
        assert_eq!(receive(&mut subscriber), [0x90, 3, 0, id as u8, 1]);
        let retained = receive(&mut subscriber);
        assert!(retained.ends_with(b"retained-open"));
        ack_publish(&mut subscriber, &retained);
    }
    subscriber
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    let mut byte = [0; 1];
    assert!(
        subscriber.read(&mut byte).is_err(),
        "denied retained must not leak"
    );
    subscriber
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    for (id, topic, payload) in [
        (3, b"foo/open".as_slice(), b"live-open".as_slice()),
        (4, b"foo/secret".as_slice(), b"live-secret".as_slice()),
    ] {
        publisher
            .write_all(&make_publish(0x32, topic, id, payload))
            .unwrap();
        assert_eq!(receive(&mut publisher), [0x40, 2, 0, id as u8]);
    }
    let live = receive(&mut subscriber);
    assert!(live.ends_with(b"live-open"));
    ack_publish(&mut subscriber, &live);
    subscriber
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    assert!(
        subscriber.read(&mut byte).is_err(),
        "denied live topic must not leak"
    );
    subscriber
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    subscriber.write_all(b"\xe0\0").unwrap();
    drop(subscriber);
    for (id, topic, payload) in [
        (5, b"foo/open".as_slice(), b"offline-open".as_slice()),
        (6, b"foo/secret".as_slice(), b"offline-secret".as_slice()),
    ] {
        publisher
            .write_all(&make_publish(0x32, topic, id, payload))
            .unwrap();
        assert_eq!(receive(&mut publisher), [0x40, 2, 0, id as u8]);
    }
    let mut subscriber = auth_socket(addr, "acl-reader", false, "reader", "reader-pass");
    assert_eq!(receive(&mut subscriber), b"\x20\x02\x01\0");
    let offline = receive(&mut subscriber);
    assert!(offline.ends_with(b"offline-open"));
    ack_publish(&mut subscriber, &offline);
    subscriber
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    assert!(
        subscriber.read(&mut byte).is_err(),
        "denied offline topic must not leak"
    );
    subscriber
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    for (id, topic, payload) in [
        (7, b"foo/open".as_slice(), b"q2-open".as_slice()),
        (8, b"foo/secret".as_slice(), b"q2-secret".as_slice()),
    ] {
        publisher
            .write_all(&make_publish(0x34, topic, id, payload))
            .unwrap();
        assert_eq!(receive(&mut publisher), [0x50, 2, 0, id as u8]);
        publisher.write_all(&[0x62, 2, 0, id as u8]).unwrap();
        assert_eq!(receive(&mut publisher), [0x70, 2, 0, id as u8]);
    }
    let q2 = receive(&mut subscriber);
    assert!(q2.ends_with(b"q2-open"));
    ack_publish(&mut subscriber, &q2);
    subscriber
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    assert!(
        subscriber.read(&mut byte).is_err(),
        "denied qos2 topic must not leak"
    );
    drop(subscriber);
    drop(publisher);
    drop(broker);
    std::fs::remove_dir_all(directory).unwrap();
}

#[cfg(feature = "security-preparation")]
#[test]
fn tls_listener_enforces_same_authentication_and_acl() {
    use bro_core::broker::auth::PasswordAuthProvider;
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, ServerName};
    let directory = std::env::temp_dir().join(format!("localbro-auth-tls-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let cert = directory.join("cert.pem");
    let key = directory.join("key.pem");
    let status = Command::new("openssl")
        .args([
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=DNS:localhost",
            "-addext",
            "basicConstraints=critical,CA:FALSE",
            "-keyout",
        ])
        .arg(&key)
        .arg("-out")
        .arg(&cert)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .unwrap();
    assert!(status.success());
    let hash = PasswordAuthProvider::hash_password("tls-pass").unwrap();
    std::fs::write(directory.join("passwords.txt"), format!("alice:{hash}\n")).unwrap();
    std::fs::write(
        directory.join("acl.txt"),
        "user alice topic allowed/# permission readwrite\n",
    )
    .unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_localbro-reactor-experiment"))
        .args(["127.0.0.1:0", "2"])
        .env("LOCALBRO_EXPERIMENTAL_AUTH", "1")
        .env("LOCALBRO_AUTH_PASSWORDS", directory.join("passwords.txt"))
        .env("LOCALBRO_AUTH_ACL", directory.join("acl.txt"))
        .env_remove("LOCALBRO_AUTH_ALLOW_ANONYMOUS")
        .env("LOCALBRO_EXPERIMENTAL_TLS_AUTHENTICATED", "1")
        .env_remove("LOCALBRO_EXPERIMENTAL_TLS_ANONYMOUS")
        .env("LOCALBRO_TLS_CERT", &cert)
        .env("LOCALBRO_TLS_KEY", &key)
        .env("LOCALBRO_TLS_BIND", "127.0.0.1:0")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stderr = BufReader::new(child.stderr.take().unwrap());
    let mut line = String::new();
    assert_ne!(stderr.read_line(&mut line).unwrap(), 0);
    assert!(line.contains("Experimental MQTT"), "{line}");
    line.clear();
    assert_ne!(stderr.read_line(&mut line).unwrap(), 0);
    let addr: SocketAddr = line
        .split_once(" on ")
        .unwrap()
        .1
        .split_once(';')
        .unwrap()
        .0
        .parse()
        .unwrap();
    let broker = Broker {
        child,
        _stderr: stderr,
    };
    let cert_data = std::fs::read(&cert).unwrap();
    let der = CertificateDer::pem_slice_iter(&cert_data)
        .next()
        .unwrap()
        .unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(der).unwrap();
    let provider = std::sync::Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connect_tls = || {
        let socket = TcpStream::connect(addr).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let conn = rustls::ClientConnection::new(
            std::sync::Arc::new(config.clone()),
            ServerName::try_from("localhost").unwrap().to_owned(),
        )
        .unwrap();
        rustls::StreamOwned::new(conn, socket)
    };
    let mut bad = connect_tls();
    bad.write_all(&auth_connect_packet("tls-bad", true, "alice", "wrong"))
        .unwrap();
    assert_eq!(receive(&mut bad), b"\x20\x02\0\x05");
    let mut good = connect_tls();
    good.write_all(&auth_connect_packet("tls-good", true, "alice", "tls-pass"))
        .unwrap();
    assert_eq!(receive(&mut good), b"\x20\x02\0\0");
    good.write_all(&subscribe_filter(1, "blocked/test", 1))
        .unwrap();
    assert_eq!(receive(&mut good), b"\x90\x03\0\x01\x80");
    good.write_all(&subscribe_filter(2, "allowed/test", 1))
        .unwrap();
    assert_eq!(receive(&mut good), b"\x90\x03\0\x02\x01");
    drop(good);
    drop(bad);
    drop(broker);
    std::fs::remove_dir_all(directory).unwrap();
}

#[cfg(feature = "security-preparation")]
#[test]
fn auth_malformed_acl_fails_before_listening() {
    let directory =
        std::env::temp_dir().join(format!("localbro-auth-bad-acl-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    std::fs::write(directory.join("passwords.txt"), "alice:invalid-hash\n").unwrap();
    std::fs::write(
        directory.join("acl.txt"),
        "user alice topic # permission readwrite\nuser alice topic forbidden permission\n",
    )
    .unwrap();
    let result = Command::new(env!("CARGO_BIN_EXE_localbro-reactor-experiment"))
        .args(["127.0.0.1:0", "2"])
        .env("LOCALBRO_EXPERIMENTAL_AUTH", "1")
        .env("LOCALBRO_AUTH_PASSWORDS", directory.join("passwords.txt"))
        .env("LOCALBRO_AUTH_ACL", directory.join("acl.txt"))
        .env_remove("LOCALBRO_AUTH_ALLOW_ANONYMOUS")
        .output()
        .unwrap();
    assert!(!result.status.success());
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert!(stderr.contains("line 2"), "{stderr}");
    assert!(
        !stderr.contains("Experimental MQTT"),
        "listener must not start with invalid ACL"
    );
    std::fs::remove_dir_all(directory).unwrap();
}

#[cfg(feature = "security-preparation")]
#[test]
fn auth_acl_changes_take_effect_after_restart() {
    use bro_core::broker::auth::PasswordAuthProvider;
    let directory =
        std::env::temp_dir().join(format!("localbro-auth-restart-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let hash = PasswordAuthProvider::hash_password("reader-pass").unwrap();
    std::fs::write(directory.join("passwords.txt"), format!("reader:{hash}\n")).unwrap();
    std::fs::write(
        directory.join("acl.txt"),
        "user reader topic foo/# permission read\n",
    )
    .unwrap();
    let (broker, addr) = start_auth_broker(&directory);
    let mut reader = auth_socket(addr, "acl-restart", false, "reader", "reader-pass");
    assert_eq!(receive(&mut reader), b"\x20\x02\0\0");
    reader.write_all(&subscribe_filter(1, "foo/#", 1)).unwrap();
    assert_eq!(receive(&mut reader), b"\x90\x03\0\x01\x01");
    drop(reader);
    drop(broker);
    std::fs::write(
        directory.join("acl.txt"),
        "user reader topic foo/# permission deny\n",
    )
    .unwrap();
    let (broker, addr) = start_auth_broker(&directory);
    let mut reader = auth_socket(addr, "acl-restart", false, "reader", "reader-pass");
    assert_eq!(
        receive(&mut reader),
        b"\x20\x02\0\0",
        "memory sessions do not survive restart"
    );
    reader.write_all(&subscribe_filter(1, "foo/#", 1)).unwrap();
    assert_eq!(receive(&mut reader), b"\x90\x03\0\x01\x80");
    drop(reader);
    drop(broker);
    std::fs::remove_dir_all(directory).unwrap();
}

fn connect_v5(addr: SocketAddr, name: &str) -> TcpStream {
    connect_v5_with_qos2(addr, name, false)
}

fn connect_v5_with_qos2(addr: SocketAddr, name: &str, qos2: bool) -> TcpStream {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut body = b"\0\x04MQTT\x05\x02\0\0\0".to_vec();
    body.extend_from_slice(&(name.len() as u16).to_be_bytes());
    body.extend_from_slice(name.as_bytes());
    let mut packet = vec![0x10, body.len() as u8];
    packet.extend_from_slice(&body);
    stream.write_all(&packet).unwrap();
    if qos2 {
        assert_eq!(receive(&mut stream), b"\x20\x06\0\0\x03\x22\0\x10");
    } else {
        assert_eq!(receive(&mut stream), b"\x20\x08\0\0\x05\x24\x01\x22\0\x10");
    }
    stream
}

#[test]
fn experimental_v5_qos0_interoperates_with_v311_in_both_directions() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 1, false, true);
    let mut v5 = connect_v5(addr, "v5-client");
    let mut v311 = connect(addr, b"v311-client", 0);
    v5.write_all(b"\x82\x09\0\x01\0\0\x03a/b\x02").unwrap();
    assert_eq!(receive(&mut v5), b"\x90\x04\0\x01\0\x01");
    v311.write_all(b"\x82\x08\0\x01\0\x03b/a\x00").unwrap();
    assert_eq!(receive(&mut v311), b"\x90\x03\0\x01\0");
    v311.write_all(b"\x30\x07\0\x03a/bhi").unwrap();
    assert_eq!(receive(&mut v5), b"\x30\x08\0\x03a/b\0hi");
    v5.write_all(b"\x30\x08\0\x03b/a\0ok").unwrap();
    assert_eq!(receive(&mut v311), b"\x30\x07\0\x03b/aok");
    v5.write_all(b"\xa2\x08\0\x02\0\0\x03a/b").unwrap();
    assert_eq!(receive(&mut v5), b"\xb0\x04\0\x02\0\0");
    v5.write_all(b"\xa2\x08\0\x03\0\0\x03a/b").unwrap();
    assert_eq!(receive(&mut v5), b"\xb0\x04\0\x03\0\x11");
}

#[test]
fn experimental_v5_rejects_unsupported_properties_and_qos_without_side_effects() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 1, false, true);
    let mut rejected = TcpStream::connect(addr).unwrap();
    rejected
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    rejected
        .write_all(b"\x10\x14\0\x04MQTT\x05\x02\0\0\x05\x15\0\x02ab\0\x02id")
        .unwrap();
    assert_eq!(receive(&mut rejected), b"\x20\x03\0\x83\0");
    let mut qos = connect_v5(addr, "v5-qos");
    qos.write_all(b"\x34\x09\0\x03a/b\0\x01\0x").unwrap();
    assert_eq!(receive(&mut qos), b"\xe0\x02\x9b\0");
    let mut properties = connect_v5(addr, "v5-props");
    properties
        .write_all(b"\x30\x0a\0\x03a/b\x02\x0b\x01hi")
        .unwrap();
    assert_eq!(receive(&mut properties), b"\xe0\x02\x83\0");
}

#[test]
fn mqtt5_is_not_enabled_by_default() {
    let (_broker, addr) = start_broker(2);
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
        .write_all(b"\x10\x0f\0\x04MQTT\x05\x02\0\0\0\0\x02id")
        .unwrap();
    let mut byte = [0; 1];
    assert_eq!(stream.read(&mut byte).unwrap(), 0);
}

#[test]
fn experimental_v5_qos1_interoperates_with_v311_and_honors_receive_maximum() {
    let (_broker, addr) = start_broker_with_all_options(3, None, 1, false, true);
    let mut v5 = TcpStream::connect(addr).unwrap();
    v5.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    // CONNECT with Receive Maximum = 1.
    v5.write_all(b"\x10\x15\0\x04MQTT\x05\x02\0\0\x03\x21\0\x01\0\x05v5-rx")
        .unwrap();
    assert_eq!(receive(&mut v5), b"\x20\x08\0\0\x05\x24\x01\x22\0\x10");
    v5.write_all(b"\x82\x09\0\x01\0\0\x03a/b\x01").unwrap();
    assert_eq!(receive(&mut v5), b"\x90\x04\0\x01\0\x01");
    let mut v311 = connect(addr, b"v311-q1-pub", 0);
    v311.write_all(b"\x32\x08\0\x03a/b\0\x01a\x32\x08\0\x03a/b\0\x02b")
        .unwrap();
    assert_eq!(receive(&mut v311), b"\x40\x02\0\x01");
    assert_eq!(receive(&mut v311), b"\x40\x02\0\x02");
    let first = receive(&mut v5);
    assert_eq!(first[0], 0x32);
    assert_eq!(&first[9..], b"\0a");
    v5.set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    let mut byte = [0; 1];
    assert!(
        v5.read(&mut byte).is_err(),
        "Receive Maximum 1 must block second QoS 1 message"
    );
    v5.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    // MQTT 5 PUBACK with an explicit success reason and zero properties.
    v5.write_all(&[0x40, 4, first[7], first[8], 0, 0]).unwrap();
    let second = receive(&mut v5);
    assert_eq!(&second[9..], b"\0b");
    v5.write_all(&[0x40, 2, second[7], second[8]]).unwrap();

    let mut v311_sub = connect(addr, b"v311-q1-sub", 0);
    v311_sub.write_all(b"\x82\x08\0\x01\0\x03b/a\x01").unwrap();
    assert_eq!(receive(&mut v311_sub), b"\x90\x03\0\x01\x01");
    v5.write_all(b"\x32\x0a\0\x03b/a\0\x07\0hi").unwrap();
    assert_eq!(receive(&mut v5), b"\x40\x02\0\x07");
    let message = receive(&mut v311_sub);
    assert_eq!(&message[9..], b"hi");
    v311_sub
        .write_all(&[0x40, 2, message[7], message[8]])
        .unwrap();
}

#[test]
fn experimental_v5_rejects_invalid_receive_max_and_bad_subscribe_options() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 1, false, true);
    let mut invalid = TcpStream::connect(addr).unwrap();
    invalid
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    invalid
        .write_all(b"\x10\x12\0\x04MQTT\x05\x02\0\0\x03\x21\0\0\0\x02id")
        .unwrap();
    assert_eq!(receive(&mut invalid), b"\x20\x03\0\x81\0");
    let mut options = connect_v5(addr, "v5-options");
    options.write_all(b"\x82\x09\0\x01\0\0\x03a/b\xc0").unwrap();
    assert_eq!(receive(&mut options), b"\xe0\x02\x81\0");
}

#[test]
fn experimental_v5_rejects_duplicate_and_malformed_connect_properties() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 1, false, true);
    for body in [
        // Duplicate or truncated Session Expiry Interval.
        b"\0\x04MQTT\x05\x02\0\0\x0a\x11\0\0\0\x01\x11\0\0\0\x02\0\x02id".as_slice(),
        b"\0\x04MQTT\x05\x02\0\0\x04\x11\0\0\0\0\x02id".as_slice(),
        // Duplicate Receive Maximum.
        b"\0\x04MQTT\x05\x02\0\0\x06\x21\0\x01\x21\0\x02\0\x02id".as_slice(),
        // Non-minimal Variable Byte Integer for Property Length.
        b"\0\x04MQTT\x05\x02\0\0\x80\0\0\x02id".as_slice(),
        // Truncated Receive Maximum value.
        b"\0\x04MQTT\x05\x02\0\0\x02\x21\0\0\x02id".as_slice(),
    ] {
        let mut client = TcpStream::connect(addr).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut connect = vec![0x10, body.len() as u8];
        connect.extend_from_slice(body);
        client.write_all(&connect).unwrap();
        assert_eq!(receive(&mut client), b"\x20\x03\0\x81\0");
    }
}

#[test]
fn exact_subscription_survives_wildcard_transition_without_stale_routes() {
    let (_broker, addr) = start_broker(2);
    let mut sub = connect(addr, b"changing", 0);
    let mut publisher = connect(addr, b"sender", 0);
    sub.write_all(b"\x82\x08\0\x01\0\x03a/b\0").unwrap();
    assert_eq!(receive(&mut sub), b"\x90\x03\0\x01\0");
    publisher.write_all(b"\x30\x06\0\x03a/b1").unwrap();
    assert_eq!(receive(&mut sub), b"\x30\x06\0\x03a/b1");

    // Overlapping filters must produce one delivery, even while using the fallback.
    sub.write_all(b"\x82\x08\0\x02\0\x03a/+\0").unwrap();
    assert_eq!(receive(&mut sub), b"\x90\x03\0\x02\0");
    publisher.write_all(b"\x30\x06\0\x03a/b2").unwrap();
    assert_eq!(receive(&mut sub), b"\x30\x06\0\x03a/b2");
    sub.write_all(b"\xa2\x07\0\x03\0\x03a/+").unwrap();
    assert_eq!(receive(&mut sub), b"\xb0\x02\0\x03");
    publisher
        .write_all(b"\x30\x06\0\x03a/c3\x30\x06\0\x03a/b4")
        .unwrap();
    assert_eq!(receive(&mut sub), b"\x30\x06\0\x03a/b4");

    sub.write_all(b"\xa2\x07\0\x04\0\x03a/b").unwrap();
    assert_eq!(receive(&mut sub), b"\xb0\x02\0\x04");
    sub.write_all(b"\x82\x08\0\x05\0\x03a/c\0").unwrap();
    assert_eq!(receive(&mut sub), b"\x90\x03\0\x05\0");
    publisher
        .write_all(b"\x30\x06\0\x03a/b5\x30\x06\0\x03a/c6")
        .unwrap();
    assert_eq!(receive(&mut sub), b"\x30\x06\0\x03a/c6");
}

#[test]
fn clean_qos2_window_preserves_order_and_deduplicates_across_workers() {
    check_window(3, 2);
}

#[test]
fn local_qos2_window_preserves_order_and_deduplicates() {
    check_window(1, 2);
}

#[test]
fn qos2_fanout_128_finishes_every_handshake() {
    check_window(8, 128);
}

fn check_window(workers: usize, recipients: usize) {
    let (_broker, addr) = start_broker_with_options(workers, None, 1, true);
    let mut subs: Vec<_> = (0..recipients)
        .map(|i| connect(addr, format!("window-{i}").as_bytes(), 0))
        .collect();
    for sub in &mut subs {
        sub.write_all(b"\x82\x08\0\x01\0\x03a/+\x02").unwrap();
        assert_eq!(receive(sub), [0x90, 3, 0, 1, 2]);
    }
    let mut publisher = connect(addr, b"window-pub", 0);
    let mut window = Vec::new();
    for id in 1..=129 {
        window.extend_from_slice(&[0x34, 8, 0, 3, b'a', b'/', b'b', 0, id, id]);
    }
    window.extend_from_slice(&[0x3c, 8, 0, 3, b'a', b'/', b'b', 0, 64, 64]);
    publisher.write_all(&window).unwrap();
    for id in (1..=129).chain([64]) {
        assert_eq!(receive(&mut publisher), [0x50, 2, 0, id]);
    }
    for id in 1..=129 {
        publisher.write_all(&[0x62, 2, 0, id]).unwrap();
        assert_eq!(receive(&mut publisher), [0x70, 2, 0, id]);
    }
    for sub in &mut subs {
        let mut ids = Vec::new();
        for expected in 1..=129 {
            let msg = receive(sub);
            assert_eq!(msg[0], 0x34);
            assert_eq!(&msg[9..], &[expected]);
            ids.push((msg[7], msg[8]));
        }
        let receipts: Vec<_> = ids.iter().flat_map(|&(hi, lo)| [0x50, 2, hi, lo]).collect();
        sub.write_all(&receipts).unwrap();
        let mut completions = Vec::new();
        for (hi, lo) in ids {
            assert_eq!(receive(sub), [0x62, 2, hi, lo]);
            completions.extend_from_slice(&[0x70, 2, hi, lo]);
        }
        completions.extend_from_slice(&[0xc0, 0]);
        sub.write_all(&completions).unwrap();
        assert_eq!(receive(sub), [0xd0, 0]);
    }
}

#[test]
fn remote_puback_rearms_after_idle_and_socket_churn() {
    let (_broker, addr) = start_broker(2);
    let mut sub = connect(addr, b"wake-sub", 0);
    sub.write_all(b"\x82\x08\0\x01\0\x03a/b\x01").unwrap();
    assert_eq!(receive(&mut sub), [0x90, 3, 0, 1, 1]);
    let mut publisher = connect(addr, b"wake-pub", 0);
    for round in 0..4 {
        let mut frames = Vec::new();
        for n in 1..=64 {
            frames.extend_from_slice(&[0x32, 8, 0, 3, b'a', b'/', b'b', round, n, n]);
        }
        publisher.write_all(&frames).unwrap();
        for n in 1..=64 {
            let msg = receive(&mut sub);
            assert_eq!(msg[9], n);
            sub.write_all(&[0x40, 2, msg[7], msg[8]]).unwrap();
            assert_eq!(receive(&mut publisher), [0x40, 2, round, n]);
        }
        drop(connect(addr, b"wake-other", 0));
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn seven_byte_windows_local_remote_and_fanout() {
    for (workers, recipients) in [(1, 1), (2, 1), (3, 2), (1, 8), (2, 8)] {
        let (_broker, addr) = start_broker(workers);
        let mut subs: Vec<_> = (0..recipients)
            .map(|i| {
                let mut s = connect(addr, format!("window-{i}").as_bytes(), 0);
                s.write_all(b"\x82\x08\0\x01\0\x03a/b\x01").unwrap();
                assert_eq!(receive(&mut s), [0x90, 3, 0, 1, 1]);
                s
            })
            .collect();
        let mut publisher = connect(addr, b"pub", 0);
        let mut seq = 0u64;
        for width in [1, 63, 64, 65, 128, 129] {
            let mut frames = Vec::new();
            let mut expected = Vec::new();
            for _ in 0..width {
                seq += 1;
                let id = ((65500 + seq) % 65535 + 1) as u16;
                let mut payload = [0; 7];
                payload[..2].copy_from_slice(&17u16.to_be_bytes());
                payload[2..].copy_from_slice(&seq.to_be_bytes()[3..]);
                frames.extend(make_publish(0x32, b"a/b", id, &payload));
                expected.push((id, payload));
            }
            publisher.write_all(&frames).unwrap();
            for (id, payload) in expected {
                let [hi, lo] = id.to_be_bytes();
                assert_eq!(receive(&mut publisher), [0x40, 2, hi, lo]);
                for s in &mut subs {
                    let msg = receive(s);
                    assert_eq!(&msg[..7], b"\x32\x0e\0\x03a/b");
                    assert_eq!(&msg[9..], &payload);
                    s.write_all(&[0x40, 2, msg[7], msg[8]]).unwrap();
                }
            }
        }
        for s in subs.iter_mut().chain([&mut publisher]) {
            s.write_all(&[0xc0, 0]).unwrap();
            assert_eq!(receive(s), [0xd0, 0]);
        }
    }
}

#[test]
fn qos0_fanout_exceeding_one_batch_drains_after_half_close() {
    let (_broker, addr) = start_broker(1);
    let mut subs: Vec<_> = (0..8)
        .map(|n| {
            let mut s = connect(addr, format!("slow-{n}").as_bytes(), 0);
            s.write_all(b"\x82\x08\0\x01\0\x03a/b\0").unwrap();
            assert_eq!(receive(&mut s), [0x90, 3, 0, 1, 0]);
            s
        })
        .collect();
    let mut publisher = connect(addr, b"burst", 0);
    let mut burst = Vec::new();
    for n in 0u64..3000 {
        burst.extend_from_slice(b"\x30\x0c\0\x03a/b");
        burst.extend_from_slice(&n.to_be_bytes()[1..]);
    }
    publisher.write_all(&burst).unwrap();
    publisher.shutdown(std::net::Shutdown::Write).unwrap();
    for s in &mut subs {
        let mut data = vec![0; burst.len()];
        s.read_exact(&mut data).unwrap();
        assert!(data == burst, "missing, reordered or duplicate delivery");
    }
}

#[cfg(unix)]
#[test]
fn crash_resets_sessions_and_loads_only_committed_retained() {
    use std::os::unix::process::ExitStatusExt;
    let dir = std::env::temp_dir().join(format!("mio-crash-{}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    let snapshot = dir.join("retained.bin");

    // A long interval rules out a timer write during this test.
    let (mut broker, addr) = start_broker_with_options(2, Some(&dir), 3600, true);
    let mut p = connect(addr, b"seed", 0);
    p.write_all(&make_publish(0x33, b"r", 1, b"saved")).unwrap();
    assert_eq!(receive(&mut p), [0x40, 2, 0, 1]);
    assert!(!snapshot.exists());
    assert!(Command::new("kill")
        .arg("-TERM")
        .arg(broker.child.id().to_string())
        .status()
        .unwrap()
        .success());
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(status) = broker.child.try_wait().unwrap() {
            assert!(status.success());
            break;
        }
        assert!(std::time::Instant::now() < deadline);
        thread::sleep(Duration::from_millis(10));
    }
    let saved = std::fs::read(&snapshot).unwrap();
    drop(broker);

    let (mut broker, addr) = start_broker_with_options(2, Some(&dir), 3600, true);
    let mut p = connect_session(addr, b"source", 0, false, false);
    let mut s = connect_session(addr, b"target", 0, false, false);
    s.write_all(b"\x82\x08\0\x01\0\x03a/b\x02").unwrap();
    assert_eq!(receive(&mut s), [0x90, 3, 0, 1, 2]);

    // Interrupt QoS 1 before PUBACK. A client-only failure must replay with DUP.
    p.write_all(&make_publish(0x32, b"a/b", 1, b"one")).unwrap();
    assert_eq!(receive(&mut p), [0x40, 2, 0, 1]);
    let mut first = receive(&mut s);
    assert_eq!(first[0], 0x32);
    assert_eq!(&first[9..], b"one");
    drop(s);
    let mut s = connect_session(addr, b"target", 0, false, true);
    first[0] |= 8;
    assert_eq!(receive(&mut s), first);

    // Leave publisher waiting to send PUBREL and subscriber owing PUBCOMP.
    p.write_all(&make_publish(0x34, b"a/b", 2, b"two")).unwrap();
    assert_eq!(receive(&mut p), [0x50, 2, 0, 2]);
    let second = receive(&mut s);
    assert_eq!(second[0], 0x34);
    assert_eq!(&second[9..], b"two");
    s.write_all(&[0x50, 2, second[7], second[8]]).unwrap();
    assert_eq!(receive(&mut s), [0x62, 2, second[7], second[8]]);
    drop(s);
    let mut s = connect_session(addr, b"target", 0, false, true);
    assert_eq!(receive(&mut s), first);
    assert_eq!(receive(&mut s), [0x62, 2, second[7], second[8]]);
    s.write_all(b"\xe0\0").unwrap();
    assert_eq!(s.read(&mut [0]).unwrap(), 0);
    p.write_all(&make_publish(0x32, b"a/b", 3, b"offline"))
        .unwrap();
    assert_eq!(receive(&mut p), [0x40, 2, 0, 3]);
    p.write_all(&make_publish(0x33, b"r", 4, b"new")).unwrap();
    assert_eq!(receive(&mut p), [0x40, 2, 0, 4]);
    broker.child.kill().unwrap();
    assert_eq!(broker.child.wait().unwrap().signal(), Some(9));
    assert_eq!(std::fs::read(&snapshot).unwrap(), saved);
    drop(broker);

    let (broker, addr) = start_broker_with_options(2, Some(&dir), 3600, true);
    let mut s = connect_session(addr, b"target", 0, false, false);
    let mut p = connect_session(addr, b"source", 0, false, false);
    p.write_all(&make_publish(0x32, b"a/b", 2, b"fresh"))
        .unwrap();
    assert_eq!(receive(&mut p), [0x40, 2, 0, 2]);
    s.write_all(b"\xc0\0").unwrap();
    assert_eq!(receive(&mut s), [0xd0, 0]);
    s.write_all(b"\x82\x06\0\x01\0\x01r\x01").unwrap();
    assert_eq!(receive(&mut s), [0x90, 3, 0, 1, 1]);
    let retained = receive(&mut s);
    assert_eq!(retained[0], 0x33);
    assert_eq!(&retained[7..], b"saved");
    drop(broker);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn v5_alias_rebind_and_reconnect_with_v311_subscriber() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 1, false, true);
    let mut s = connect(addr, b"v311-alias", 0);
    s.write_all(b"\x82\x06\0\x01\0\x01#\x01").unwrap();
    assert_eq!(receive(&mut s), [0x90, 3, 0, 1, 1]);
    let mut p = connect_v5(addr, "alias");
    p.write_all(b"\x30\x0a\0\x03a/b\x03\x23\0\x10x").unwrap();
    assert_eq!(receive(&mut s), b"\x30\x06\0\x03a/bx");
    p.write_all(b"\x32\x09\0\0\0\x07\x03\x23\0\x10y").unwrap();
    assert_eq!(receive(&mut p), [0x40, 2, 0, 7]);
    let msg = receive(&mut s);
    assert_eq!(&msg[..7], b"\x32\x08\0\x03a/b");
    assert_eq!(&msg[9..], b"y");
    s.write_all(&[0x40, 2, msg[7], msg[8]]).unwrap();
    p.write_all(b"\x30\x0a\0\x03c/d\x03\x23\0\x10z\x30\x07\0\0\x03\x23\0\x10w")
        .unwrap();
    assert_eq!(receive(&mut s), b"\x30\x06\0\x03c/dz");
    assert_eq!(receive(&mut s), b"\x30\x06\0\x03c/dw");
    drop(p);
    let mut p = connect_v5(addr, "alias");
    p.write_all(b"\x30\x07\0\0\x03\x23\0\x10w").unwrap();
    assert_eq!(receive(&mut p), [0xe0, 2, 0x82, 0]);
}

#[test]
fn v5_alias_errors_do_not_route() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 1, false, true);
    let mut s = connect(addr, b"watch", 0);
    s.write_all(b"\x82\x06\0\x01\0\x01#\0").unwrap();
    assert_eq!(receive(&mut s), [0x90, 3, 0, 1, 0]);
    for (i, (properties, code)) in [
        (&[3, 0x23, 0, 0][..], 0x94),
        (&[3, 0x23, 0, 17], 0x94),
        (&[6, 0x23, 0, 1, 0x23, 0, 2], 0x82),
        (&[2, 0x23, 0], 0x81),
    ]
    .into_iter()
    .enumerate()
    {
        let mut p = connect_v5(addr, &format!("bad-{i}"));
        let mut frame = vec![0x31, (4 + properties.len()) as u8, 0, 1, b'a'];
        frame.extend(properties);
        frame.push(b'x');
        p.write_all(&frame).unwrap();
        assert_eq!(receive(&mut p), [0xe0, 2, code, 0]);
    }
    s.write_all(&[0xc0, 0]).unwrap();
    assert_eq!(receive(&mut s), [0xd0, 0]);
}

#[test]
fn v5_outbound_alias_respects_peer_limit_and_direction() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 1, false, true);
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    s.write_all(b"\x10\x12\0\x04MQTT\x05\x02\0\0\x03\x22\0\x01\0\x02rx")
        .unwrap();
    assert_eq!(receive(&mut s), b"\x20\x08\0\0\x05\x24\x01\x22\0\x10");
    s.write_all(b"\x82\x07\0\x01\0\0\x01#\x01").unwrap();
    assert_eq!(receive(&mut s), [0x90, 4, 0, 1, 0, 1]);
    let mut p = connect(addr, b"sender", 0);
    p.write_all(b"\x30\x07\0\x04longx").unwrap();
    assert_eq!(receive(&mut s), b"\x30\x0b\0\x04long\x03\x23\0\x01x");
    p.write_all(b"\x32\x09\0\x04long\0\x03y").unwrap();
    let msg = receive(&mut s);
    assert_eq!(&msg[..4], &[0x32, 9, 0, 0]);
    assert_eq!(&msg[6..], b"\x03\x23\0\x01y");
    s.write_all(&[0x40, 2, msg[4], msg[5]]).unwrap();
    p.write_all(b"\x30\x07\0\x04nextz").unwrap();
    assert_eq!(receive(&mut s), b"\x30\x08\0\x04next\0z");
    s.write_all(b"\x30\x07\0\0\x03\x23\0\x01w").unwrap();
    assert_eq!(receive(&mut s), [0xe0, 2, 0x82, 0]);
}

fn expiry_client(
    addr: SocketAddr,
    id: &str,
    clean: bool,
    expiry: Option<u32>,
    present: bool,
) -> TcpStream {
    v5_session(addr, id, clean, expiry, present, false)
}

fn v5_session(
    addr: SocketAddr,
    id: &str,
    clean: bool,
    expiry: Option<u32>,
    present: bool,
    qos2: bool,
) -> TcpStream {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    let mut body = b"\0\x04MQTT\x05".to_vec();
    body.extend_from_slice(&[if clean { 2 } else { 0 }, 0, 0]);
    // Keep the receive window at one to exercise replay flow control.
    body.extend_from_slice(&[if expiry.is_some() { 8 } else { 3 }, 0x21, 0, 1]);
    if let Some(seconds) = expiry {
        body.push(0x11);
        body.extend_from_slice(&seconds.to_be_bytes());
    }
    body.extend_from_slice(&(id.len() as u16).to_be_bytes());
    body.extend_from_slice(id.as_bytes());
    let mut packet = vec![0x10, body.len() as u8];
    packet.extend(body);
    s.write_all(&packet).unwrap();
    if qos2 {
        assert_eq!(
            receive(&mut s),
            [0x20, 6, u8::from(present), 0, 3, 0x22, 0, 16]
        );
    } else {
        assert_eq!(
            receive(&mut s),
            [0x20, 8, u8::from(present), 0, 5, 0x24, 1, 0x22, 0, 16]
        );
    }
    s
}

fn end_v5(mut client: TcpStream, expiry: Option<u32>) {
    let mut packet = vec![0xe0, 0];
    if let Some(seconds) = expiry {
        packet[1] = 7;
        packet.extend_from_slice(&[0, 5, 0x11]);
        packet.extend_from_slice(&seconds.to_be_bytes());
    }
    client.write_all(&packet).unwrap();
    assert_eq!(client.read(&mut [0]).unwrap(), 0);
}

#[test]
fn v5_expiry_resumes_offline_queue_replays_and_discards_on_zero() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 1, false, true);
    let mut s = expiry_client(addr, "store", true, Some(u32::MAX), false);
    s.write_all(b"\x82\x09\0\x01\0\0\x03a/+\x01").unwrap();
    assert_eq!(receive(&mut s), [0x90, 4, 0, 1, 0, 1]);
    end_v5(s, None);
    let mut p = connect(addr, b"sender", 0);
    for id in [1, 2] {
        p.write_all(&make_publish(0x32, b"a/b", id, &[id as u8]))
            .unwrap();
        assert_eq!(receive(&mut p), [0x40, 2, 0, id as u8]);
    }
    let mut s = expiry_client(addr, "store", false, Some(60), true);
    let mut first = receive(&mut s);
    assert_eq!(first[0], 0x32);
    assert_eq!(&first[9..], &[0, 1]);
    s.write_all(&[0xc0, 0]).unwrap();
    assert_eq!(receive(&mut s), [0xd0, 0]);
    drop(s);
    let mut s = expiry_client(addr, "store", false, None, true);
    first[0] |= 8;
    assert_eq!(receive(&mut s), first);
    s.write_all(&[0x40, 2, first[7], first[8]]).unwrap();
    let second = receive(&mut s);
    assert_eq!(&second[9..], &[0, 2]);
    end_v5(s, None);
    end_v5(expiry_client(addr, "store", false, None, false), None);
}

#[test]
fn v5_expiry_deadlines_override_and_clean_start() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 1, false, true);
    end_v5(
        expiry_client(addr, "expire", true, Some(u32::MAX), false),
        Some(1),
    );
    end_v5(expiry_client(addr, "renew", true, Some(1), false), None);
    let mut live = expiry_client(addr, "renew", false, Some(60), true);
    end_v5(expiry_client(addr, "clear", true, Some(60), false), Some(0));
    end_v5(expiry_client(addr, "clear", false, None, false), None);
    end_v5(expiry_client(addr, "reset", true, Some(60), false), None);
    end_v5(expiry_client(addr, "reset", true, Some(60), false), None);
    thread::sleep(Duration::from_millis(1600));
    live.write_all(&[0xc0, 0]).unwrap();
    assert_eq!(receive(&mut live), [0xd0, 0]);
    end_v5(live, None);
    end_v5(expiry_client(addr, "renew", false, None, true), None);
    end_v5(expiry_client(addr, "expire", false, None, false), None);
    end_v5(expiry_client(addr, "reset", false, None, true), None);
}

#[test]
fn v5_expiry_forbids_extending_zero_and_duplicate_disconnect_property() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 1, false, true);
    let mut s = expiry_client(addr, "zero", true, None, false);
    s.write_all(b"\xe0\x07\0\x05\x11\0\0\0\x01").unwrap();
    assert_eq!(receive(&mut s), [0xe0, 2, 0x82, 0]);
    let mut s = expiry_client(addr, "other", true, Some(60), false);
    s.write_all(b"\xe0\x0c\0\x0a\x11\0\0\0\x01\x11\0\0\0\x02")
        .unwrap();
    assert_eq!(receive(&mut s), [0xe0, 2, 0x82, 0]);
}

#[test]
fn v5_expiry_takeover_keeps_new_owner_and_resets_aliases() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 1, false, true);
    let mut old = expiry_client(addr, "owner", true, Some(1), false);
    old.write_all(b"\x30\x0a\0\x03a/b\x03\x23\0\x01x\xc0\0")
        .unwrap();
    assert_eq!(receive(&mut old), [0xd0, 0]);
    let mut current = expiry_client(addr, "owner", false, Some(u32::MAX), true);
    assert_eq!(old.read(&mut [0]).unwrap(), 0);
    current.write_all(b"\x30\x07\0\0\x03\x23\0\x01y").unwrap();
    assert_eq!(receive(&mut current), [0xe0, 2, 0x82, 0]);
    assert_eq!(current.read(&mut [0]).unwrap(), 0);
    end_v5(expiry_client(addr, "owner", false, Some(0), true), None);
    end_v5(expiry_client(addr, "owner", false, None, false), None);
}

#[test]
fn v5_q2_alias_and_resume_to_v311() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 1, true, true);
    let mut s = connect(addr, b"legacy", 0);
    s.write_all(&[0x82, 8, 0, 1, 0, 3, 97, 47, 98, 2]).unwrap();
    assert_eq!(receive(&mut s), [0x90, 3, 0, 1, 2]);
    let mut p = v5_session(addr, "sender", true, Some(60), false, true);
    for (h, t, r) in [
        (0x34, "a/b", vec![80, 2, 0, 7]),
        (0x3c, "", vec![80, 2, 0, 7]),
        (0x34, "", vec![80, 3, 0, 7, 0x91]),
    ] {
        p.write_all(&make_publish(h, t.as_bytes(), 7, &[3, 35, 0, 1, 42]))
            .unwrap();
        assert_eq!(receive(&mut p), r);
    }
    end_v5(p, None);
    let mut p = v5_session(addr, "sender", false, Some(60), true, true);
    for r in [vec![0x70, 2, 0, 7], vec![0x70, 3, 0, 7, 0x92]] {
        p.write_all(&[0x62, 8, 0, 7, 0, 4, 31, 0, 1, 120]).unwrap();
        assert_eq!(receive(&mut p), r);
    }
    let m = receive(&mut s);
    assert_eq!(m[0], 0x34);
    assert_eq!(&m[9..], &[42]);
    s.write_all(&[80, 2, m[7], m[8]]).unwrap();
    assert_eq!(receive(&mut s), [98, 2, m[7], m[8]]);
    s.write_all(&[112, 2, m[7], m[8], 192, 0]).unwrap();
    assert_eq!(receive(&mut s), [208, 0]);
}

#[test]
fn v5_q2_window_and_replay_from_v311() {
    for expiry in [None, Some(60)] {
        let (_broker, addr) = start_broker_with_all_options(2, None, 1, true, true);
        let mut s = v5_session(addr, "receiver", true, expiry, false, true);
        s.write_all(&[0x82, 9, 0, 1, 0, 0, 3, 97, 47, 98, 2])
            .unwrap();
        assert_eq!(receive(&mut s), [0x90, 4, 0, 1, 0, 2]);
        let mut p = connect(addr, b"legacy", 0);
        for id in [1, 2] {
            p.write_all(&make_publish(0x34, b"a/b", id as u16, &[id]))
                .unwrap();
            assert_eq!(receive(&mut p), [80, 2, 0, id]);
            p.write_all(&[98, 2, 0, id]).unwrap();
            assert_eq!(receive(&mut p), [112, 2, 0, id]);
        }
        let first = receive(&mut s);
        assert_eq!(&first[9..], &[0, 1]);
        s.write_all(&[80, 3, first[7], first[8], 0x87]).unwrap();
        let mut m = receive(&mut s);
        assert_eq!(m[0], 0x34);
        assert_eq!(&m[9..], &[0, 2]);
        if expiry.is_some() {
            end_v5(s, None);
            s = v5_session(addr, "receiver", false, expiry, true, true);
            m[0] |= 8;
            assert_eq!(receive(&mut s), m);
        }
        let (a, b) = (m[7], m[8]);
        s.write_all(&[80, 3, a, b, 16]).unwrap();
        assert_eq!(receive(&mut s), [98, 2, a, b]);
        if expiry.is_some() {
            end_v5(s, None);
            s = v5_session(addr, "receiver", false, expiry, true, true);
            assert_eq!(receive(&mut s), [98, 2, a, b]);
        }
        s.write_all(&[112, 11, a, b, 0, 7, 38, 0, 1, 107, 0, 1, 118, 80, 2, a, b])
            .unwrap();
        assert_eq!(receive(&mut s), [98, 3, a, b, 0x92]);
    }
}

#[test]
fn v5_q2_rejects_bad_acknowledgements() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 1, true, true);
    for (packet, code) in [
        (vec![0x50, 3, 0, 1, 0x92], 0x81),
        (vec![0x62, 4, 0, 1, 0, 1], 0x81),
        (vec![0x70, 5, 0, 1, 0, 1, 0x23], 0x82),
        (vec![0x62, 10, 0, 1, 0, 6, 31, 0, 0, 31, 0, 0], 0x82),
    ] {
        let mut s = v5_session(addr, "bad-ack", true, None, false, true);
        s.write_all(&packet).unwrap();
        assert_eq!(receive(&mut s), [0xe0, 2, code, 0]);
    }
}

#[test]
fn cached_qos0_rechecks_routes_and_properties() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 1, false, true);
    let mut s = connect(addr, b"cache-sub", 0);
    s.write_all(b"\x82\x08\0\x01\0\x03a/b\0").unwrap();
    assert_eq!(receive(&mut s), [0x90, 3, 0, 1, 0]);
    let mut p = connect_v5(addr, "cache-pub");
    for byte in [b'x', 0, 255] {
        p.write_all(&[0x30, 7, 0, 3, b'a', b'/', b'b', 0, byte])
            .unwrap();
        assert_eq!(receive(&mut s), [0x30, 6, 0, 3, b'a', b'/', b'b', byte]);
    }
    // An alias assignment for the same name must still update the table.
    p.write_all(b"\x30\x0a\0\x03a/b\x03\x23\0\x01z\x30\x07\0\0\x03\x23\0\x01w")
        .unwrap();
    assert_eq!(receive(&mut s), b"\x30\x06\0\x03a/bz");
    assert_eq!(receive(&mut s), b"\x30\x06\0\x03a/bw");
    let mut other = connect(addr, b"cache-new", 0);
    other.write_all(b"\x82\x08\0\x01\0\x03a/b\0").unwrap();
    assert_eq!(receive(&mut other), [0x90, 3, 0, 1, 0]);
    p.write_all(b"\x30\x07\0\x03a/b\0y").unwrap();
    assert_eq!(receive(&mut other), b"\x30\x06\0\x03a/by");
    assert_eq!(receive(&mut s), b"\x30\x06\0\x03a/by");
    p.write_all(b"\x30\x05\0\x03a/b").unwrap();
    assert_eq!(receive(&mut p), [0xe0, 2, 0x81, 0]);
}

#[test]
fn cached_ack_publish_preserves_ids_duplicates_and_route_changes() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 1, true, true);
    let mut p = v5_session(addr, "ack-cache", true, None, false, true);
    let mut s = connect(addr, b"ack-sub", 0);
    s.write_all(b"\x82\x08\0\x01\0\x03a/b\x02").unwrap();
    assert_eq!(receive(&mut s), [0x90, 3, 0, 1, 2]);
    // Populate LastRoute, then use the same name at both higher levels.
    p.write_all(b"\x30\x07\0\x03a/b\0x").unwrap();
    assert_eq!(receive(&mut s), b"\x30\x06\0\x03a/bx");
    p.write_all(&make_publish(0x32, b"a/b", 64, b"\0y"))
        .unwrap();
    assert_eq!(receive(&mut p), [0x40, 2, 0, 64]);
    let m = receive(&mut s);
    assert_eq!(m[0], 0x32);
    assert_eq!(&m[9..], b"y");
    s.write_all(&[0x40, 2, m[7], m[8]]).unwrap();

    for header in [0x34, 0x3c] {
        p.write_all(&make_publish(header, b"a/b", 65, b"\0z"))
            .unwrap();
        assert_eq!(receive(&mut p), [0x50, 2, 0, 65]);
    }
    for (header, ack) in [(0x32, 0x40), (0x34, 0x50)] {
        p.write_all(&make_publish(header, b"a/b", 65, b"\0z"))
            .unwrap();
        assert_eq!(receive(&mut p), [ack, 3, 0, 65, 0x91]);
    }
    p.write_all(&[0x62, 2, 0, 65]).unwrap();
    assert_eq!(receive(&mut p), [0x70, 2, 0, 65]);
    let m = receive(&mut s);
    assert_eq!(m[0], 0x34);
    assert_eq!(&m[9..], b"z");
    s.write_all(&[0x50, 2, m[7], m[8]]).unwrap();
    assert_eq!(receive(&mut s), [0x62, 2, m[7], m[8]]);
    s.write_all(&[0x70, 2, m[7], m[8]]).unwrap();

    // Downgrade the subscription and reuse the released publisher ID.
    s.write_all(b"\x82\x08\0\x02\0\x03a/b\0").unwrap();
    assert_eq!(receive(&mut s), [0x90, 3, 0, 2, 0]);
    p.write_all(&make_publish(0x32, b"a/b", 65, b"\0w"))
        .unwrap();
    assert_eq!(receive(&mut p), [0x40, 2, 0, 65]);
    assert_eq!(receive(&mut s), b"\x30\x06\0\x03a/bw");
}

#[test]
fn fanout_boundaries_mixed_qos_and_overlapping_filters() {
    let (_broker, addr) = start_broker_with_all_options(4, None, 1, true, true);
    let mut p = v5_session(addr, "fan-publisher", true, None, false, true);
    let mut subs = Vec::new();
    let mut seq = 0u8;
    for count in [1, 2, 8, 9, 64, 65, 128, 129] {
        while subs.len() < count {
            let i = subs.len();
            let mut s = connect(addr, format!("fan-{i}").as_bytes(), 0);
            let q = (i % 3) as u8;
            let mut sub = b"\x82\x0e\0\x01\0\x03a/+\0\0\x03a/b\0".to_vec();
            *sub.last_mut().unwrap() = q;
            s.write_all(&sub).unwrap();
            assert_eq!(receive(&mut s), [0x90, 4, 0, 1, 0, q]);
            subs.push(s);
        }
        for qos in [0u8, 1, 2, 1, 2, 0] {
            seq += 1;
            let mut packet = vec![
                0x30 | (qos << 1),
                if qos == 0 { 7 } else { 9 },
                0,
                3,
                97,
                47,
                98,
            ];
            if qos != 0 {
                packet.extend([0, seq]);
            }
            packet.extend([0, seq]);
            p.write_all(&packet).unwrap();
            if qos > 0 {
                assert_eq!(receive(&mut p), [if qos == 1 { 64 } else { 80 }, 2, 0, seq]);
            }
            if qos == 2 {
                packet[0] |= 8;
                p.write_all(&packet).unwrap();
                assert_eq!(receive(&mut p), [80, 2, 0, seq]);
                p.write_all(&[98, 2, 0, seq]).unwrap();
                assert_eq!(receive(&mut p), [112, 2, 0, seq]);
            }
            for (i, s) in subs.iter_mut().enumerate() {
                let q = qos.min((i % 3) as u8);
                let m = receive(s);
                assert_eq!(m[0], 0x30 | (q << 1), "n={count} sub={i} seq={seq}");
                assert_eq!(&m[2..7], b"\0\x03a/b");
                assert_eq!(&m[if q == 0 { 7 } else { 9 }..], &[seq]);
                if q == 1 {
                    s.write_all(&[64, 2, m[7], m[8]]).unwrap();
                } else if q == 2 {
                    s.write_all(&[80, 2, m[7], m[8]]).unwrap();
                    assert_eq!(receive(s), [98, 2, m[7], m[8]]);
                    s.write_all(&[112, 2, m[7], m[8]]).unwrap();
                }
            }
        }
        for s in &mut subs {
            s.write_all(&[192, 0]).unwrap();
            assert_eq!(receive(s), [208, 0]);
        }
    }
}

#[test]
fn fanout_qos0_separates_v311_v5_and_alias_wire_formats() {
    let (_broker, addr) = start_broker_with_all_options(1, None, 1, false, true);
    let mut subs = Vec::new();
    for i in 0..12 {
        let id = format!("s{i:02}");
        let mut s = match i % 3 {
            0 => connect(addr, id.as_bytes(), 0),
            1 => connect_v5(addr, &id),
            _ => {
                let mut s = TcpStream::connect(addr).unwrap();
                s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
                let mut req = b"\x10\x13\0\x04MQTT\x05\x02\0\0\x03\x22\0\x01\0\x03".to_vec();
                req.extend_from_slice(id.as_bytes());
                s.write_all(&req).unwrap();
                assert_eq!(receive(&mut s), b"\x20\x08\0\0\x05\x24\x01\x22\0\x10");
                s
            }
        };
        if i % 3 == 0 {
            s.write_all(b"\x82\x06\0\x01\0\x01#\0").unwrap();
            assert_eq!(receive(&mut s), [0x90, 3, 0, 1, 0]);
        } else {
            s.write_all(b"\x82\x07\0\x01\0\0\x01#\0").unwrap();
            assert_eq!(receive(&mut s), [0x90, 4, 0, 1, 0, 0]);
        }
        subs.push(s);
    }
    let mut p = connect(addr, b"wire-source", 0);
    for seq in 0..4 {
        let mut packet = b"\x30\x07\0\x04long".to_vec();
        packet.push(seq);
        p.write_all(&packet).unwrap();
        for (i, s) in subs.iter_mut().enumerate() {
            let mut expected = match i % 3 {
                0 => b"\x30\x07\0\x04long".to_vec(),
                1 => b"\x30\x08\0\x04long\0".to_vec(),
                _ if seq == 0 => b"\x30\x0b\0\x04long\x03\x23\0\x01".to_vec(),
                _ => b"\x30\x07\0\0\x03\x23\0\x01".to_vec(),
            };
            expected.push(seq);
            assert_eq!(receive(s), expected);
        }
    }
}

#[test]
fn overflow_checks_confirmed_ids_at_fast_recipient() {
    for (qos, n) in [(1, 1), (2, 1), (1, 8), (2, 8)] {
        let (_broker, addr) = start_broker_with_options(3, None, 600, true);
        let mut slow: Vec<_> = (0..n)
            .map(|i| connect(addr, format!("slow{i}").as_bytes(), 0))
            .collect();
        let mut fast = connect(addr, b"fast", 0);
        for sub in slow.iter_mut().chain(std::iter::once(&mut fast)) {
            sub.write_all(b"\x82\x08\0\x01\0\x03a/b\x01").unwrap();
            assert_eq!(receive(sub), b"\x90\x03\0\x01\x01");
        }
        let mut publisher = connect(addr, b"sender", 0);
        let mut data = vec![0; 128 * 1024];
        for id in 1u16..=128 {
            let [hi, lo] = id.to_be_bytes();
            data[..2].copy_from_slice(&[hi, lo]);
            publisher
                .write_all(&make_publish(0x30 + 2 * qos, b"a/b", id, &data))
                .unwrap();
            let mut ack = [0; 4];
            publisher.read_exact(&mut ack).unwrap();
            assert_eq!(ack, [if qos == 1 { 0x40 } else { 0x50 }, 2, hi, lo]);
            if qos == 2 {
                publisher.write_all(&[0x62, 2, hi, lo]).unwrap();
                assert_eq!(receive(&mut publisher), [0x70, 2, hi, lo]);
            }
            let frame = receive(&mut fast);
            let start = frame.len() - data.len();
            assert_eq!(frame[0], 0x32);
            assert_eq!(&frame[start..start + 2], &[hi, lo]);
            fast.write_all(&[0x40, 2, frame[start - 2], frame[start - 1]])
                .unwrap();
        }
        for mut sub in slow {
            // No read until all 128 publications have reached the fast socket.
            match std::io::copy(&mut sub, &mut std::io::sink()) {
                Ok(bytes) => assert!(bytes < 128 * data.len() as u64),
                Err(e) => assert_eq!(e.kind(), std::io::ErrorKind::ConnectionReset),
            }
        }
    }
}

fn will_sender(
    addr: SocketAddr,
    qos: u8,
    retain: bool,
    keepalive: u8,
    v5: Option<(u32, u32)>,
) -> TcpStream {
    let mut body = b"\0\x04MQTT".to_vec();
    body.extend([
        if v5.is_some() { 5 } else { 4 },
        6 | (qos << 3) | if retain { 32 } else { 0 },
        0,
        keepalive,
    ]);
    if let Some((expiry, _)) = v5 {
        body.extend([5, 0x11]);
        body.extend(expiry.to_be_bytes());
    }
    body.extend(b"\0\x03dev");
    if let Some((_, delay)) = v5 {
        body.extend([5, 0x18]);
        body.extend(delay.to_be_bytes());
    }
    body.extend(b"\0\x03a/b\0\x03x\0y");
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(4))).unwrap();
    s.write_all(&[&[16, body.len() as u8][..], &body].concat())
        .unwrap();
    assert_eq!(&receive(&mut s)[2..4], &[0, 0]);
    s
}

fn will_observer(addr: SocketAddr, name: &[u8]) -> TcpStream {
    let mut s = connect(addr, name, 0);
    s.write_all(b"\x82\x08\0\x01\0\x03a/+\x02").unwrap();
    assert_eq!(receive(&mut s), b"\x90\x03\0\x01\x02");
    s
}

fn check_will(s: &mut TcpStream, q: u8, retained: bool) {
    let p = receive(s);
    assert_eq!(p[0], 48 + q * 2 + u8::from(retained));
    assert_eq!(&p[2..7], b"\0\x03a/b");
    assert_eq!(&p[if q == 0 { 7 } else { 9 }..], b"x\0y");
    if q != 0 {
        s.write_all(&[if q == 1 { 64 } else { 80 }, 2, p[7], p[8]])
            .unwrap();
        if q == 2 {
            assert_eq!(receive(s), [98, 2, p[7], p[8]]);
            s.write_all(&[112, 2, p[7], p[8]]).unwrap();
        }
    }
}

#[test]
fn will_disconnect_routes_binary_at_each_qos_and_retains() {
    let (_broker, addr) = start_broker_with_options(3, None, 600, true);
    let mut obs = will_observer(addr, b"observer");
    for q in 0..=2 {
        drop(will_sender(addr, q, true, 0, None));
        check_will(&mut obs, q, false);
        check_will(&mut will_observer(addr, b"late"), q, true);
    }
}

#[test]
fn will_keepalive_and_normal_disconnect() {
    let (_broker, addr) = start_broker_with_options(2, None, 600, true);
    let mut obs = will_observer(addr, b"observer");
    let mut s = will_sender(addr, 1, false, 0, None);
    s.write_all(&[224, 0]).unwrap();
    assert_eq!(s.read(&mut [0]).unwrap(), 0);
    let _idle = will_sender(addr, 0, false, 1, None);
    check_will(&mut obs, 0, false);
}

#[test]
fn will_delay_cancel_resume_and_force_disconnect() {
    let (_broker, addr) = start_broker_with_all_options(3, None, 600, true, true);
    let mut obs = will_observer(addr, b"observer");
    drop(will_sender(addr, 2, false, 0, Some((10, 1))));
    let mut resumed = v5_session(addr, "dev", false, Some(10), true, true);
    std::thread::sleep(Duration::from_millis(1700));
    obs.write_all(&[192, 0]).unwrap();
    assert_eq!(receive(&mut obs), [208, 0]);
    resumed.write_all(&[224, 0]).unwrap();
    let mut forced = will_sender(addr, 1, false, 0, Some((0, 10)));
    forced.write_all(&[224, 1, 4]).unwrap();
    check_will(&mut obs, 1, false);
}

#[test]
fn will_delay_fires_at_earlier_of_delay_and_expiry() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 600, true, true);
    let mut obs = will_observer(addr, b"observer");
    for limits in [(1, 30), (30, 1)] {
        let start = std::time::Instant::now();
        drop(will_sender(addr, 0, false, 0, Some(limits)));
        check_will(&mut obs, 0, false);
        assert!(start.elapsed() >= Duration::from_secs(1));
    }
}

#[test]
fn will_clean_start_ends_previous_session() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 600, true, true);
    let mut obs = will_observer(addr, b"observer");
    let _old = will_sender(addr, 1, false, 0, Some((30, 20)));
    let _new = v5_session(addr, "dev", true, Some(10), false, true);
    check_will(&mut obs, 1, false);
}

#[test]
fn v5_subscribe_options_validation() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 1, false, true);
    for (filter, opts, expected_reason) in [
        (b"a/b".as_slice(), 0x03u8, 0x81u8), // QoS 3 -> Malformed Packet
        (b"a/b".as_slice(), 0x30u8, 0x81u8), // Retain Handling 3 -> Malformed Packet
        (b"a/b".as_slice(), 0x40u8, 0x81u8), // Reserved bit 6 -> Malformed Packet
        (b"$share/g/a/b".as_slice(), 0x04u8, 0x82u8), // No Local on shared -> Protocol Error
    ] {
        let mut client = connect_v5(addr, "v5-sub-val");
        let mut pkt = vec![0x82, (6 + filter.len()) as u8, 0x00, 0x01, 0x00];
        pkt.extend_from_slice(&(filter.len() as u16).to_be_bytes());
        pkt.extend_from_slice(filter);
        pkt.push(opts);
        client.write_all(&pkt).unwrap();
        assert_eq!(
            receive(&mut client),
            vec![0xe0, 0x02, expected_reason, 0x00]
        );
    }
}

#[test]
fn v5_subscribe_no_local() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 1, false, true);
    let mut a = connect_v5(addr, "v5-nl-a");
    let mut b = connect_v5(addr, "v5-nl-b");
    a.set_read_timeout(Some(Duration::from_millis(200)))
        .unwrap();
    b.set_read_timeout(Some(Duration::from_millis(500)))
        .unwrap();

    // A subscribes to a/b with No Local = 1 (0x04), B subscribes with No Local = 0 (0x00).
    a.write_all(b"\x82\x09\0\x01\0\0\x03a/b\x04").unwrap();
    assert_eq!(receive(&mut a), b"\x90\x04\0\x01\0\0");
    b.write_all(b"\x82\x09\0\x01\0\0\x03a/b\0").unwrap();
    assert_eq!(receive(&mut b), b"\x90\x04\0\x01\0\0");

    // A publishes twice (second hits route cache): B receives both, A receives neither.
    a.write_all(b"\x30\x07\0\x03a/b\x001").unwrap();
    a.write_all(b"\x30\x07\0\x03a/b\x002").unwrap();
    assert_eq!(receive(&mut b), b"\x30\x07\0\x03a/b\x001");
    assert_eq!(receive(&mut b), b"\x30\x07\0\x03a/b\x002");
    assert!(a.read(&mut [0u8; 64]).is_err());

    // B publishes: both A and B receive.
    b.write_all(b"\x30\x07\0\x03a/b\x003").unwrap();
    assert_eq!(receive(&mut a), b"\x30\x07\0\x03a/b\x003");
    assert_eq!(receive(&mut b), b"\x30\x07\0\x03a/b\x003");

    // A also subscribes to a/+ with No Local = 0: A must now receive its own publish to a/b.
    a.write_all(b"\x82\x09\0\x02\0\0\x03a/+\0").unwrap();
    assert_eq!(receive(&mut a), b"\x90\x04\0\x02\0\0");
    a.write_all(b"\x30\x07\0\x03a/b\x004").unwrap();
    assert_eq!(receive(&mut a), b"\x30\x07\0\x03a/b\x004");
    assert_eq!(receive(&mut b), b"\x30\x07\0\x03a/b\x004");

    // Unsubscribe a/+ and re-subscribe a/b with No Local = 0 (same QoS): A receives own publish.
    a.write_all(b"\xa2\x08\0\x03\0\0\x03a/+").unwrap();
    assert_eq!(receive(&mut a), b"\xb0\x04\0\x03\0\0");
    a.write_all(b"\x82\x09\0\x04\0\0\x03a/b\0").unwrap();
    assert_eq!(receive(&mut a), b"\x90\x04\0\x04\0\0");
    a.write_all(b"\x30\x07\0\x03a/b\x005").unwrap();
    assert_eq!(receive(&mut a), b"\x30\x07\0\x03a/b\x005");
    assert_eq!(receive(&mut b), b"\x30\x07\0\x03a/b\x005");
}

#[test]
fn v5_subscribe_retain_as_published() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 1, false, true);
    let mut rap1 = connect_v5(addr, "v5-rap-1");
    let mut rap0 = connect_v5(addr, "v5-rap-0");
    let mut pub_c = connect_v5(addr, "v5-rap-pub");

    // rap1 subscribes with RAP = 1 (0x08), rap0 with RAP = 0 (0x00).
    rap1.write_all(b"\x82\x09\0\x01\0\0\x03r/t\x08").unwrap();
    assert_eq!(receive(&mut rap1), b"\x90\x04\0\x01\0\0");
    rap0.write_all(b"\x82\x09\0\x01\0\0\x03r/t\0").unwrap();
    assert_eq!(receive(&mut rap0), b"\x90\x04\0\x01\0\0");

    // Live publish with RETAIN = 1 (0x31).
    pub_c.write_all(b"\x31\x07\0\x03r/t\x001").unwrap();
    assert_eq!(receive(&mut rap1), b"\x31\x07\0\x03r/t\x001");
    assert_eq!(receive(&mut rap0), b"\x30\x07\0\x03r/t\x001");

    // New subscriber with RAP = 0 still gets RETAIN = 1 for stored retained message.
    let mut late = connect_v5(addr, "v5-rap-late");
    late.write_all(b"\x82\x09\0\x01\0\0\x03r/t\0").unwrap();
    assert_eq!(receive(&mut late), b"\x90\x04\0\x01\0\0");
    assert_eq!(receive(&mut late), b"\x31\x07\0\x03r/t\x001");
}

#[test]
fn v5_subscribe_retain_handling() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 1, false, true);
    let mut pub_c = connect_v5(addr, "v5-rh-pub");
    pub_c.write_all(b"\x31\x07\0\x03h/t\x001").unwrap();

    let mut sub = v5_session(addr, "v5-rh-sub", true, Some(60), false, false);
    sub.set_read_timeout(Some(Duration::from_millis(200)))
        .unwrap();

    // RH = 2 (0x20): never send retained on subscribe.
    sub.write_all(b"\x82\x09\0\x01\0\0\x03h/t\x20").unwrap();
    assert_eq!(receive(&mut sub), b"\x90\x04\0\x01\0\0");
    assert!(sub.read(&mut [0u8; 64]).is_err());

    // Unsubscribe so filter is no longer in session, then RH = 1 (0x10): sends retained.
    sub.write_all(b"\xa2\x08\0\x02\0\0\x03h/t").unwrap();
    assert_eq!(receive(&mut sub), b"\xb0\x04\0\x02\0\0");
    sub.write_all(b"\x82\x09\0\x03\0\0\x03h/t\x10").unwrap();
    assert_eq!(receive(&mut sub), b"\x90\x04\0\x03\0\0");
    assert_eq!(receive(&mut sub), b"\x31\x07\0\x03h/t\x001");

    // Re-subscribe with RH = 1 and different QoS (0x11): filter already exists -> no retained.
    sub.write_all(b"\x82\x09\0\x04\0\0\x03h/t\x11").unwrap();
    assert_eq!(receive(&mut sub), b"\x90\x04\0\x04\0\x01");
    assert!(sub.read(&mut [0u8; 64]).is_err());

    // Re-subscribe with RH = 0 (0x01): always sends retained.
    sub.write_all(b"\x82\x09\0\x05\0\0\x03h/t\x01").unwrap();
    assert_eq!(receive(&mut sub), b"\x90\x04\0\x05\0\x01");
    assert_eq!(receive(&mut sub), b"\x31\x07\0\x03h/t\x001");

    // Reconnect persistent session: filter still exists -> RH = 1 does not send retained.
    drop(sub);
    let mut sub2 = TcpStream::connect(addr).unwrap();
    sub2.set_read_timeout(Some(Duration::from_millis(200)))
        .unwrap();
    sub2.write_all(b"\x10\x1b\0\x04MQTT\x05\0\0\x3c\x05\x11\0\0\0\x3c\0\x09v5-rh-sub")
        .unwrap();
    assert_eq!(receive(&mut sub2)[..4], [0x20, 0x08, 0x01, 0x00]);
    sub2.write_all(b"\x82\x09\0\x06\0\0\x03h/t\x10").unwrap();
    assert_eq!(receive(&mut sub2), b"\x90\x04\0\x06\0\0");
    assert!(sub2.read(&mut [0u8; 64]).is_err());
}

#[test]
fn v5_message_expiry_retained() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 1, false, true);
    let mut pub_c = connect_v5(addr, "v5-exp-pub");
    // PUBLISH QoS 0, RETAIN=1, topic "e/r", prop len=5, 0x02 + u32(1), payload "1"
    pub_c
        .write_all(b"\x31\x0c\0\x03e/r\x05\x02\0\0\0\x011")
        .unwrap();

    let mut sub1 = connect_v5(addr, "v5-exp-s1");
    sub1.write_all(b"\x82\x09\0\x01\0\0\x03e/r\0").unwrap();
    assert_eq!(receive(&mut sub1), b"\x90\x04\0\x01\0\0");
    let msg = receive(&mut sub1);
    assert_eq!(msg[msg.len() - 1], b'1');

    std::thread::sleep(Duration::from_millis(1200));
    let mut sub2 = connect_v5(addr, "v5-exp-s2");
    sub2.set_read_timeout(Some(Duration::from_millis(200)))
        .unwrap();
    sub2.write_all(b"\x82\x09\0\x01\0\0\x03e/r\0").unwrap();
    assert_eq!(receive(&mut sub2), b"\x90\x04\0\x01\0\0");
    assert!(sub2.read(&mut [0u8; 64]).is_err());
}

#[test]
fn v5_message_expiry_offline_queue() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 1, false, true);
    let mut sub = v5_session(addr, "v5-exp-off", true, Some(60), false, false);
    sub.write_all(b"\x82\x09\0\x01\0\0\x03e/q\x01").unwrap();
    assert_eq!(receive(&mut sub), b"\x90\x04\0\x01\0\x01");
    drop(sub);

    let mut pub_c = connect_v5(addr, "v5-exp-opub");
    // Message 1: QoS 1, expiry = 1s, payload "old"
    pub_c
        .write_all(b"\x32\x10\0\x03e/q\0\x01\x05\x02\0\0\0\x01old")
        .unwrap();
    assert_eq!(receive(&mut pub_c)[..4], [0x40, 0x02, 0x00, 0x01]);
    // Message 2: QoS 1, no expiry, payload "keep"
    pub_c.write_all(b"\x32\x0c\0\x03e/q\0\x02\0keep").unwrap();
    assert_eq!(receive(&mut pub_c)[..4], [0x40, 0x02, 0x00, 0x02]);

    std::thread::sleep(Duration::from_millis(1200));
    let mut sub2 = TcpStream::connect(addr).unwrap();
    sub2.set_read_timeout(Some(Duration::from_millis(500)))
        .unwrap();
    sub2.write_all(b"\x10\x1c\0\x04MQTT\x05\0\0\x3c\x05\x11\0\0\0\x3c\0\x0av5-exp-off")
        .unwrap();
    assert_eq!(receive(&mut sub2)[..4], [0x20, 0x08, 0x01, 0x00]);
    let msg = receive(&mut sub2);
    assert_eq!(&msg[..7], b"\x32\x0c\0\x03e/q");
    assert_eq!(&msg[msg.len() - 4..], b"keep");
}

#[test]
fn v5_publish_properties_forwarding() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 1, false, true);
    let mut sub = connect_v5(addr, "v5-props-sub");
    sub.write_all(b"\x82\x09\0\x01\0\0\x03p/t\0").unwrap();
    assert_eq!(receive(&mut sub), b"\x90\x04\0\x01\0\0");

    let mut pub_c = connect_v5(addr, "v5-props-pub");
    // Properties:
    // 0x01 0x01 (Payload Format Indicator = 1)
    // 0x03 0x0003 "txt" (Content Type)
    // 0x08 0x0003 "r/t" (Response Topic)
    // 0x09 0x0002 "cd" (Correlation Data)
    // 0x26 0x0001 "k" 0x0001 "v" (User Property)
    let props = b"\x01\x01\x03\0\x03txt\x08\0\x03r/t\x09\0\x02cd\x26\0\x01k\0\x01v";
    let mut pkt = vec![0x31, (2 + 3 + 1 + props.len() + 2) as u8, 0, 3];
    pkt.extend_from_slice(b"p/t");
    pkt.push(props.len() as u8);
    pkt.extend_from_slice(props);
    pkt.extend_from_slice(b"hi");
    pub_c.write_all(&pkt).unwrap();

    let live = receive(&mut sub);
    assert_eq!(live[0], 0x30);
    assert_eq!(&live[1..], &pkt[1..]);

    // Retained delivery preserves properties too.
    let mut late = connect_v5(addr, "v5-props-late");
    late.write_all(b"\x82\x09\0\x01\0\0\x03p/t\0").unwrap();
    assert_eq!(receive(&mut late), b"\x90\x04\0\x01\0\0");
    assert_eq!(receive(&mut late), pkt);
}

#[test]
fn v5_subscribe_identifier() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 1, false, true);
    let mut bad = connect_v5(addr, "v5-subid-bad");
    // Subscription Identifier = 0 -> Protocol Error (0x82)
    bad.write_all(b"\x82\x0b\0\x01\x02\x0b\0\0\x03s/a\0")
        .unwrap();
    assert_eq!(receive(&mut bad), b"\xe0\x02\x82\0");

    let mut sub = connect_v5(addr, "v5-subid-ok");
    sub.write_all(b"\x82\x0b\0\x01\x02\x0b\x01\0\x03s/a\0")
        .unwrap();
    assert_eq!(receive(&mut sub), b"\x90\x04\0\x01\0\0");

    let mut pub_c = connect_v5(addr, "v5-subid-pub");
    pub_c.write_all(b"\x30\x08\0\x03s/a\0hi").unwrap();
    assert_eq!(receive(&mut sub), b"\x30\x0a\0\x03s/a\x02\x0b\x01hi");
}

#[test]
fn v5_qos2_properties_dup_and_shared_after_cache_hit() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 1, true, true);
    let mut sub = connect_v5_with_qos2(addr, "regular", true);
    let mut publisher = connect_v5_with_qos2(addr, "sender", true);
    sub.write_all(b"\x82\x0b\0\x01\x02\x0b\x07\0\x03s/a\0")
        .unwrap();
    assert_eq!(receive(&mut sub), b"\x90\x04\0\x01\0\0");
    for id in [1, 2] {
        publisher
            .write_all(&[0x34, 9, 0, 3, b's', b'/', b'a', 0, id, 0, b'x'])
            .unwrap();
        assert_eq!(receive(&mut publisher), [0x50, 2, 0, id]);
        assert_eq!(receive(&mut sub), b"\x30\x09\0\x03s/a\x02\x0b\x07x");
        publisher.write_all(&[0x62, 2, 0, id]).unwrap();
        assert_eq!(receive(&mut publisher), [0x70, 2, 0, id]);
    }
    let mut packet = *b"\x34\x10\0\x03s/a\0\x03\x07\x02\0\0\0\x3c\x01\x01y";
    publisher.write_all(&packet).unwrap();
    assert_eq!(receive(&mut publisher), [0x50, 2, 0, 3]);
    packet[0] |= 8;
    publisher.write_all(&packet).unwrap();
    assert_eq!(receive(&mut publisher), [0x50, 2, 0, 3]);
    assert_eq!(
        receive(&mut sub),
        b"\x30\x10\0\x03s/a\x09\x02\0\0\0\x3c\x0b\x07\x01\x01y"
    );
    publisher.write_all(&[0x62, 2, 0, 3]).unwrap();
    assert_eq!(receive(&mut publisher), [0x70, 2, 0, 3]);

    let mut group = connect_v5_with_qos2(addr, "group", true);
    group
        .write_all(b"\x82\x12\0\x01\0\0\x0c$share/g/s/a\0")
        .unwrap();
    assert_eq!(receive(&mut group), b"\x90\x04\0\x01\0\0");
    publisher.write_all(b"\x34\x09\0\x03s/a\0\x04\0z").unwrap();
    assert_eq!(receive(&mut publisher), [0x50, 2, 0, 4]);
    assert_eq!(receive(&mut sub), b"\x30\x09\0\x03s/a\x02\x0b\x07z");
    assert_eq!(receive(&mut group), b"\x30\x07\0\x03s/a\0z");
    publisher.write_all(&[0x62, 2, 0, 4]).unwrap();
    assert_eq!(receive(&mut publisher), [0x70, 2, 0, 4]);
}

#[test]
fn v5_shared_subscriptions() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 1, false, true);
    let mut s1 = connect_v5(addr, "v5-sh-1");
    let mut s2 = connect_v5(addr, "v5-sh-2");
    s1.set_read_timeout(Some(Duration::from_millis(300)))
        .unwrap();
    s2.set_read_timeout(Some(Duration::from_millis(300)))
        .unwrap();

    // Invalid $share filters -> 0x8f (Topic Filter Invalid)
    for bad in [
        b"$share//a".as_slice(),
        b"$share/g/".as_slice(),
        b"$share/g".as_slice(),
    ] {
        let mut pkt = vec![0x82, (6 + bad.len()) as u8, 0, 1, 0];
        pkt.extend_from_slice(&(bad.len() as u16).to_be_bytes());
        pkt.extend_from_slice(bad);
        pkt.push(0);
        s1.write_all(&pkt).unwrap();
        assert_eq!(receive(&mut s1), b"\x90\x04\0\x01\0\x8f");
    }

    s1.write_all(b"\x82\x13\0\x02\0\0\x0d$share/g/sh/t\0")
        .unwrap();
    assert_eq!(receive(&mut s1), b"\x90\x04\0\x02\0\0");
    s2.write_all(b"\x82\x13\0\x02\0\0\x0d$share/g/sh/t\0")
        .unwrap();
    assert_eq!(receive(&mut s2), b"\x90\x04\0\x02\0\0");

    let mut pub_c = connect_v5(addr, "v5-sh-pub");
    for i in 0..4u8 {
        let pkt = [0x30, 0x08, 0, 4, b's', b'h', b'/', b't', 0, b'0' + i];
        pub_c.write_all(&pkt).unwrap();
    }
    let mut c1 = 0;
    let mut c2 = 0;
    while !receive(&mut s1).is_empty() {
        c1 += 1;
        if c1 == 2 {
            break;
        }
    }
    while !receive(&mut s2).is_empty() {
        c2 += 1;
        if c2 == 2 {
            break;
        }
    }
    assert_eq!(c1, 2);
    assert_eq!(c2, 2);
    assert!(s1.read(&mut [0u8; 64]).is_err());
    assert!(s2.read(&mut [0u8; 64]).is_err());

    // Unsubscribe s1 -> all new messages go to s2.
    s1.write_all(b"\xa2\x12\0\x03\0\0\x0d$share/g/sh/t")
        .unwrap();
    assert_eq!(receive(&mut s1), b"\xb0\x04\0\x03\0\0");
    pub_c.write_all(b"\x30\x08\0\x04sh/t\0x").unwrap();
    assert_eq!(receive(&mut s2), b"\x30\x08\0\x04sh/t\0x");
    assert!(s1.read(&mut [0u8; 64]).is_err());
}

#[test]
fn ws_connect_pub_sub_on_mqtt_path() {
    let (_broker, addr) = start_broker(2);
    let mut ws = TcpStream::connect(addr).unwrap();
    ws.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    ws.write_all(
        b"GET /mqtt HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: mqtt\r\n\r\n",
    )
    .unwrap();
    let mut buf = [0u8; 512];
    let n = ws.read(&mut buf).unwrap();
    let resp = std::str::from_utf8(&buf[..n]).unwrap();
    assert!(resp.starts_with("HTTP/1.1 101 Switching Protocols"));

    fn masked(ws: &mut TcpStream, opcode: u8, data: &[u8]) {
        let mask = [0x12, 0x34, 0x56, 0x78];
        let mut frame = vec![opcode, 0x80 | data.len() as u8];
        frame.extend(mask);
        frame.extend(data.iter().enumerate().map(|(i, b)| b ^ mask[i & 3]));
        ws.write_all(&frame).unwrap();
    }

    // PONG is a barrier: the first half has already entered the MQTT parser.
    let connect = b"\x10\x0f\0\x04MQTT\x04\x02\0\x3c\0\x03ws1";
    masked(&mut ws, 0x82, &connect[..8]);
    masked(&mut ws, 0x89, b"x");
    ws.read_exact(&mut buf[..3]).unwrap();
    assert_eq!(&buf[..3], b"\x8a\x01x");
    masked(&mut ws, 0x82, &connect[8..]);
    ws.read_exact(&mut buf[..6]).unwrap();
    assert_eq!(&buf[..6], b"\x82\x04\x20\x02\x00\x00");
    for _ in 0..2 {
        masked(&mut ws, 0x82, b"\xc0\0");
        ws.read_exact(&mut buf[..4]).unwrap();
        assert_eq!(&buf[..4], b"\x82\x02\xd0\0");
    }
}

#[test]
fn v5_no_local_after_remote_recipient_preserves_ack_order() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 1, true, true);
    let mut remote = v5_session(addr, "remote", true, None, false, true);
    let mut sender = v5_session(addr, "sender", true, None, false, true);
    remote.write_all(b"\x82\x09\0\x01\0\0\x03a/b\x01").unwrap();
    assert_eq!(receive(&mut remote), [144, 4, 0, 1, 0, 1]);
    sender.write_all(b"\x82\x09\0\x01\0\0\x03a/b\x05").unwrap();
    assert_eq!(receive(&mut sender), [144, 4, 0, 1, 0, 1]);
    for (id, header) in [(1, 0x32), (2, 0x34), (3, 0x35)] {
        sender
            .write_all(&make_publish(header, b"a/b", id, &[0, id as u8]))
            .unwrap();
        assert_eq!(
            receive(&mut sender),
            [if id == 1 { 64 } else { 80 }, 2, 0, id as u8]
        );
        if id != 1 {
            sender.write_all(&[98, 2, 0, id as u8]).unwrap();
            assert_eq!(receive(&mut sender), [112, 2, 0, id as u8]);
        }
        let frame = receive(&mut remote);
        assert_eq!(frame[0], 0x32);
        assert_eq!(frame.last(), Some(&(id as u8)));
        remote.write_all(&[64, 2, frame[7], frame[8]]).unwrap();
        sender.write_all(&[192, 0]).unwrap();
        assert_eq!(receive(&mut sender), [208, 0]);
    }
}

#[test]
fn v5_live_properties_survive_warm_route() {
    let (_broker, addr) = start_broker_with_all_options(2, None, 1, false, true);
    let mut sub = connect_v5(addr, "recipient");
    let mut sender = connect_v5(addr, "sender");
    sub.write_all(b"\x82\x09\0\x01\0\0\x03a/b\0").unwrap();
    assert_eq!(receive(&mut sub), [144, 4, 0, 1, 0, 0]);
    for _ in 0..2 {
        let msg = b"\x30\x0d\0\x03a/b\x06\x03\0\x03txtx";
        sender.write_all(msg).unwrap();
        assert_eq!(receive(&mut sub), msg);
    }
}

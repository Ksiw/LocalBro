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
    let (_broker, addr) = start_broker(2);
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
    use mqtt5::broker::auth::PasswordAuthProvider;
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
    use mqtt5::broker::auth::PasswordAuthProvider;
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
    use mqtt5::broker::auth::PasswordAuthProvider;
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
    use mqtt5::broker::auth::PasswordAuthProvider;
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
    assert_eq!(receive(&mut stream), b"\x20\x05\0\0\x02\x24\x01");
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
        .write_all(b"\x10\x14\0\x04MQTT\x05\x02\0\0\x05\x27\0\0\x04\0\0\x02id")
        .unwrap();
    assert_eq!(receive(&mut rejected), b"\x20\x03\0\x83\0");
    let mut qos = connect_v5(addr, "v5-qos");
    qos.write_all(b"\x34\x09\0\x03a/b\0\x01\0x").unwrap();
    assert_eq!(receive(&mut qos), b"\xe0\x02\x9b\0");
    let mut properties = connect_v5(addr, "v5-props");
    properties
        .write_all(b"\x30\x0a\0\x03a/b\x02\x01\x01hi")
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
    assert_eq!(receive(&mut v5), b"\x20\x05\0\0\x02\x24\x01");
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
    // A nonzero Session Expiry is well-formed but not supported by this subset.
    let body = b"\0\x04MQTT\x05\x02\0\0\x05\x11\0\0\0\x01\0\x02id";
    let mut client = TcpStream::connect(addr).unwrap();
    client
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut connect = vec![0x10, body.len() as u8];
    connect.extend_from_slice(body);
    client.write_all(&connect).unwrap();
    assert_eq!(receive(&mut client), b"\x20\x03\0\x83\0");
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

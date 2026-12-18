mod will;
mod ack;
mod aliases;
mod bridges;
mod fanout;
mod outgoing;
mod expiry;
mod masks;
mod maintenance;
mod slots;
use maintenance::Clients;
mod pressure;
#[allow(dead_code)]
mod qos2;
mod retained;
mod routes;
#[cfg(feature = "security-preparation")]
#[allow(dead_code)]
mod security;
mod transport;
mod ws;

use mio::net::TcpStream;
use mio::{Events, Interest, Poll, Token, Waker};
use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const WAKE: Token = Token(0);
/// Maximum MQTT packet size (16 MiB payload + 5-byte fixed header & `VarInt`).
const MAX_INPUT_BUFFER: usize = 16 * 1024 * 1024 + 5;
/// Threshold above which idle per-connection buffers shrink back to save RAM.
const LARGE_BUFFER: usize = 256 * 1024;
/// Socket read chunk size (64 KiB, matches typical TCP receive window / L2 cache).
const READ_SLICE: usize = 64 * 1024;
/// Per-client outbound buffer cap (4 MiB) before slow-consumer backpressure triggers.
const MAX_CLIENT_OUTPUT: usize = 4 * 1024 * 1024;
/// Maximum in-flight `QoS` 1/2 deliveries (bounded by 16-bit MQTT Packet IDs).
const MAX_PENDING_DELIVERIES: usize = 65_535;
/// Bounded cross-worker channel depth to apply backpressure without unbounded queueing.
const WORK_QUEUE_CAPACITY: usize = 64;
/// Maximum deliveries drained per event-loop tick to balance throughput and fairness.
const MAX_BATCH_DELIVERIES: usize = 8192;
/// Maximum queued bytes per offline persistent session (4 MiB).
const MAX_SESSION_BYTES: usize = 4 * 1024 * 1024;
/// Deadline for receiving MQTT CONNECT after TCP/TLS accept.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

include!("types.rs");
include!("client.rs");
include!("client_v5.rs");
include!("codec.rs");
include!("routing.rs");
include!("connect.rs");
include!("packet.rs");
include!("packet_publish.rs");
include!("packet_control.rs");
include!("dispatch.rs");
include!("worker.rs");
include!("server.rs");

#[cfg(test)]
#[path = "mod_tests_a.rs"]
mod tests_a;
#[cfg(test)]
#[path = "mod_tests_b.rs"]
mod tests_b;

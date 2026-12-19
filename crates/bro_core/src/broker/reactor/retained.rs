//! Periodic retained snapshot. The network workers only update memory.
use super::{RetainedMessage, Shared, MAX_INPUT_BUFFER};
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[derive(serde::Deserialize)]
struct LegacyRetained {
    topic: String,
    payload: Vec<u8>,
    qos: String,
}

fn load_legacy_json(dir: &Path, out: &mut HashMap<String, RetainedMessage>) {
    for candidate in [dir.to_path_buf(), dir.join("retained")] {
        let Ok(entries) = fs::read_dir(candidate) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|s| s.to_str()) != Some("json") {
                continue;
            }
            let Ok(bytes) = fs::read(&path) else {
                continue;
            };
            let Ok(legacy) = serde_json::from_slice::<LegacyRetained>(&bytes) else {
                continue;
            };
            let qos = match legacy.qos.as_str() {
                "AtMostOnce" => 0,
                "AtLeastOnce" => 1,
                "ExactlyOnce" => 2,
                _ => continue,
            };
            if legacy.topic.is_empty() || legacy.payload.is_empty() {
                continue;
            }
            out.entry(legacy.topic).or_insert_with(|| RetainedMessage {
                payload: Arc::from(legacy.payload),
                qos,
                expires_at: None,
                props: None,
            });
        }
    }
}

const MAGIC: &[u8; 8] = b"LBRETAIN";
const MAGIC_V2: &[u8; 8] = b"LBRETAI2";
const MAX_SNAPSHOT: usize = 256 * 1024 * 1024;

fn crc32(data: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &byte in data {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0xedb8_8320 & 0u32.wrapping_sub(crc & 1));
        }
    }
    !crc
}
fn bad() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid retained snapshot")
}
fn read_u32(data: &[u8], pos: &mut usize) -> io::Result<usize> {
    let b = take(data, pos, 4)?;
    Ok(u32::from_le_bytes(b.try_into().unwrap()) as usize)
}
fn take<'a>(data: &'a [u8], pos: &mut usize, len: usize) -> io::Result<&'a [u8]> {
    let end = pos
        .checked_add(len)
        .filter(|&v| v <= data.len())
        .ok_or_else(bad)?;
    let result = &data[*pos..end];
    *pos = end;
    Ok(result)
}
fn read_u64(data: &[u8], pos: &mut usize) -> io::Result<u64> {
    let b = take(data, pos, 8)?;
    Ok(u64::from_le_bytes(b.try_into().unwrap()))
}
fn put_u32(out: &mut Vec<u8>, n: usize) -> io::Result<()> {
    out.extend_from_slice(&u32::try_from(n).map_err(|_| bad())?.to_le_bytes());
    Ok(())
}
fn put_u64(out: &mut Vec<u8>, n: u64) {
    out.extend_from_slice(&n.to_le_bytes());
}
fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}
fn encode(entries: &HashMap<String, RetainedMessage>) -> io::Result<Vec<u8>> {
    let now_inst = Instant::now();
    let now_ms = now_unix_ms();
    let live: Vec<_> = entries
        .iter()
        .filter(|(_, msg)| msg.expires_at.is_none_or(|exp| exp > now_inst))
        .collect();
    let mut out = MAGIC_V2.to_vec();
    put_u32(&mut out, live.len())?;
    for (topic, msg) in live {
        let exp_ms = match msg.expires_at {
            Some(exp) => {
                let rem = exp.saturating_duration_since(now_inst).as_millis();
                now_ms
                    .saturating_add(u64::try_from(rem).unwrap_or(u64::MAX))
                    .max(1)
            }
            None => 0,
        };
        let props_len = msg.props.as_ref().map_or(0, |p| p.len());
        put_u32(&mut out, topic.len())?;
        put_u32(&mut out, msg.payload.len())?;
        out.push(msg.qos);
        put_u64(&mut out, exp_ms);
        put_u32(&mut out, props_len)?;
        out.extend_from_slice(topic.as_bytes());
        out.extend_from_slice(&msg.payload);
        if let Some(props) = &msg.props {
            out.extend_from_slice(props);
        }
        if out.len() > MAX_SNAPSHOT - 4 {
            return Err(io::Error::other("retained snapshot exceeds size limit"));
        }
    }
    let crc = crc32(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    Ok(out)
}
fn decode(data: &[u8]) -> io::Result<HashMap<String, RetainedMessage>> {
    if data.len() < 16 || data.len() > MAX_SNAPSHOT {
        return Err(bad());
    }
    let end = data.len() - 4;
    if crc32(&data[..end]) != u32::from_le_bytes(data[end..].try_into().unwrap()) {
        return Err(bad());
    }
    let data = &data[..end];
    let mut pos = 0;
    let magic = take(data, &mut pos, 8)?;
    let is_v2 = if magic == MAGIC_V2 {
        true
    } else if magic == MAGIC {
        false
    } else {
        return Err(bad());
    };
    let count = read_u32(data, &mut pos)?;
    if count > data.len() / 10 {
        return Err(bad());
    }
    let now_inst = Instant::now();
    let now_ms = now_unix_ms();
    let mut result = HashMap::new();
    for _ in 0..count {
        let topic_len = read_u32(data, &mut pos)?;
        let payload_len = read_u32(data, &mut pos)?;
        let qos = take(data, &mut pos, 1)?[0];
        let (expires_at, props_len) = if is_v2 {
            let exp_ms = read_u64(data, &mut pos)?;
            let plen = read_u32(data, &mut pos)?;
            let exp = if exp_ms == 0 {
                None
            } else if exp_ms <= now_ms {
                Some(None) // marker for expired
            } else {
                Some(Some(now_inst + Duration::from_millis(exp_ms - now_ms)))
            };
            (exp, plen)
        } else {
            (None, 0)
        };
        if topic_len == 0
            || topic_len > u16::MAX as usize
            || payload_len == 0
            || payload_len > MAX_INPUT_BUFFER
            || props_len > MAX_INPUT_BUFFER
            || qos > 2
        {
            return Err(bad());
        }
        let topic = std::str::from_utf8(take(data, &mut pos, topic_len)?).map_err(|_| bad())?;
        if topic.contains(['#', '+', '\0']) {
            return Err(bad());
        }
        let payload = Arc::from(take(data, &mut pos, payload_len)?);
        let props = if props_len > 0 {
            Some(Arc::from(take(data, &mut pos, props_len)?))
        } else {
            None
        };
        if let Some(None) = expires_at {
            // Expired entry: skip inserting, but we already consumed its bytes.
            continue;
        }
        let expires_at = expires_at.flatten();
        if result
            .insert(
                topic.to_owned(),
                RetainedMessage {
                    payload,
                    qos,
                    expires_at,
                    props,
                },
            )
            .is_some()
        {
            return Err(bad());
        }
    }
    if pos != data.len() {
        return Err(bad());
    }
    Ok(result)
}

pub(crate) struct Snapshot {
    dir: PathBuf,
    _lock: File,
}
impl Snapshot {
    pub(crate) fn open(dir: &Path) -> io::Result<(Self, HashMap<String, RetainedMessage>)> {
        fs::create_dir_all(dir)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join("retained.lock"))?;
        lock.try_lock()
            .map_err(|e| io::Error::other(format!("retained snapshot is locked: {e}")))?;
        let path = dir.join("retained.bin");
        let entries = match File::open(path) {
            Ok(file) => {
                let mut data = Vec::new();
                file.take((MAX_SNAPSHOT + 1) as u64)
                    .read_to_end(&mut data)?;
                decode(&data)?
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                let mut map = HashMap::new();
                load_legacy_json(dir, &mut map);
                map
            }
            Err(e) => return Err(e),
        };
        Ok((
            Self {
                dir: dir.to_owned(),
                _lock: lock,
            },
            entries,
        ))
    }
    fn write(&self, entries: &HashMap<String, RetainedMessage>) -> io::Result<()> {
        let data = encode(entries)?;
        let temp = self.dir.join("retained.tmp");
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&temp)?;
        file.write_all(&data)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temp, self.dir.join("retained.bin"))?;
        File::open(&self.dir)?.sync_all()
    }
    pub(crate) fn run(
        self,
        shared: Arc<Shared>,
        interval: Duration,
    ) -> (mpsc::Sender<()>, thread::JoinHandle<io::Result<()>>) {
        let (stop, receive) = mpsc::channel();
        let handle = thread::spawn(move || {
            let mut saved = 0;
            loop {
                let stopping = match receive.recv_timeout(interval) {
                    Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => true,
                    Err(mpsc::RecvTimeoutError::Timeout) => false,
                };
                let snapshot = {
                    let router = shared.router.lock().unwrap();
                    if router.retained_generation == saved {
                        None
                    } else {
                        Some((router.retained_generation, router.retained.clone()))
                    }
                };
                if let Some((generation, entries)) = snapshot {
                    match self.write(&entries) {
                        Ok(()) => saved = generation,
                        Err(error) if stopping => return Err(error),
                        Err(error) => eprintln!("retained snapshot: {error}"),
                    }
                }
                if stopping {
                    return Ok(());
                }
            }
        });
        (stop, handle)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn roundtrip_and_corruption() {
        let entries = HashMap::from([(
            "a/b".to_owned(),
            RetainedMessage {
                payload: Arc::from(&b"abc"[..]),
                qos: 1,
                expires_at: None,
                props: None,
            },
        )]);
        let mut data = encode(&entries).unwrap();
        let decoded = decode(&data).unwrap();
        assert_eq!(&*decoded["a/b"].payload, b"abc");
        assert_eq!(decoded["a/b"].qos, 1);
        data[12] ^= 1;
        assert!(decode(&data).is_err());
    }

    #[test]
    fn restart_preserves_properties_and_discards_expired_records() {
        let dir = std::env::temp_dir().join(format!("mio-expiry-{}", std::process::id()));
        let (writer, _) = Snapshot::open(&dir).unwrap();
        let deadline = Instant::now() + Duration::from_secs(60);
        let entries = HashMap::from([(
            "t".to_owned(),
            RetainedMessage {
                payload: Arc::from(&b"x"[..]),
                qos: 2,
                expires_at: Some(deadline),
                props: Some(Arc::from([1, 1])),
            },
        )]);
        writer.write(&entries).unwrap();
        drop(writer);
        let (reader, restored) = Snapshot::open(&dir).unwrap();
        assert_eq!(restored["t"].props.as_deref(), Some(&[1, 1][..]));
        let actual = restored["t"].expires_at.unwrap();
        assert!(
            actual.max(deadline).duration_since(actual.min(deadline)) < Duration::from_millis(100)
        );
        drop(reader);

        // Simulate a restart after expiry without sleeping or adjusting the clock.
        let mut data = encode(&entries).unwrap();
        data.truncate(data.len() - 4);
        data[21..29].copy_from_slice(&1u64.to_le_bytes());
        data.extend_from_slice(&crc32(&data).to_le_bytes());
        fs::write(dir.join("retained.bin"), data).unwrap();
        assert!(Snapshot::open(&dir).unwrap().1.is_empty());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn legacy_binary_snapshot_remains_readable() {
        let mut data = MAGIC.to_vec();
        for n in [1, 1, 1] {
            put_u32(&mut data, n).unwrap();
        }
        data.extend([1, b't', b'x']);
        data.extend_from_slice(&crc32(&data).to_le_bytes());
        let restored = decode(&data).unwrap();
        assert_eq!(restored["t"].payload.as_ref(), b"x");
        assert!(restored["t"].expires_at.is_none() && restored["t"].props.is_none());
    }

    #[test]
    fn loads_legacy_0718_json_without_modifying_source() {
        let dir = std::env::temp_dir().join(format!(
            "mio-legacy-ret-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let sub = dir.join("retained");
        fs::create_dir_all(&sub).unwrap();
        let json_path = sub.join("%24SYS%2Fbroker%2Fversion.json");
        let raw = r#"{"topic":"$SYS/broker/version","payload":[48,46,55],"qos":"AtLeastOnce"}"#;
        fs::write(&json_path, raw).unwrap();
        let (_snap, entries) = Snapshot::open(&dir).unwrap();
        assert_eq!(&*entries["$SYS/broker/version"].payload, b"0.7");
        assert_eq!(entries["$SYS/broker/version"].qos, 1);
        assert_eq!(fs::read_to_string(&json_path).unwrap(), raw);
        let _ = fs::remove_dir_all(&dir);
    }
}

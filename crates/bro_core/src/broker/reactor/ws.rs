//! Minimal WebSocket (RFC 6455) framing and handshake for MQTT over WS/WSS.
use base64::{engine::general_purpose::STANDARD, Engine};
use std::io;

const GUID: &str = "258EAFA5-E914-4714-95CA-C5AB0DC85B11";

#[derive(Default)]
pub(super) struct WsState {
    in_fragment: bool,
    pub(super) handshake_done: bool,
    pub(super) raw_in: Vec<u8>,
    pub(super) framed_end: usize,
}

pub(super) fn try_handshake(raw: &mut Vec<u8>) -> io::Result<Option<Vec<u8>>> {
    let Some(end) = raw.windows(4).position(|w| w == b"\r\n\r\n") else {
        if raw.len() > 8192 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "ws header too large",
            ));
        }
        return Ok(None);
    };
    if end > 8192 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "ws header too large",
        ));
    }
    let head = std::str::from_utf8(&raw[..end])
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid ws header"))?;
    let mut lines = head.split("\r\n");
    let req = lines.next().unwrap_or("");
    let target = req
        .strip_prefix("GET ")
        .and_then(|r| r.strip_suffix(" HTTP/1.1"));
    if !target.is_some_and(|t| !t.contains(' ') && (t == "/mqtt" || t.starts_with("/mqtt?"))) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "ws path must be /mqtt",
        ));
    }
    let mut key = None;
    let mut host = false;
    let mut has_upgrade = false;
    let mut has_connection_upgrade = false;
    let mut version_ok = false;
    let mut protocol_ok = false;
    for line in lines {
        if let Some((name, val)) = line.split_once(':') {
            let name = name.trim();
            let val = val.trim();
            if name.eq_ignore_ascii_case("sec-websocket-key") {
                if key.replace(val).is_some()
                    || val.len() != 24
                    || !STANDARD.decode(val).is_ok_and(|bytes| bytes.len() == 16)
                {
                    return Err(io::ErrorKind::InvalidData.into());
                }
            } else if name.eq_ignore_ascii_case("host") {
                if host || val.is_empty() {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                host = true;
            } else if name.eq_ignore_ascii_case("upgrade") {
                has_upgrade = val.eq_ignore_ascii_case("websocket");
            } else if name.eq_ignore_ascii_case("connection") {
                has_connection_upgrade = val
                    .split(',')
                    .any(|t| t.trim().eq_ignore_ascii_case("upgrade"));
            } else if name.eq_ignore_ascii_case("sec-websocket-version") {
                version_ok = val == "13";
            } else if name.eq_ignore_ascii_case("sec-websocket-protocol") {
                protocol_ok |= val.split(',').any(|p| p.trim() == "mqtt");
            }
        }
    }
    if !host || !has_upgrade || !has_connection_upgrade || !version_ok || !protocol_ok {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid ws upgrade headers",
        ));
    }
    let Some(key) = key else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "missing Sec-WebSocket-Key",
        ));
    };
    let accept = accept_key(key);
    raw.drain(..end + 4);
    let resp = format!(
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Protocol: mqtt\r\n\r\n"
    );
    Ok(Some(resp.into_bytes()))
}

impl WsState {
    pub(super) fn decode_frames(
        &mut self,
        out_mqtt: &mut Vec<u8>,
        pong_out: &mut Vec<u8>,
    ) -> io::Result<bool> {
        let mut closed = false;
        let mut cursor = 0usize;
        let raw = &mut self.raw_in;
        loop {
            let rem = &raw[cursor..];
            if rem.len() < 2 {
                break;
            }
            let b0 = rem[0];
            let b1 = rem[1];
            let fin = (b0 & 0x80) != 0;
            let opcode = b0 & 0x0f;
            let masked = (b1 & 0x80) != 0;
            if !masked || b0 & 0x70 != 0 || (opcode >= 8 && (!fin || b1 & 0x7f > 125)) {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let mut len = u64::from(b1 & 0x7f);
            let mut pos = 2usize;
            if len == 126 {
                if rem.len() < pos + 2 {
                    break;
                }
                len = u64::from(u16::from_be_bytes([rem[pos], rem[pos + 1]]));
                if len < 126 {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                pos += 2;
            } else if len == 127 {
                if rem.len() < pos + 8 {
                    break;
                }
                len = u64::from_be_bytes(rem[pos..pos + 8].try_into().unwrap());
                if len <= 65535 {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                pos += 8;
            }
            let mask = if masked {
                if rem.len() < pos + 4 {
                    break;
                }
                let m = [rem[pos], rem[pos + 1], rem[pos + 2], rem[pos + 3]];
                pos += 4;
                Some(m)
            } else {
                None
            };
            let payload_len = usize::try_from(len)
                .ok()
                .filter(|&n| {
                    n <= 16 * 1024 * 1024 && out_mqtt.len().saturating_add(n) <= 16 * 1024 * 1024
                })
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "ws frame too large"))?;
            if rem.len() < pos + payload_len {
                break;
            }
            let mut payload = rem[pos..pos + payload_len].to_vec();
            if let Some(m) = mask {
                for (i, byte) in payload.iter_mut().enumerate() {
                    *byte ^= m[i & 3];
                }
            }
            cursor += pos + payload_len;
            match opcode {
                0x0 => {
                    if !self.in_fragment {
                        return Err(io::ErrorKind::InvalidData.into());
                    }
                    out_mqtt.extend_from_slice(&payload);
                    self.in_fragment = !fin;
                }
                0x2 => {
                    if self.in_fragment {
                        return Err(io::ErrorKind::InvalidData.into());
                    }
                    out_mqtt.extend_from_slice(&payload);
                    self.in_fragment = !fin;
                }
                0x8 => {
                    closed = true;
                    break;
                }
                0x9 => encode_frame(0x8a, &payload, pong_out),
                0xA => {}
                _ => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "unsupported ws opcode",
                    ))
                }
            }
        }
        if cursor > 0 {
            raw.drain(..cursor);
        }
        Ok(closed)
    }
}

pub(super) fn encode_frame(first_byte: u8, payload: &[u8], out: &mut Vec<u8>) {
    out.push(first_byte);
    let len = payload.len();
    if len < 126 {
        out.push(u8::try_from(len).unwrap_or_default());
    } else if let Ok(short) = u16::try_from(len) {
        out.push(126);
        out.extend_from_slice(&short.to_be_bytes());
    } else {
        out.push(127);
        out.extend_from_slice(&(len as u64).to_be_bytes());
    }
    out.extend_from_slice(payload);
}

fn accept_key(key: &str) -> String {
    let mut input = Vec::with_capacity(key.len() + GUID.len());
    input.extend_from_slice(key.as_bytes());
    input.extend_from_slice(GUID.as_bytes());
    let digest = sha1(&input);
    STANDARD.encode(digest)
}

#[expect(
    clippy::many_single_char_names,
    reason = "SHA-1 working words follow the standard a through e notation"
)]
fn sha1(data: &[u8]) -> [u8; 20] {
    let mut msg = data.to_vec();
    let bit_len = (data.len() as u64) * 8;
    msg.push(0x80);
    while (msg.len() % 64) != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());
    let mut h = [
        0x6745_2301u32,
        0xEFCD_AB89,
        0x98BA_DCFE,
        0x1032_5476,
        0xC3D2_E1F0,
    ];
    for chunk in msg.as_chunks::<64>().0 {
        let mut w = [0u32; 80];
        for i in 0..16 {
            w[i] = u32::from_be_bytes(chunk[i * 4..i * 4 + 4].try_into().unwrap());
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let [mut a, mut b, mut c, mut d, mut e] = h;
        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A82_7999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9_EBA1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDC),
                _ => (b ^ c ^ d, 0xCA62_C1D6),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
    }
    let mut out = [0u8; 20];
    for (i, val) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&val.to_be_bytes());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn require_mqtt_subprotocol() {
        let mut raw = b"GET /mqtt HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n".to_vec();
        assert!(try_handshake(&mut raw).is_err());
    }

    #[test]
    fn fragmented_across_reads_with_ping() {
        let mut ws = WsState::default();
        let (mut out, mut pong) = (vec![], vec![]);
        for b in [
            2, 129, 0, 0, 0, 0, 192, 137, 128, 0, 0, 0, 0, 128, 129, 0, 0, 0, 0, 0,
        ] {
            ws.raw_in.push(b);
            assert!(!ws.decode_frames(&mut out, &mut pong).unwrap());
        }
        assert_eq!(out, [192, 0]);
        assert_eq!(pong, [138, 0]);
        ws.raw_in.extend([128, 128, 0, 0, 0, 0]);
        assert!(ws.decode_frames(&mut out, &mut pong).is_err());
    }

    #[test]
    fn rfc6455_handshake_and_masked_frame() {
        let mut raw = b"GET /mqtt HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: mqtt\r\n\r\n".to_vec();
        let resp = try_handshake(&mut raw).unwrap().unwrap();
        let text = std::str::from_utf8(&resp).unwrap();
        assert!(text.contains("101 Switching Protocols"));
        assert_eq!(
            accept_key("dGhlIHNhbXBsZSBub25jZQ=="),
            "dQk1TMbjrN71afjkj0l6G300d/Y="
        );

        // Masked binary frame with payload "hi"
        let mask = [0x11u8, 0x22, 0x33, 0x44];
        let mut frame = vec![0x82, 0x82];
        frame.extend_from_slice(&mask);
        frame.push(b'h' ^ mask[0]);
        frame.push(b'i' ^ mask[1]);
        let mut mqtt = Vec::new();
        let mut pong = Vec::new();
        let mut ws = WsState {
            raw_in: frame,
            ..Default::default()
        };
        assert!(!ws.decode_frames(&mut mqtt, &mut pong).unwrap());
        assert_eq!(mqtt, b"hi");
    }
}

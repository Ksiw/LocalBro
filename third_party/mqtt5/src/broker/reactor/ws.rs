//! Minimal WebSocket (RFC 6455) framing and handshake for MQTT over WS/WSS.
use std::io;

const GUID: &str = "258EAFA5-E914-4714-95CA-C5AB0DC85B11";

pub(super) struct WsState {
    pub(super) handshake_done: bool,
    pub(super) raw_in: Vec<u8>,
    pub(super) framed_end: usize,
}

impl Default for WsState {
    fn default() -> Self {
        Self {
            handshake_done: false,
            raw_in: Vec::new(),
            framed_end: 0,
        }
    }
}

pub(super) fn try_handshake(raw: &mut Vec<u8>) -> io::Result<Option<Vec<u8>>> {
    let Some(end) = raw.windows(4).position(|w| w == b"\r\n\r\n") else {
        if raw.len() > 8192 {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "ws header too large"));
        }
        return Ok(None);
    };
    let head = std::str::from_utf8(&raw[..end])
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid ws header"))?;
    let mut lines = head.split("\r\n");
    let req = lines.next().unwrap_or("");
    if !req.starts_with("GET /mqtt ") && !req.starts_with("GET /mqtt?") {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "ws path must be /mqtt"));
    }
    let mut key = None;
    for line in lines {
        if let Some((name, val)) = line.split_once(':') {
            if name.trim().eq_ignore_ascii_case("sec-websocket-key") {
                key = Some(val.trim());
            }
        }
    }
    let Some(key) = key else {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "missing Sec-WebSocket-Key"));
    };
    let accept = accept_key(key);
    raw.drain(..end + 4);
    let resp = format!(
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Protocol: mqtt\r\n\r\n"
    );
    Ok(Some(resp.into_bytes()))
}

pub(super) fn decode_frames(raw: &mut Vec<u8>, out_mqtt: &mut Vec<u8>, pong_out: &mut Vec<u8>) -> io::Result<bool> {
    let mut closed = false;
    loop {
        if raw.len() < 2 {
            break;
        }
        let b0 = raw[0];
        let b1 = raw[1];
        let opcode = b0 & 0x0f;
        let masked = (b1 & 0x80) != 0;
        let mut len = u64::from(b1 & 0x7f);
        let mut pos = 2usize;
        if len == 126 {
            if raw.len() < pos + 2 {
                break;
            }
            len = u64::from(u16::from_be_bytes([raw[pos], raw[pos + 1]]));
            pos += 2;
        } else if len == 127 {
            if raw.len() < pos + 8 {
                break;
            }
            len = u64::from_be_bytes(raw[pos..pos + 8].try_into().unwrap());
            pos += 8;
        }
        let mask = if masked {
            if raw.len() < pos + 4 {
                break;
            }
            let m = [raw[pos], raw[pos + 1], raw[pos + 2], raw[pos + 3]];
            pos += 4;
            Some(m)
        } else {
            None
        };
        let payload_len = usize::try_from(len)
            .ok()
            .filter(|&n| n <= 16 * 1024 * 1024 && out_mqtt.len().saturating_add(n) <= 16 * 1024 * 1024)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "ws frame too large"))?;
        if raw.len() < pos + payload_len {
            break;
        }
        let mut payload = raw[pos..pos + payload_len].to_vec();
        if let Some(m) = mask {
            for (i, byte) in payload.iter_mut().enumerate() {
                *byte ^= m[i & 3];
            }
        }
        raw.drain(..pos + payload_len);
        match opcode {
            0x0 | 0x2 => out_mqtt.extend_from_slice(&payload),
            0x8 => {
                closed = true;
                break;
            }
            0x9 => encode_frame(0x8a, &payload, pong_out),
            0xA => {}
            _ => return Err(io::Error::new(io::ErrorKind::InvalidData, "unsupported ws opcode")),
        }
    }
    Ok(closed)
}

pub(super) fn encode_frame(first_byte: u8, payload: &[u8], out: &mut Vec<u8>) {
    out.push(first_byte);
    let len = payload.len();
    if len < 126 {
        out.push(len as u8);
    } else if len <= u16::MAX as usize {
        out.push(126);
        out.extend_from_slice(&(len as u16).to_be_bytes());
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
    base64_encode(&digest)
}

fn sha1(data: &[u8]) -> [u8; 20] {
    let mut msg = data.to_vec();
    let bit_len = (data.len() as u64) * 8;
    msg.push(0x80);
    while (msg.len() % 64) != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());
    let mut h = [0x67452301u32, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0];
    for chunk in msg.chunks_exact(64) {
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
                0..=19 => ((b & c) | ((!b) & d), 0x5A827999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9EBA1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1BBCDC),
                _ => (b ^ c ^ d, 0xCA62C1D6),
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

fn base64_encode(data: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity((data.len() + 2) / 3 * 4);
    for chunk in data.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = u32::from(*chunk.get(1).unwrap_or(&0));
        let b2 = u32::from(*chunk.get(2).unwrap_or(&0));
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 { TABLE[((n >> 6) & 63) as usize] as char } else { '=' });
        out.push(if chunk.len() > 2 { TABLE[(n & 63) as usize] as char } else { '=' });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc6455_handshake_and_masked_frame() {
        let mut raw = b"GET /mqtt HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n".to_vec();
        let resp = try_handshake(&mut raw).unwrap().unwrap();
        let text = std::str::from_utf8(&resp).unwrap();
        assert!(text.contains("101 Switching Protocols"));
        assert_eq!(accept_key("dGhlIHNhbXBsZSBub25jZQ=="), "dQk1TMbjrN71afjkj0l6G300d/Y=");

        // Masked binary frame with payload "hi"
        let mask = [0x11u8, 0x22, 0x33, 0x44];
        let mut frame = vec![0x82, 0x82];
        frame.extend_from_slice(&mask);
        frame.push(b'h' ^ mask[0]);
        frame.push(b'i' ^ mask[1]);
        let mut mqtt = Vec::new();
        let mut pong = Vec::new();
        assert!(!decode_frames(&mut frame, &mut mqtt, &mut pong).unwrap());
        assert_eq!(mqtt, b"hi");
    }
}

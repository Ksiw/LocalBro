fn pump_persistent(client: &mut Client, id: ClientId, shared: &Shared) -> io::Result<()> {
    let Some(session_id) = client.persistent_id.clone() else {
        return Ok(());
    };
    let mut router = shared.router.lock().unwrap();
    if router.connections.get(session_id.as_ref()) != Some(&id) {
        return Err(io::Error::new(
            io::ErrorKind::ConnectionAborted,
            "session taken over",
        ));
    }
    let Some(session) = router.sessions.get_mut(session_id.as_ref()) else {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "persistent session missing",
        ));
    };
    let limit = usize::from(client.v5_receive_maximum);
    while let Some(&packet_id) = client.replay.front() {
        if session.inflight.len().saturating_sub(client.replay.len()) >= limit {
            return Ok(());
        }
        let Some((_, message)) = session.inflight.get(&packet_id) else {
            client.replay.pop_front();
            continue;
        };
        if session.await_pubcomp.contains(packet_id) {
            client.queue(&[0x62, 2, packet_id.to_be_bytes()[0], packet_id.to_be_bytes()[1]])?;
        } else {
            if !client.can_queue_stored(message) {
                return Ok(());
            }
            client.queue_stored(message, packet_id, true)?;
        }
        client.replay.pop_front();
    }
    let now = Instant::now();
    while let Some(message) = session.pending.front() {
        if message.expires_at.is_some_and(|exp| exp <= now) {
            session.pending.pop_front();
            continue;
        }
        if session.inflight.len() >= limit || !client.can_queue_stored(message) {
            break;
        }
        let Some(packet_id) = session.active_ids.next_free(session.next_id) else {
            break;
        };
        client.queue_stored(message, packet_id, false)?;
        let message = session.pending.pop_front().unwrap();
        session.active_ids.insert(packet_id);
        if message.qos == 2 {
            session.qos2_ids.insert(packet_id);
        }
        session.send_sequence += 1;
        session
            .inflight
            .insert(packet_id, (session.send_sequence, message));
        session.next_id = if packet_id == u16::MAX {
            1
        } else {
            packet_id + 1
        };
    }
    Ok(())
}

fn drive_client(client: &mut Client, id: ClientId, shared: &Shared) -> io::Result<()> {
    client.flush_ready_acks()?;
    if !client.pending_pubrec.is_empty() || !client.pending_qos2.is_empty() {
        drive_pending_qos2(client, id, shared)?;
    }
    client.flush()?;
    if client.persistent_id.is_some() {
        pump_persistent(client, id, shared)?;
        client.flush()?;
    }
    Ok(())
}

fn encode_length(mut value: usize, out: &mut Vec<u8>) {
    loop {
        let mut byte = value.to_le_bytes()[0] & 0x7f;
        value /= 128;
        if value != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            break;
        }
    }
}

fn frame(data: &[u8]) -> io::Result<Option<(usize, usize)>> {
    if data.len() < 2 {
        return Ok(None);
    }
    let mut length = 0usize;
    let mut multiplier = 1usize;
    for i in 1..=4 {
        let Some(&byte) = data.get(i) else {
            return Ok(None);
        };
        length += usize::from(byte & 127) * multiplier;
        if byte & 128 == 0 {
            let start = i + 1;
            if length > 16 * 1024 * 1024 {
                return Err(io::ErrorKind::InvalidData.into());
            }
            return Ok((data.len() >= start + length).then_some((start, start + length)));
        }
        multiplier *= 128;
    }
    Err(io::ErrorKind::InvalidData.into())
}

// str_at validates UTF-8. ASCII bytes cannot occur inside multibyte characters.
#[inline]
fn has_forbidden_topic_byte(topic: &str) -> bool {
    topic.bytes().any(|b| matches!(b, 0 | b'#' | b'+'))
}

fn str_at<'a>(data: &'a [u8], pos: &mut usize) -> io::Result<&'a str> {
    if *pos + 2 > data.len() {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let len = u16::from_be_bytes([data[*pos], data[*pos + 1]]) as usize;
    *pos += 2;
    let end = pos.checked_add(len).ok_or(io::ErrorKind::InvalidData)?;
    let bytes = data.get(*pos..end).ok_or(io::ErrorKind::InvalidData)?;
    let text = std::str::from_utf8(bytes).map_err(|_| io::ErrorKind::InvalidData)?;
    *pos = end;
    Ok(text)
}

fn varint_at(data: &[u8], pos: &mut usize) -> io::Result<usize> {
    let mut value = 0usize;
    let mut multiplier = 1usize;
    for index in 0..4 {
        let byte = *data.get(*pos).ok_or(io::ErrorKind::InvalidData)?;
        *pos += 1;
        value += usize::from(byte & 0x7f) * multiplier;
        if byte & 0x80 == 0 {
            if index > 0 && byte == 0 {
                return Err(io::ErrorKind::InvalidData.into());
            }
            return Ok(value);
        }
        multiplier *= 128;
    }
    Err(io::ErrorKind::InvalidData.into())
}

/// Only CONNECT properties whose semantics are fully met by this `QoS` 0/1 clean
/// subset are accepted. All others are rejected before session creation.
fn v5_connect_properties(data: &[u8], pos: &mut usize) -> io::Result<(u16, u16, u32, u32)> {
    let length = varint_at(data, pos)?;
    let end = pos
        .checked_add(length)
        .filter(|&end| end <= data.len())
        .ok_or(io::ErrorKind::InvalidData)?;
    let mut seen = HashSet::new();
    let mut receive_maximum = u16::MAX;
    let mut alias_maximum = 0;
    let mut expiry = 0;
    let mut max_packet_size = u32::MAX;
    while *pos < end {
        let id = varint_at(&data[..end], pos)?;
        if !seen.insert(id) {
            return Err(io::ErrorKind::InvalidData.into());
        }
        match id {
            // Applies to outbound QoS 1 in-flight messages.
            0x21 => {
                let bytes = data
                    .get(*pos..*pos + 2)
                    .filter(|_| *pos + 2 <= end)
                    .ok_or(io::ErrorKind::InvalidData)?;
                receive_maximum = u16::from_be_bytes([bytes[0], bytes[1]]);
                if receive_maximum == 0 {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                *pos += 2;
            }
            // Client limit for broker-to-client aliases.
            0x22 => {
                if *pos + 2 > end {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                alias_maximum = u16::from_be_bytes([data[*pos], data[*pos + 1]]);
                *pos += 2;
            }
            // Session Expiry Interval, in seconds.
            0x11 => {
                let bytes = data
                    .get(*pos..*pos + 4)
                    .filter(|_| *pos + 4 <= end)
                    .ok_or(io::ErrorKind::InvalidData)?;
                expiry = u32::from_be_bytes(bytes.try_into().unwrap());
                *pos += 4;
            }
            // Maximum Packet Size, must be > 0.
            0x27 => {
                let bytes = data
                    .get(*pos..*pos + 4)
                    .filter(|_| *pos + 4 <= end)
                    .ok_or(io::ErrorKind::InvalidData)?;
                max_packet_size = u32::from_be_bytes(bytes.try_into().unwrap());
                if max_packet_size == 0 {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                *pos += 4;
            }
            // We never send optional problem/response information.
            0x17 | 0x19 => {
                let value = *data
                    .get(*pos)
                    .filter(|_| *pos < end)
                    .ok_or(io::ErrorKind::InvalidData)?;
                if value > 1 {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                *pos += 1;
            }
            _ => return Err(io::ErrorKind::Unsupported.into()),
        }
    }
    Ok((receive_maximum, alias_maximum, expiry, max_packet_size))
}

fn bytes_at<'a>(data: &'a [u8], pos: &mut usize) -> io::Result<&'a [u8]> {
    if *pos + 2 > data.len() {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let len = u16::from_be_bytes([data[*pos], data[*pos + 1]]) as usize;
    *pos += 2;
    let end = pos.checked_add(len).ok_or(io::ErrorKind::InvalidData)?;
    let bytes = data.get(*pos..end).ok_or(io::ErrorKind::InvalidData)?;
    *pos = end;
    Ok(bytes)
}

fn string_at(data: &[u8], pos: &mut usize) -> io::Result<String> {
    Ok(str_at(data, pos)?.to_string())
}

fn parse_shared_filter(filter: &str) -> Option<(&str, &str)> {
    let rest = filter.strip_prefix("$share/")?;
    let (group, topic_filter) = rest.split_once('/')?;
    if group.is_empty() || group.contains(['+', '#', '\0']) || topic_filter.is_empty() {
        return None;
    }
    Some((group, topic_filter))
}

fn valid_filter(filter: &str) -> bool {
    if filter.starts_with("$share/") {
        return parse_shared_filter(filter).is_some_and(|(_, f)| valid_filter(f));
    }
    if filter.is_empty() || filter.contains('\0') {
        return false;
    }
    let mut levels = filter.split('/').peekable();
    while let Some(level) = levels.next() {
        if level.contains('#') && (level != "#" || levels.peek().is_some()) {
            return false;
        }
        if level.contains('+') && level != "+" {
            return false;
        }
    }
    true
}

fn matches_filter(filter: &str, topic: &str) -> bool {
    if topic.starts_with('$') && matches!(filter.as_bytes().first(), Some(b'#' | b'+')) {
        return false;
    }
    let mut levels = topic.split('/');
    for part in filter.split('/') {
        if part == "#" {
            return true;
        }
        let Some(level) = levels.next() else {
            return false;
        };
        if part != "+" && part != level {
            return false;
        }
    }
    levels.next().is_none()
}


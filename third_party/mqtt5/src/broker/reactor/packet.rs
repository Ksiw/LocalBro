
fn handle_packet(
    client: &mut Client,
    id: ClientId,
    header: u8,
    body: &[u8],
    shared: &Shared,
    batches: &mut Batches,
    wake_workers: &mut masks::Workers,
) -> io::Result<()> {
    let packet_type = header >> 4;
    if !client.connected && packet_type != 1 {
        return Err(io::ErrorKind::InvalidData.into());
    }
    if header == 0x30 && cached_qos0(client, id, body, shared, batches)? {
        return Ok(());
    }
    if matches!(header, 0x32 | 0x34)
        && cached_ack_publish(client, id, header, body, shared, batches)?
    {
        return Ok(());
    }
    let v5 = client.protocol == Protocol::V5;
    let _ack_reason = if v5 && (4..=7).contains(&packet_type) {
        if header != [0x40, 0x50, 0x62, 0x70][usize::from(packet_type - 4)] {
            return reject_v5(client, 0x81, false);
        }
        if packet_type != 4 && !shared.experimental_qos2 {
            return reject_v5(client, 0x82, false);
        }
        match ack::reason(packet_type, body) {
            Ok(reason) => reason,
            Err(code) => return reject_v5(client, code, false),
        }
    } else {
        0
    };
    match packet_type {
        1 => {
            if client.connected || header != 0x10 || body.len() < 10 || &body[..6] != b"\0\x04MQTT"
            {
                return Err(io::ErrorKind::InvalidData.into());
            }
            client.protocol = match body[6] {
                4 => Protocol::V311,
                5 if shared.experimental_mqtt5 => Protocol::V5,
                _ => return Err(io::ErrorKind::InvalidData.into()),
            };
            let flags = body[7];
            if flags & 1 != 0 || (flags & 4 == 0 && flags & 0x38 != 0)
                || flags & 0x18 == 0x18 || (flags & 0x40 != 0 && flags & 0x80 == 0) {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let mut pos = 10;
            if client.protocol == Protocol::V5 {
                if flags & 0xc0 != 0 {
                    return reject_v5(client, 0x83, true);
                }
                #[cfg(feature = "security-preparation")]
                if shared.auth.is_some() {
                    return reject_v5(client, 0x83, true);
                }
                client.v5_receive_maximum = match v5_connect_properties(body, &mut pos) {
                    Ok((maximum, alias_maximum, expiry, max_packet_size)) => {
                        client.session_expiry = expiry;
                        client.v5_max_packet_size = max_packet_size;
                        client.aliases = Some(Box::new(aliases::Aliases::new(alias_maximum)));
                        maximum
                    }
                    Err(error) => {
                        return reject_v5(
                            client,
                            if error.kind() == io::ErrorKind::Unsupported {
                                0x83
                            } else {
                                0x81
                            },
                            true,
                        )
                    }
                };
            }
            let mut client_id = string_at(body, &mut pos)?;
            if client_id.contains('\0') {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let will = match will::parse(body, &mut pos, flags, client.protocol == Protocol::V5, id) {
                Ok(will) => will,
                Err(e) if client.protocol == Protocol::V5 => {
                    return reject_v5(client, if e.kind() == io::ErrorKind::Unsupported { 0x83 } else { 0x81 }, true);
                }
                Err(e) => return Err(e),
            };
            if flags & 0x18 == 0x10 && !shared.experimental_qos2 {
                if client.protocol == Protocol::V5 { return reject_v5(client, 0x9b, true); }
                return Err(io::ErrorKind::Unsupported.into());
            }
            let username = if flags & 0x80 != 0 {
                Some(string_at(body, &mut pos)?)
            } else {
                None
            };
            let password = if flags & 0x40 != 0 {
                Some(bytes_at(body, &mut pos)?)
            } else {
                None
            };
            if pos != body.len() {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let clean = flags & 2 != 0;
            if client_id.is_empty() && client.protocol == Protocol::V5 {
                return reject_v5(client, 0x85, true);
            }
            if client_id.is_empty() && !clean {
                client.queue(&[0x20, 2, 0, 2])?;
                client.close_when_flushed = true;
                return Ok(());
            }
            if client_id.is_empty() {
                client_id = format!("\0{}:{}", id.worker, id.token);
            }
            let keepalive = Duration::from_secs(u64::from(u16::from_be_bytes([body[8], body[9]])));
            #[cfg(feature = "security-preparation")]
            if let Some(auth) = &shared.auth {
                let ticket = auth.ticket(id)?;
                let remote = client.stream.socket.peer_addr()?.ip();
                let request = security::AuthRequest {
                    ticket,
                    remote,
                    username,
                    password: password.map(|bytes| zeroize::Zeroizing::new(bytes.to_vec())),
                };
                let reply = shared.workers[id.worker].sender.clone();
                let wake = Arc::clone(&shared.workers[id.worker].wake);
                client.auth_pending = Some(PendingConnect {
                    will,
                    ticket,
                    client_id,
                    clean,
                    keepalive,
                });
                if auth
                    .pool
                    .submit(
                        request,
                        Box::new(move |result| {
                            let _ = wake.wake();
                            if reply.send(Work::AuthCompleted(result)).is_ok() {
                                let _ = wake.wake();
                            }
                        }),
                    )
                    .is_err()
                {
                    client.auth_pending = None;
                    client.queue(&[0x20, 2, 0, 3])?;
                    client.close_when_flushed = true;
                }
                return Ok(());
            }
            let _ = (username, password);
            finish_connect(client, id, shared, client_id, clean, keepalive, will)?;
        }

        3 => handle_publish(client, id, header, body, shared, batches, wake_workers)?,
        _ => return handle_control(client, id, header, body, shared, batches, wake_workers),
    }
    Ok(())
}

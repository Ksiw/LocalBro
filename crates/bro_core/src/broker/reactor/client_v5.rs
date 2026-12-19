
impl Client {
    #[cold]
    #[inline(never)]
    #[expect(clippy::too_many_arguments, reason = "Keep borrowed wire fields and mutable delivery state separate")]
    fn queue_publish_with_expiry(
        &mut self,
        flags: u8,
        topic: &[u8],
        packet_id: Option<u16>,
        payload: &[u8],
        expiry: Option<u32>,
        sub_id: u32,
        props: Option<&[u8]>,
    ) -> io::Result<()> {
        let v5 = self.protocol == Protocol::V5;
        let alias = self.aliases.as_mut().and_then(|table| table.outgoing(topic));
        let topic = if matches!(alias, Some((_, false))) { &[][..] } else { topic };
        let sub_id_len = if v5 && sub_id != 0 {
            1 + match sub_id {
                0..=127 => 1,
                128..=16383 => 2,
                16384..=2_097_151 => 3,
                _ => 4,
            }
        } else {
            0
        };
        let extra_props = if v5 { props.map_or(0, <[u8]>::len) } else { 0 };
        let prop_len = 3 * usize::from(alias.is_some())
            + 5 * usize::from(v5 && expiry.is_some())
            + sub_id_len
            + extra_props;
        let prop_len_bytes = match prop_len {
            0..=127 => 1,
            128..=16383 => 2,
            16384..=2_097_151 => 3,
            _ => 4,
        };
        let len = 2
            + topic.len()
            + 2 * usize::from(packet_id.is_some())
            + if v5 { prop_len_bytes + prop_len } else { 0 }
            + payload.len();
        let length_bytes = match len {
            0..=127 => 1,
            128..=16383 => 2,
            16384..=2_097_151 => 3,
            _ => 4,
        };
        let total = 1 + length_bytes + len;
        if v5 && total > self.v5_max_packet_size as usize {
            return Ok(());
        }
        // Check the entire frame before writing even its first byte.
        self.prepare_output(total)?;
        let out = &mut self.output;
        if len < 128 {
            // A one-byte Remaining Length also bounds the topic to 125 bytes.
            out.extend_from_slice(&[flags, u8::try_from(len).map_err(|_| io::ErrorKind::InvalidData)?, 0, u8::try_from(topic.len()).map_err(|_| io::ErrorKind::InvalidData)?]);
        } else {
            out.push(flags);
            encode_length(len, out);
            out.extend_from_slice(&u16::try_from(topic.len()).map_err(|_| io::ErrorKind::InvalidData)?.to_be_bytes());
        }
        out.extend_from_slice(topic);
        if let Some(id) = packet_id {
            out.extend_from_slice(&id.to_be_bytes());
        }
        if v5 {
            if prop_len == 0 {
                out.push(0);
            } else {
                encode_length(prop_len, out);
                if let Some((id, _)) = alias {
                    out.push(0x23);
                    out.extend_from_slice(&id.to_be_bytes());
                }
                if let Some(secs) = expiry {
                    out.push(0x02);
                    out.extend_from_slice(&secs.to_be_bytes());
                }
                if sub_id != 0 {
                    out.push(0x0b);
                    encode_length(sub_id as usize, out);
                }
                if let Some(p) = props {
                    out.extend_from_slice(p);
                }
            }
        }
        out.extend_from_slice(payload);
        Ok(())
    }

    // Two maintenance passes without large traffic. Never discard a partial frame.
}

//! MQTT 5 Topic Alias mappings belong to one network connection (3.3.2.3.4).
use super::{varint_at, Arc, HashMap};

pub(super) const MAX: u8 = 16;

#[derive(Default)]
pub(super) struct Aliases {
    incoming: Vec<Option<Arc<str>>>,
    outgoing: HashMap<Vec<u8>, u16>,
    peer_max: u16,
}

type Resolved = (Option<Arc<str>>, Option<u32>, Option<Arc<[u8]>>);

impl Aliases {
    pub fn new(peer_max: u16) -> Self {
        Self {
            peer_max: peer_max.min(MAX.into()),
            ..Self::default()
        }
    }

    // Return the resolved name (when wire topic was empty), optional Message Expiry Interval,
    // and optional forwarded PUBLISH properties (0x01, 0x03, 0x08, 0x09, 0x26).
    #[expect(clippy::too_many_lines, reason = "Decode properties in wire order with one cursor and duplicate mask")]
    pub fn resolve(
        &mut self,
        topic: &str,
        data: &[u8],
        pos: &mut usize,
    ) -> Result<Resolved, u8> {
        let len = varint_at(data, pos).map_err(|_| 0x81u8)?;
        let end = pos
            .checked_add(len)
            .filter(|&n| n <= data.len())
            .ok_or(0x81u8)?;
        let mut alias = None;
        let mut expiry = None;
        let mut seen_mask = 0u8;
        let mut forwarded = Vec::new();
        while *pos < end {
            let prop_start = *pos;
            let property = varint_at(&data[..end], pos).map_err(|_| 0x81u8)?;
            match property {
                0x01 => {
                    if seen_mask & 1 != 0 || end - *pos < 1 || data[*pos] > 1 {
                        return Err(if seen_mask & 1 != 0 { 0x82 } else { 0x81 });
                    }
                    seen_mask |= 1;
                    *pos += 1;
                    forwarded.extend_from_slice(&data[prop_start..*pos]);
                }
                0x02 => {
                    if expiry.is_some() {
                        return Err(0x82);
                    }
                    if end - *pos < 4 {
                        return Err(0x81);
                    }
                    expiry = Some(u32::from_be_bytes([
                        data[*pos],
                        data[*pos + 1],
                        data[*pos + 2],
                        data[*pos + 3],
                    ]));
                    *pos += 4;
                }
                0x03 | 0x08 | 0x09 => {
                    let bit = match property {
                        0x03 => 2,
                        0x08 => 4,
                        _ => 8,
                    };
                    if seen_mask & bit != 0 {
                        return Err(0x82);
                    }
                    seen_mask |= bit;
                    if end - *pos < 2 {
                        return Err(0x81);
                    }
                    let slen = usize::from(u16::from_be_bytes([data[*pos], data[*pos + 1]]));
                    *pos += 2;
                    if end - *pos < slen {
                        return Err(0x81);
                    }
                    *pos += slen;
                    forwarded.extend_from_slice(&data[prop_start..*pos]);
                }
                0x23 => {
                    if alias.is_some() {
                        return Err(0x82);
                    }
                    if end - *pos < 2 {
                        return Err(0x81);
                    }
                    let id = u16::from_be_bytes([data[*pos], data[*pos + 1]]);
                    *pos += 2;
                    if id == 0 || id > MAX.into() {
                        return Err(0x94);
                    }
                    alias = Some(usize::from(id - 1));
                }
                0x26 => {
                    for _ in 0..2 {
                        if end - *pos < 2 {
                            return Err(0x81);
                        }
                        let slen = usize::from(u16::from_be_bytes([data[*pos], data[*pos + 1]]));
                        *pos += 2;
                        if end - *pos < slen {
                            return Err(0x81);
                        }
                        *pos += slen;
                    }
                    forwarded.extend_from_slice(&data[prop_start..*pos]);
                }
                _ => return Err(0x83),
            }
        }
        let props = (!forwarded.is_empty()).then(|| Arc::from(forwarded));
        let Some(index) = alias else {
            return if topic.is_empty() {
                Err(0x82)
            } else {
                Ok((None, expiry, props))
            };
        };
        if topic.is_empty() {
            return self
                .incoming
                .get(index)
                .and_then(Clone::clone)
                .map(|name| (Some(name), expiry, props))
                .ok_or(0x82);
        }
        if index >= self.incoming.len() {
            self.incoming.resize(index + 1, None);
        }
        self.incoming[index] = Some(Arc::from(topic));
        Ok((None, expiry, props))
    }

    pub fn can_alias(&self, len: usize) -> bool {
        self.peer_max != 0 && (4..=1024).contains(&len)
    }

    // Three property bytes must cost less than repeating the name.
    pub fn outgoing(&mut self, topic: &[u8]) -> Option<(u16, bool)> {
        if !self.can_alias(topic.len()) {
            return None;
        }
        if let Some(&id) = self.outgoing.get(topic) {
            return Some((id, false));
        }
        if self.outgoing.len() >= usize::from(self.peer_max) {
            return None;
        }
        let id = u16::try_from(self.outgoing.len()).expect("bounded by alias maximum") + 1;
        self.outgoing.insert(topic.to_vec(), id);
        Some((id, true))
    }
}

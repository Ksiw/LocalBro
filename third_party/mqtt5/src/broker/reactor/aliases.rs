//! MQTT 5 Topic Alias mappings belong to one network connection (3.3.2.3.4).
use super::{varint_at, Arc, HashMap};

pub(super) const MAX: u8 = 16;

#[derive(Default)]
pub(super) struct Aliases {
    incoming: Vec<Option<Arc<str>>>,
    outgoing: HashMap<Vec<u8>, u16>,
    peer_max: u16,
}

impl Aliases {
    pub fn new(peer_max: u16) -> Self {
        Self {
            peer_max: peer_max.min(MAX.into()),
            ..Self::default()
        }
    }

    // Return the resolved name only when the wire topic was empty.
    pub fn resolve(
        &mut self,
        topic: &str,
        data: &[u8],
        pos: &mut usize,
    ) -> Result<Option<Arc<str>>, u8> {
        let len = varint_at(data, pos).map_err(|_| 0x81u8)?;
        let end = pos
            .checked_add(len)
            .filter(|&n| n <= data.len())
            .ok_or(0x81u8)?;
        let mut alias = None;
        while *pos < end {
            let property = varint_at(&data[..end], pos).map_err(|_| 0x81u8)?;
            if property != 0x23 {
                return Err(0x83);
            }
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
        let Some(index) = alias else {
            return if topic.is_empty() {
                Err(0x82)
            } else {
                Ok(None)
            };
        };
        if topic.is_empty() {
            return self
                .incoming
                .get(index)
                .and_then(Clone::clone)
                .map(Some)
                .ok_or(0x82);
        }
        if index >= self.incoming.len() {
            self.incoming.resize(index + 1, None);
        }
        self.incoming[index] = Some(Arc::from(topic));
        Ok(None)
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
        let id = self.outgoing.len() as u16 + 1;
        self.outgoing.insert(topic.to_vec(), id);
        Some((id, true))
    }
}

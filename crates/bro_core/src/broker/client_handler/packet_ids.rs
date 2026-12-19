// Allocate 1024-bit pages on demand. Reuse the last empty page as IDs rotate.
#[derive(Default, Debug)]
pub(crate) struct PacketIds {
    pages: Vec<(u16, [u64; 16])>,
    count: usize,
}
impl PacketIds {
    pub fn len(&self) -> usize {
        self.count
    }
    fn position(&self, id: u16) -> Result<usize, usize> {
        self.pages.binary_search_by_key(&(id >> 10), |p| p.0)
    }
    fn bit(id: u16) -> (usize, u64) {
        ((id as usize >> 6) & 15, 1 << (id & 63))
    }
    pub fn contains(&self, id: u16) -> bool {
        let (word, bit) = Self::bit(id);
        self.position(id)
            .is_ok_and(|i| self.pages[i].1[word] & bit != 0)
    }
    // Sequential allocation usually succeeds with a single page lookup.
    #[inline]
    #[allow(dead_code)]
    pub fn reserve(&mut self, start: u16) -> Option<u16> {
        let id = start.max(1);
        if self.insert(id) {
            return Some(id);
        }
        let free = self.next_free(id)?;
        self.insert(free);
        Some(free)
    }

    // ID zero is reserved. Skip occupied words even when the window wraps.
    pub fn next_free(&self, start: u16) -> Option<u16> {
        if self.count >= u16::MAX as usize {
            return None;
        }
        let mut id = start.max(1);
        loop {
            let Ok(index) = self.position(id) else {
                return Some(id);
            };
            let word = self.pages[index].1[(id as usize >> 6) & 15];
            let free = !word & (u64::MAX << (id & 63));
            if free != 0 {
                return Some((id & !63) | u16::try_from(free.trailing_zeros()).ok()?);
            }
            id = (id | 63).wrapping_add(1).max(1);
        }
    }
    pub fn insert(&mut self, id: u16) -> bool {
        let i = self.position(id).unwrap_or_else(|i| {
            self.pages.insert(i, (id >> 10, [0; 16]));
            i
        });
        let (word, bit) = Self::bit(id);
        let value = &mut self.pages[i].1[word];
        if *value & bit != 0 {
            return false;
        }
        *value |= bit;
        self.count += 1;
        true
    }
    pub fn remove(&mut self, id: u16) -> bool {
        let Ok(i) = self.position(id) else {
            return false;
        };
        let (word, bit) = Self::bit(id);
        let page = &mut self.pages[i].1;
        if page[word] & bit == 0 {
            return false;
        }
        page[word] &= !bit;
        self.count -= 1;
        if page[word] == 0 && page.iter().all(|&v| v == 0) {
            self.pages.remove(i);
        }
        true
    }
}

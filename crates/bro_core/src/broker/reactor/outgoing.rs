//! Outbound state for non-persistent sessions. All phases for an ID live in
//! the same word group, so each transition needs only one page lookup.
#[derive(Clone, Copy, Default)]
struct Word {
    // (qos2, ack): 00 free, 01 PUBACK, 10 PUBREC, 11 PUBCOMP.
    ack: u64,
    qos2: u64,
}

#[derive(Default)]
struct Page {
    number: u16,
    words: [Word; 4],
}

#[derive(Default)]
pub(super) struct Outgoing {
    pages: Vec<Page>,
    count: usize,
}

impl Outgoing {
    pub fn len(&self) -> usize {
        self.count
    }

    #[inline]
    fn position(&self, number: u16) -> Result<usize, usize> {
        if self.pages.last().is_some_and(|p| p.number == number) {
            Ok(self.pages.len() - 1)
        } else {
            self.pages.binary_search_by_key(&number, |p| p.number)
        }
    }

    pub fn reserve(&mut self, start: u16, qos: u8) -> Option<u16> {
        if self.count == u16::MAX as usize {
            return None;
        }
        let mut id = start.max(1);
        loop {
            let number = id >> 8;
            let index = if self.count == 0 && !self.pages.is_empty() {
                self.pages[0].number = number;
                0
            } else {
                self.position(number).unwrap_or_else(|i| {
                    self.pages.insert(
                        i,
                        Page {
                            number,
                            ..Page::default()
                        },
                    );
                    i
                })
            };
            let word = &mut self.pages[index].words[(id as usize >> 6) & 3];
            let free = !(word.ack | word.qos2) & (u64::MAX << (id & 63));
            if free != 0 {
                let bit = free & free.wrapping_neg();
                if qos == 2 {
                    word.qos2 |= bit;
                } else {
                    word.ack |= bit;
                }
                self.count += 1;
                return Some((id & !63) | u16::try_from(free.trailing_zeros()).ok()?);
            }
            id = (id | 63).wrapping_add(1).max(1);
        }
    }

    // Only a valid terminal ACK frees an ID. Duplicate successful PUBREC
    // must still cause the caller to resend PUBREL.
    #[inline]
    pub fn acknowledge(&mut self, id: u16, kind: u8, negative: bool) -> bool {
        let Ok(i) = self.position(id >> 8) else {
            return false;
        };
        let page = &mut self.pages[i];
        let word = &mut page.words[(id as usize >> 6) & 3];
        let bit = 1u64 << (id & 63);
        match kind {
            4 if word.ack & !word.qos2 & bit != 0 => {}
            5 if word.qos2 & bit != 0 => {
                if !negative {
                    word.ack |= bit;
                    return true;
                }
            }
            7 if word.ack & word.qos2 & bit != 0 => {}
            _ => return false,
        }
        word.ack &= !bit;
        word.qos2 &= !bit;
        self.count -= 1;
        if word.ack | word.qos2 == 0
            && self.pages.len() > 1
            && self.pages[i].words.iter().all(|w| w.ack | w.qos2 == 0)
        {
            self.pages.remove(i);
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mixed_window_wraps_and_rejects_wrong_phases() {
        let mut w = Outgoing::default();
        for id in 1..=u16::MAX {
            assert_eq!(w.reserve(id, 1 + (id & 1) as u8), Some(id));
        }
        assert_eq!(w.reserve(1, 2), None);
        for id in 1..=u16::MAX {
            if id & 1 == 1 {
                assert!(!w.acknowledge(id, 4, false));
                assert!(!w.acknowledge(id, 7, false));
                assert!(w.acknowledge(id, 5, false));
                assert!(w.acknowledge(id, 5, false));
                assert!(w.acknowledge(id, 7, false));
            } else {
                assert!(!w.acknowledge(id, 5, false));
                assert!(w.acknowledge(id, 4, false));
            }
            assert!(!w.acknowledge(id, 7, false));
        }
        assert_eq!(w.pages.len(), 1);
        assert_eq!(w.reserve(65535, 2), Some(65535));
        assert_eq!(w.reserve(65535, 2), Some(1));
        assert!(w.acknowledge(1, 5, true));
        assert_eq!(w.reserve(1, 1), Some(1));
        assert!(!w.acknowledge(1, 7, false));
    }
}

#[cfg(test)]
#[test]
fn hot_layout() {
    assert_eq!(std::mem::size_of::<Word>(), 16);
    assert!(std::mem::size_of::<Page>() <= 72);
    println!(
        "Word={} Page={}",
        std::mem::size_of::<Word>(),
        std::mem::size_of::<Page>()
    );
}

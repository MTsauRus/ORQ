//! `LiveDedup`: retransmission duplicates by identity (device_id, source, offset) (§6-3). Per (device, file) the
//! highest offset and the last `ring` offsets are kept:
//! above the max is a new line (no scan); at or below the max and in the ring is a duplicate; otherwise a late
//! different line (accepted). Only the 8 most recently used files per device are remembered.

pub const SOURCES_PER_DEVICE: usize = 8;

pub struct LiveDedup {
    ring: usize,
    /// Access order, eldest first (Java access-ordered `LinkedHashMap`).
    by_source: Vec<(String, Recent)>,
}

impl LiveDedup {
    pub fn new(ring: usize) -> LiveDedup {
        LiveDedup { ring, by_source: Vec::with_capacity(2) }
    }

    /// True if this identity was seen; otherwise remembers it.
    pub fn seen(&mut self, source: &str, offset: i64) -> bool {
        let at = match self.by_source.iter().position(|(s, _)| s == source) {
            Some(i) => {
                let last = self.by_source.len() - 1;
                if i != last {
                    let e = self.by_source.remove(i);
                    self.by_source.push(e);
                }
                last
            }
            None => {
                self.by_source.push((source.to_string(), Recent::new(self.ring)));
                if self.by_source.len() > SOURCES_PER_DEVICE {
                    self.by_source.remove(0);
                }
                self.by_source.len() - 1
            }
        };
        self.by_source[at].1.seen(offset)
    }
}

struct Recent {
    offsets: Box<[i64]>,
    next: usize,
    max: i64,
}

impl Recent {
    fn new(ring: usize) -> Recent {
        Recent { offsets: vec![-1; ring].into_boxed_slice(), next: 0, max: -1 }
    }

    fn seen(&mut self, offset: i64) -> bool {
        if offset > self.max {
            self.max = offset;
            self.remember(offset);
            return false;
        }
        if self.offsets.contains(&offset) {
            return true;
        }
        self.remember(offset);
        false
    }

    fn remember(&mut self, offset: i64) {
        self.offsets[self.next] = offset;
        self.next = (self.next + 1) % self.offsets.len();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duplicates_late_lines_and_eviction() {
        let mut d = LiveDedup::new(4);
        assert!(!d.seen("a", 10));
        assert!(d.seen("a", 10));
        assert!(!d.seen("a", 5), "late different line");
        assert!(d.seen("a", 5));
        for i in 0..SOURCES_PER_DEVICE {
            assert!(!d.seen(&format!("f{i}"), 1));
        }
        assert!(!d.seen("a", 10), "file 'a' was evicted as the least recently used");
    }
}

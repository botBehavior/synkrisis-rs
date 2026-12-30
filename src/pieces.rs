//! A positional summary for the desktop and CLI. Each cell covers a contiguous
//! interval of piece indices. Never infer the order of arrivals from byte totals.
use serde::{Deserialize, Serialize};

pub const CELLS: usize = 128;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Map {
    pub count: u32,
    pub piece_bytes: u64,
    pub local: Vec<u32>,
    /// True when every claimed piece was hash-verified against the metadata in this
    /// session. A resumed fastresume bitmap is trusted after only librqbit's sampled
    /// recheck, so a resume reports false until its pieces are re-downloaded.
    pub checked: bool,
    pub supply: Supply,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Supply {
    Ranges {
        mirrors: usize,
        // The most recent responding Synkrisis peer, not a union of peers.
        peer: Option<String>,
    },
    Swarm {
        connected: u32,
        seeds: u32,
    },
}

impl Map {
    pub(crate) fn ranges(saved: &[bool], piece_bytes: u64, checked: bool, mirrors: usize) -> Self {
        let count = saved.len() as u32;
        let mut map = Self {
            count,
            piece_bytes,
            checked,
            local: vec![0; saved.len().min(CELLS)],
            supply: Supply::Ranges {
                mirrors,
                peer: None,
            },
        };
        for (index, done) in saved.iter().enumerate() {
            if *done {
                map.add(index)
            }
        }
        map
    }
    pub(crate) fn add(&mut self, index: usize) {
        let cell = (index as u64 * self.local.len() as u64 / self.count as u64) as usize;
        self.local[cell] += 1;
    }
    pub fn bounds(&self, cell: usize) -> std::ops::Range<u32> {
        let boundary =
            |i: usize| (i as u64 * self.count as u64).div_ceil(self.local.len() as u64) as u32;
        boundary(cell)..boundary(cell + 1)
    }
    pub fn valid(&self) -> bool {
        self.count > 0
            && self.piece_bytes > 0
            && self.local.len() == CELLS.min(self.count as usize)
            && self
                .local
                .iter()
                .enumerate()
                .all(|(i, &n)| n as usize <= self.bounds(i).len())
    }
    // Hexadecimal coverage. Reserve zero and f for completely absent and full.
    pub(crate) fn header(&self) -> String {
        self.local
            .iter()
            .enumerate()
            .map(|(i, &have)| {
                let length = self.bounds(i).len() as u64;
                let level = match have as u64 {
                    0 => 0,
                    n if n == length => 15,
                    n => (15 * n / length).clamp(1, 14),
                };
                char::from_digit(level as u32, 16).unwrap()
            })
            .collect()
    }
    pub(crate) fn observe(&mut self, report: Option<String>) {
        if let Supply::Ranges { peer, .. } = &mut self.supply {
            *peer = report.filter(|s| {
                s.len() == self.local.len() && s.bytes().all(|c| c.is_ascii_hexdigit())
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_positions_and_non_uniform_groups() {
        let mut m = Map::ranges(&[false, true, false, true], 4, true, 0);
        assert_eq!(m.header(), "0f0f");
        m.add(2);
        assert_eq!(m.header(), "0fff");
        for n in [1, 127, 128, 129, 500, 4017] {
            let saved: Vec<_> = (0..n).map(|i| i % 7 == 0).collect();
            let map = Map::ranges(&saved, 64, false, 2);
            assert!(map.valid());
            assert_eq!(map.bounds(map.local.len() - 1).end, n as u32);
            for (i, &have) in map.local.iter().enumerate() {
                assert_eq!(
                    have as usize,
                    map.bounds(i).filter(|&j| saved[j as usize]).count()
                );
            }
        }
    }
    #[test]
    fn partial_and_invalid_advertisements() {
        let mut m = Map::ranges(&[false; 4096], 16, true, 0);
        m.add(0);
        assert_eq!(&m.header()[..2], "10");
        m.observe(Some("x".repeat(CELLS)));
        assert!(matches!(m.supply, Supply::Ranges { peer: None, .. }));
        assert!(!Map::ranges(&[], 4, true, 0).valid());
    }
}

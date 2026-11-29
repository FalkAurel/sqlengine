use std::sync::Arc;

use crate::{
    AppendableType, chunk::FrozenChunk, shared::InvalidDowncast, vector::VectorIter,
    writer_buffer::WriteBufferSnapshot,
};

pub(crate) struct Snapshot {
    head: Option<Arc<FrozenChunk>>,
    tail: Option<WriteBufferSnapshot>,
}

impl Snapshot {
    pub(crate) const fn new(head: Option<Arc<FrozenChunk>>, tail: WriteBufferSnapshot) -> Self {
        Self {
            head,
            tail: Some(tail),
        }
    }
}

impl Iterator for Snapshot {
    type Item = Node;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(head) = self.head.take() {
            self.head = head.next().cloned();
            Some(Node::Next(head))
        } else {
            self.tail.take().map(Node::Terminal)
        }
    }
}

// This is purely needed so that we can move each chunk to its own thread and have it processed in parallel
pub enum Node {
    Next(Arc<FrozenChunk>),
    Terminal(WriteBufferSnapshot),
}

impl Node {
    pub fn vectors<V: AppendableType>(
        &self,
    ) -> Result<Box<dyn Iterator<Item = VectorIter<'_, V::ArrayType>> + '_>, InvalidDowncast> {
        match self {
            Node::Next(forzen_chunk) => forzen_chunk.view().map_or(Err(InvalidDowncast), |view| {
                Ok(Box::new(std::iter::once(view.vectors())))
            }),
            Node::Terminal(writer_chunk) => writer_chunk.vectors().map(|vectors| {
                Box::new(vectors) as Box<dyn Iterator<Item = VectorIter<'_, V::ArrayType>>>
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::ops::{Range, RangeInclusive};

    use crate::{
        AppendableType,
        chunk::CHUNK_SIZE,
        column::Column,
        shared::InvalidDowncast,
        units::{LogicalOffset, VersionID},
    };

    // Two frozen chunks and a partial tail, including a partial vector window.
    const TEST_ELEMENTS: u64 = CHUNK_SIZE.get() * 2 + 17;
    const ITERATIONS: u64 = 10;

    fn column<V: AppendableType>() -> Column {
        Column::new(Box::new(|| VersionID::new(0)), V::builder())
    }

    #[test]
    fn correct_value_summing() {
        let mut column: Column = column::<u64>();
        const N: u64 = TEST_ELEMENTS + 1;
        let range: Range<u64> = 1..N;
        if let Err(InvalidDowncast) = column.write::<u64>(range) {
            panic!("Should not fail");
        }

        let mut cum_sum: u64 = 0;
        for node in column.snapshot() {
            // This is the thread boundary. Every node is sendable
            for vector in node.vectors::<u64>().unwrap() {
                for window in vector {
                    let sum: u64 = window.with(|window, validity| {
                        let mut local_sum: u64 = 0;

                        for (index, value) in window.iter().enumerate() {
                            if validity.is_valid(LogicalOffset::new(index as u64)) {
                                local_sum += value
                            }
                        }

                        local_sum
                    });
                    cum_sum += sum;
                }
            }
        }

        let n: u64 = N - 1;
        assert_eq!(cum_sum, n * (n + 1) / 2);
    }

    /// Repeated scans must return the same sum across frozen chunks and the tail.
    #[test]
    fn synchronous_snapshot_is_consistent() {
        let (n, iterations) = (TEST_ELEMENTS, ITERATIONS);

        let iterator: RangeInclusive<u64> = 1..=n;
        let mut column: Column = column::<u64>();

        column.write::<u64>(iterator).unwrap();

        for iteration in 1..=iterations {
            let summe: u64 = column
                .snapshot()
                .map(|node| {
                    let vectors = node.vectors::<u64>().unwrap();
                    vectors
                        .map(|vector| {
                            vector
                                .map(|window| window.with(|slice, _| slice.iter().sum::<u64>()))
                                .sum::<u64>()
                        })
                        .sum::<u64>()
                })
                .sum::<u64>();

            assert_eq!(summe, n * (n + 1) / 2, "iteration {iteration}");
        }
    }

    #[test]
    fn parallel_snapshot_is_consistent() {
        let (n, iterations, num_threads) = (TEST_ELEMENTS, ITERATIONS, 2);

        let iterator: RangeInclusive<u64> = 1..=n;
        let mut column: Column = column::<u64>();

        column.write::<u64>(iterator).unwrap();

        use rayon::prelude::*;
        let pool: rayon::ThreadPool = rayon::ThreadPoolBuilder::new()
            .num_threads(num_threads)
            .build()
            .unwrap();

        for iteration in 1..=iterations {
            let summe: u64 = pool.install(|| {
                column
                    .snapshot()
                    .par_bridge()
                    .map(|node| {
                        node.vectors::<u64>()
                            .unwrap()
                            .map(|vector| {
                                vector
                                    .map(|window| {
                                        window.with(|window, _| window.iter().sum::<u64>())
                                    })
                                    .sum::<u64>()
                            })
                            .sum::<u64>()
                    })
                    .sum()
            });

            assert_eq!(summe, n * (n + 1) / 2, "iteration {iteration}");
        }
    }
}

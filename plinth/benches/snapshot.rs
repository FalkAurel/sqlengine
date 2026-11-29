use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use plinth::{
    RowMetadata,
    table::{Empty, Node, SliceTableRow, Table, TableBuilder, TableRow},
};
use rayon::ThreadPoolBuilder;

struct UserID {
    id: u64,
    age: u8,
}

impl TableRow for UserID {
    type Schema = Node<u8, Node<u64, Empty>>;
}

struct UserIDs<const N: usize> {
    id: Box<[u64; N]>,
    age: Box<[u8; N]>,
}

struct DefaultMetaData {}

impl DefaultMetaData {
    pub const fn new() -> Self {
        Self {}
    }
}

impl RowMetadata for DefaultMetaData {
    fn is_alive(&self) -> bool {
        true
    }
}

impl<const N: usize> TableRow for UserIDs<N> {
    type Schema = Node<u8, Node<u64, Empty>>;
}

impl<const N: usize> SliceTableRow<N> for UserIDs<N> {
    fn visit_columns_slice<'a, V: plinth::table::SliceFieldVisitor<'a, N>>(
        &'a self,
        visitor: &mut V,
    ) -> Result<(), plinth::table::VisitorError> {
        visitor.visit_slice::<&str, u64>("id", self.id.as_ref())?;
        visitor.visit_slice::<&str, u8>("age", self.age.as_ref())
    }
}


use wide::u64x8;

#[inline(always)]
fn sum_u64_slice_wide(view: &[u64]) -> u64 {
    let (chunks, remainder) = view.as_chunks::<8>();
    let mut accumulator: u64x8 = u64x8::ZERO;

    for chunk in chunks {
        accumulator += u64x8::new([chunk[0], chunk[1], chunk[2], chunk[3], chunk[4], chunk[5], chunk[6], chunk[7]]);
    }

    let mut simd_result: u64 = accumulator.to_array().iter().sum();


    for &x in remainder {
        simd_result += x;
    }

    simd_result
}


fn single_threaded_read(c: &mut Criterion) {
    let mut group = c.benchmark_group("Single Threaded Read");

    macro_rules! bench {
        ($n:expr) => {{
            const N: usize = $n;

            let record_size: usize = size_of::<u64>();
            group.throughput(Throughput::Bytes((record_size * N) as u64));

            let ids: Box<[u64; N]> = (1..=N as u64)
                .collect::<Vec<_>>()
                .into_boxed_slice()
                .try_into()
                .unwrap();

            // 122 seems to do it: https://wikipedia.org
            let age: Box<[u8; N]> = (1..=N)
                .map(|age| (age % 122) as u8)
                .collect::<Vec<_>>()
                .into_boxed_slice()
                .try_into()
                .unwrap();

            let mut table: Table<UserID, DefaultMetaData> = TableBuilder::default()
                .with_column("id")
                .unwrap()
                .with_column("age")
                .unwrap()
                .finish();

            let _ = table
                .bulk_insert(&UserIDs { id: ids, age }, DefaultMetaData::new)
                .unwrap();

            group.bench_function(BenchmarkId::from_parameter(N), |b| {
                b.iter(|| {
                    let id: plinth::Snapshot = table.snapshot("id").unwrap();

                    let (total_age, count): (u64, u64) = id
                        .map(|node| {
                            node.vectors::<u64>()
                                .unwrap()
                                .map(|vector| {
                                    vector
                                        .map(|window| {
                                            window.with(|view: &[u64], _| {
                                                (sum_u64_slice_wide(view), view.len() as u64)
                                            })
                                        })
                                        .fold((0, 0), |(acc_sum, acc_cnt), (s, c)| {
                                            (acc_sum + s, acc_cnt + c)
                                        })
                                })
                                .fold((0, 0), |(acc_sum, acc_cnt), (s, c)| {
                                    (acc_sum + s, acc_cnt + c)
                                })
                        })
                        .fold((0, 0), |(acc_sum, acc_cnt), (s, c)| {
                            (acc_sum + s, acc_cnt + c)
                        });

                    let avg_age: f64 = if count > 0 {
                        total_age as f64 / count as f64
                    } else {
                        0.0
                    };

                    std::hint::black_box(avg_age);
                });
            });
        }};
    }

    bench!(1024);
    bench!(16_384);
    bench!(65_536);
    bench!(131_072);
    bench!(1_048_576);
    bench!(1_048_576 * 10);
    bench!(1_048_576 * 100);

    group.finish();
}

fn multi_threaded_read(c: &mut Criterion) {
    use rayon::prelude::*;

    let mut group = c.benchmark_group("Multi Threaded Read");
    let workers: usize = 10;

    let pool: rayon::ThreadPool = ThreadPoolBuilder::new()
        .num_threads(workers)
        .build()
        .unwrap();

    macro_rules! bench {
        ($n:expr) => {{
            const N: usize = $n;

            let record_size: usize = size_of::<u64>();
            group.throughput(Throughput::Bytes((record_size * N) as u64));

            let ids: Box<[u64; N]> = (1..=N as u64)
                .collect::<Vec<_>>()
                .into_boxed_slice()
                .try_into()
                .unwrap();

            // 122 seems to do it: https://wikipedia.org
            let age: Box<[u8; N]> = (1..=N)
                .map(|age| (age % 122) as u8)
                .collect::<Vec<_>>()
                .into_boxed_slice()
                .try_into()
                .unwrap();

            let mut table: Table<UserID, DefaultMetaData> = TableBuilder::default()
                .with_column("id")
                .unwrap()
                .with_column("age")
                .unwrap()
                .finish();

            let _ = table
                .bulk_insert(&UserIDs { id: ids, age }, DefaultMetaData::new)
                .unwrap();

            group.bench_function(BenchmarkId::from_parameter(N), |b| {
                b.iter(|| {
                    let age: plinth::Snapshot = table.snapshot("id").unwrap();

                    let (total_age, count): (u64, u64) = pool.install(|| {
                        age.par_bridge()
                            .map(|node| {
                                node.vectors::<u64>()
                                    .unwrap()
                                    .map(|vector| {
                                        vector
                                            .map(|window| {
                                                window.with(|view: &[u64], _| {
                                                    (sum_u64_slice_wide(view), view.len() as u64)
                                                })
                                            })
                                            .fold((0, 0), |(acc_sum, acc_cnt), (s, c)| {
                                                (acc_sum + s, acc_cnt + c)
                                            })
                                    })
                                    .fold((0, 0), |(acc_sum, acc_cnt), (s, c)| {
                                        (acc_sum + s, acc_cnt + c)
                                    })
                            })
                            .reduce(
                                || (0, 0),
                                |(acc_sum, acc_cnt), (s, c)| (acc_sum + s, acc_cnt + c),
                            )
                    });

                    let avg_age: f64 = if count > 0 {
                        total_age as f64 / count as f64
                    } else {
                        0.0
                    };

                    std::hint::black_box(avg_age);
                });
            });
        }};
    }

    bench!(1024);
    bench!(16_384);
    bench!(65_536);
    bench!(131_072);
    bench!(1_048_576);
    bench!(1_048_576 * 10);
    bench!(1_048_576 * 100);

    group.finish();
}

criterion_group!(benches, single_threaded_read, multi_threaded_read);
criterion_main!(benches);

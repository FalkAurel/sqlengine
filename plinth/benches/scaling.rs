use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use plinth::{
    RowMetadata,
    table::{Empty, Node, SliceTableRow, Table, TableBuilder, TableRow},
};
use rayon::{ThreadPoolBuilder, prelude::*};
use wide::u64x8;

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

#[inline(always)]
fn sum_u64_slice_wide(view: &[u64]) -> u64 {
    let (chunks, remainder) = view.as_chunks::<8>();
    let mut acc = u64x8::ZERO;

    for chunk in chunks {
        acc += u64x8::new(*chunk);
    }

    let mut sum: u64 = acc.to_array().iter().sum();
    for &x in remainder {
        sum = sum.wrapping_add(x);
    }
    sum
}

/// Simulates a compute-heavy OLAP operator:
/// Hashes each `u64` key into a 256-bucket thread-local aggregation table
/// (e.g., `SELECT hash(id) % 256, SUM(id), COUNT(*) GROUP BY 1`).
#[inline(always)]
fn hash_aggregate_slice(view: &[u64], sums: &mut [u64; 256], counts: &mut [u64; 256]) {
    const FX_SEED: u64 = 0x517cc1b727220a95;
    for &val in view {
        // Multi-round mixing + bucket lookup (forces real ALU + L1 table read/write work)
        let h1 = val.wrapping_mul(FX_SEED).rotate_left(17);
        let h2 = (h1 ^ (val >> 13)).wrapping_mul(0x9e3779b97f4a7c15);
        let bucket = ((h2 >> 56) as usize) & 255;

        sums[bucket] = sums[bucket].wrapping_add(val);
        counts[bucket] += 1;
    }
}

fn setup_table<const N: usize>() -> Table<UserID, DefaultMetaData> {
    let ids: Box<[u64; N]> = (1..=N as u64)
        .collect::<Vec<_>>()
        .into_boxed_slice()
        .try_into()
        .unwrap();

    let age: Box<[u8; N]> = (1..=N)
        .map(|a| (a % 122) as u8)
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

    table
        .bulk_insert(&UserIDs { id: ids, age }, DefaultMetaData::new)
        .unwrap();

    table
}

fn detect_thread_sweep() -> Vec<usize> {
    let max_threads = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);

    let mut counts = vec![1];

    // Add powers of 2 up to max_threads (1, 2, 4, 8, ...)
    let mut t = 2;
    while t < max_threads {
        counts.push(t);
        t *= 2;
    }

    // Add half of max_threads (approximates physical core count on SMT/Hyper-Threaded CPUs)
    if max_threads > 2 {
        counts.push(max_threads / 2);
    }

    // Always include full hardware parallelism
    if max_threads > 1 {
        counts.push(max_threads);
    }

    counts.sort_unstable();
    counts.dedup();
    counts
}

fn memory_bound_vs_compute_bound(c: &mut Criterion) {
    // 10,485,760 rows * 8 bytes = 80 MiB (exceeds L3 cache -> tests DRAM scaling)
    const N: usize = 10_485_760;
    let bytes = (N * size_of::<u64>()) as u64;
    let mut table = setup_table::<N>();

    // Automatically scales from 1 up to std::thread::available_parallelism()
    let thread_counts = detect_thread_sweep();

    // -------------------------------------------------------------------------
    // 1. MEMORY-BOUND: Pure SIMD SUM (saturates RAM bus early)
    // -------------------------------------------------------------------------
    {
        let mut group = c.benchmark_group("1_MemoryBound_SIMD_Sum (80 MiB)");
        group.throughput(Throughput::Bytes(bytes));

        for &threads in &thread_counts {
            let pool = ThreadPoolBuilder::new()
                .num_threads(threads)
                .build()
                .unwrap();

            group.bench_with_input(BenchmarkId::new("threads", threads), &threads, |b, _| {
                b.iter(|| {
                    let snap = table.snapshot("id").unwrap();
                    let (total, count): (u64, u64) = pool.install(|| {
                        snap.par_bridge()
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
                                            .fold((0, 0), |(asum, acnt), (s, c)| {
                                                (asum + s, acnt + c)
                                            })
                                    })
                                    .fold((0, 0), |(asum, acnt), (s, c)| (asum + s, acnt + c))
                            })
                            .reduce(|| (0, 0), |(a, b), (c, d)| (a + c, b + d))
                    });
                    std::hint::black_box((total, count));
                });
            });
        }
        group.finish();
    }

    // -------------------------------------------------------------------------
    // 2. COMPUTE-BOUND: Hash GROUP BY (scales linearly across physical cores)
    // -------------------------------------------------------------------------
    {
        let mut group = c.benchmark_group("2_ComputeBound_HashGroupBy (80 MiB)");
        group.throughput(Throughput::Bytes(bytes));

        for &threads in &thread_counts {
            let pool = ThreadPoolBuilder::new()
                .num_threads(threads)
                .build()
                .unwrap();

            group.bench_with_input(BenchmarkId::new("threads", threads), &threads, |b, _| {
                b.iter(|| {
                    let snap = table.snapshot("id").unwrap();

                    let (final_sums, final_counts) = pool.install(|| {
                        snap.par_bridge()
                            .fold(
                                || ([0u64; 256], [0u64; 256]),
                                |(mut sums, mut counts), node| {
                                    for vector in node.vectors::<u64>().unwrap() {
                                        for window in vector {
                                            window.with(|view: &[u64], _| {
                                                hash_aggregate_slice(view, &mut sums, &mut counts);
                                            });
                                        }
                                    }
                                    (sums, counts)
                                },
                            )
                            .reduce(
                                || ([0u64; 256], [0u64; 256]),
                                |(mut s_a, mut c_a), (s_b, c_b)| {
                                    for i in 0..256 {
                                        s_a[i] = s_a[i].wrapping_add(s_b[i]);
                                        c_a[i] += c_b[i];
                                    }
                                    (s_a, c_a)
                                },
                            )
                    });

                    std::hint::black_box((final_sums, final_counts));
                });
            });
        }
        group.finish();
    }
}

criterion_group!(benches, memory_bound_vs_compute_bound);
criterion_main!(benches);

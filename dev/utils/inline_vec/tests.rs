use std::fmt::Debug;
use std::sync::{Mutex, MutexGuard};

use super::{Allocator, InlineVec};

#[derive(Eq, PartialEq, Debug, Copy, Clone)]
struct Huge([u32; 32]);

impl From<u32> for Huge {
    fn from(value: u32) -> Self {
        Self([value; 32])
    }
}

fn test_inlinevec<T: Copy + From<u32> + Eq + Debug, const LOCAL_FITTING: usize>(
    count: usize,
    size: usize,
) {
    let _guard = exclusive();
    let start = std::time::Instant::now();

    let mut allocator = Allocator::<T, LOCAL_FITTING>::new(size);

    let mut vecs = (0..count)
        .map(|_| InlineVec::<T, { LOCAL_FITTING }>::default())
        .collect::<Vec<_>>();

    let mut reference = vec![vec![]; count];

    let mut filled = 0;

    for i in 0..size {
        let target: u64 = rand::random::<u64>() % count as u64;
        let vec_target = &mut vecs[filled.min(target) as usize];
        if true {
            allocator.push_vec(vec_target, T::from(i as u32));
            allocator.extend_vec(vec_target, &[T::from(i as u32 + 1), T::from(i as u32)]);
        }
        if true {
            reference[filled.min(target) as usize].push(T::from(i as u32));
            reference[filled.min(target) as usize].push(T::from(i as u32 + 1));
            reference[filled.min(target) as usize].push(T::from(i as u32));
        }
        filled += (filled < target) as u64;
    }

    for (i, (v, r)) in vecs.iter().zip(reference.iter()).enumerate() {
        assert_eq!(v.len(), r.len());

        let mut count = 0;
        for (i, j) in allocator.iter_vec(v).zip(r.iter()) {
            assert_eq!(*i, *j);
            count += 1;
        }
        assert_eq!(
            count,
            v.len(),
            "Mismatch in vector {}: expected {}, got {}",
            i,
            v.len(),
            count
        );
    }

    println!("Benchmark duration: {:?}", start.elapsed());
    println!(
        "Final size: {} vs expected {} filled: {}",
        allocator.data.len(),
        size,
        filled
    );
}

/// The cases below allocate a few hundred megabytes each. Cargo runs tests
/// in parallel, so without this lock their peaks add up: a full-size run of
/// the whole module once drove the user session into `systemd-oomd`, which
/// kills the largest cgroup rather than the allocating process. Holding it
/// for the body of each case keeps the peak at one case's worth.
static EXCLUSIVE: Mutex<()> = Mutex::new(());

fn exclusive() -> MutexGuard<'static, ()> {
    // A panicking case must not disable the others.
    EXCLUSIVE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Two inline slots, the width `AllocatorU32` uses.
#[test]
fn test_inlinevec_u32() {
    test_inlinevec::<u32, 2>(1000000, 1000000);
}

/// One inline slot with a four-byte element: what the color arenas use, and
/// the width where an element shares the union with the heap flag.
#[test]
fn test_inlinevec_u32_single_slot() {
    test_inlinevec::<u32, 1>(1000000, 1000000);
}

#[test]
fn test_inlinevec_u64() {
    test_inlinevec::<u64, 1>(1000000, 1000000);
}

/// No inline slot, and an element far wider than a pointer, so every vector
/// is slab-backed. Sized down further because `Huge` is 128 bytes.
#[test]
fn test_inlinevec_huge() {
    test_inlinevec::<Huge, 0>(100000, 100000);
}

/// Repeatedly regrowing one vector must recycle the slab through the
/// freelist instead of leaving the freed blocks stranded.
#[test]
fn test_multiple_realloc() {
    let _guard = exclusive();
    let mut allocator = Allocator::<u32, 2>::new(1024 * 1024 * 64);

    let mut vec = allocator.new_vec(193);
    for i in 0..1000000 {
        allocator.extend_vec(&mut vec, &[i, i + 1]);
    }

    // Growth doubles and the old block is freed, so the slab holds at most
    // the geometric sum of the blocks allocated along the way.
    assert!(
        allocator.used_capacity() <= 4 * vec.len(),
        "Slab grew to {} for a vector of {} elements",
        allocator.used_capacity(),
        vec.len()
    );
}

/// Every bit of an element is payload. The allocator used to keep its heap
/// marker in the top bit of the union, so a single inline value with its
/// high bit set was read back as a slab index.
#[test]
fn inline_values_may_use_every_bit() {
    let mut allocator = Allocator::<u32, 1>::new(16);
    for value in [u32::MAX, 1 << 31, (1 << 31) | 7] {
        let mut vec = allocator.new_vec(0);
        allocator.push_vec(&mut vec, value);
        assert_eq!(allocator.slice_vec(&vec), &[value]);
        allocator.free_vec(&mut vec);
    }

    let mut allocator = Allocator::<u64, 1>::new(16);
    let mut vec = allocator.new_vec(0);
    allocator.push_vec(&mut vec, u64::MAX);
    assert_eq!(allocator.slice_vec(&vec), &[u64::MAX]);
}

/// A vector shrunk with `set_len` still owns the block it was grown to, so
/// freeing it has to return that block and not the smaller one its new
/// length suggests. Recycling the freed block is what proves it went back to
/// the right list.
#[test]
fn a_shrunk_vector_frees_the_block_it_owns() {
    let mut allocator = Allocator::<u32, 1>::new(64);

    let mut vec = allocator.new_vec(0);
    allocator.extend_vec(&mut vec, &(0..64u32).collect::<Vec<_>>());
    let after_growth = allocator.used_capacity();

    unsafe { vec.set_len(1) };
    allocator.free_vec(&mut vec);

    // The 64-element block is back on its own list, so asking for another
    // one of the same size must reuse it rather than extend the slab.
    let mut reused = allocator.new_vec(64);
    allocator.slice_vec_mut(&mut reused).fill(7);
    assert_eq!(allocator.used_capacity(), after_growth);
}

/// Shrinking and regrowing repeatedly must not strand blocks either: every
/// cycle hands its block back under the class it was taken from.
#[test]
fn shrink_and_regrow_recycles_the_slab() {
    let mut allocator = Allocator::<u64, 1>::new(64);

    let mut vec = allocator.new_vec(0);
    allocator.extend_vec(&mut vec, &(0..128u64).collect::<Vec<_>>());
    let after_first_growth = allocator.used_capacity();

    for _ in 0..1000 {
        unsafe { vec.set_len(1) };
        allocator.extend_vec(&mut vec, &(0..127u64).collect::<Vec<_>>());
    }

    assert_eq!(
        allocator.used_capacity(),
        after_first_growth,
        "regrowing into the same size class must reuse the same block"
    );
}

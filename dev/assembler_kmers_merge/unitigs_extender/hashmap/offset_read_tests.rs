use super::*;
use colors::non_colored::NonColoredManager;
use hashes::{cn_rkhash, cn_seqhash};
use io::concurrent::temp_reads::extra_data::SequenceExtraDataTempBufferManagement;
use std::{collections::BTreeSet, sync::Arc};

const K: usize = 15;

fn canonical(seq: &[u8]) -> Vec<u8> {
    let reverse: Vec<_> = seq
        .iter()
        .rev()
        .map(|b| match b {
            b'A' => b'T',
            b'C' => b'G',
            b'G' => b'C',
            _ => b'A',
        })
        .collect();
    seq.to_vec().min(reverse)
}

/// The canonical k-mers of the unitigs the hashmap extender builds from `seq` alone, given as a
/// read that starts `start` bases into its first byte, as reads cut from a bucket can.
fn assembled_kmers<H: HashFunctionFactory>(seq: &[u8], start: usize) -> BTreeSet<Vec<u8>> {
    let mut plain = b"GTC"[..start].to_vec();
    plain.extend_from_slice(seq);
    let mut packed = Vec::new();
    CompressedRead::compress_from_plain(&plain, |b| packed.extend_from_slice(b));

    let mut extender = HashMapUnitigsExtender::<H, NonColoredManager>::new(&GlobalExtenderParams {
        k: K,
        m: 7,
        min_multiplicity: 1,
    });
    let buffer = NonColoredManager::new_temp_buffer();
    extender.add_sequence(
        &DeserializedRead {
            read: CompressedRead::new_offset(&packed, start, seq.len()),
            extra: NonColoredManager,
            flags: READ_FLAG_INCL_BEGIN | READ_FLAG_INCL_END,
            multiplicity: 1,
            minimizer_pos: 0,
            second_bucket: 0,
        },
        &buffer,
    );

    let mut data = UnitigExtensionColorsData::<NonColoredManager> {
        colors_global_table: Arc::new(()),
        unitigs_temp_colors: NonColoredManager::alloc_unitig_color_structure(),
        pending_color_set: Default::default(),
        temp_color_buffer: Default::default(),
    };
    let mut kmers = BTreeSet::new();
    extender.compute_unitigs::<false>(
        &mut data,
        |_, unitig, _, _, _, _| {
            for kmer in unitig.to_string().as_bytes().windows(K) {
                kmers.insert(canonical(kmer));
            }
        },
        false,
    );
    kmers
}

/// Rabin-Karp is not invertible: the extender starts unitigs from saved copies of the reads, which
/// must hold every k-mer of a read starting mid-byte (shifted copies lost the last ones, and a
/// lost k-mer that no extension reaches was never written).
#[test]
fn hashmap_extender_keeps_the_kmers_of_reads_starting_mid_byte() {
    let mut seed = 977u64;
    let sequence: Vec<_> = (0..64)
        .map(|_| {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            b"ACGT"[(seed >> 62) as usize]
        })
        .collect();
    for len in K..=sequence.len() {
        let read = &sequence[..len];
        let expected: BTreeSet<_> = read.windows(K).map(canonical).collect();
        for start in 0..4 {
            assert_eq!(
                assembled_kmers::<cn_seqhash::u64::CanonicalSeqHashFactory>(read, start),
                expected,
                "seqhash, read of {len} bases starting {start} bases into its byte"
            );
            assert_eq!(
                assembled_kmers::<cn_rkhash::u128::CanonicalRabinKarpHashFactory>(read, start),
                expected,
                "Rabin-Karp, read of {len} bases starting {start} bases into its byte"
            );
        }
    }
}

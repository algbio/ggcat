use super::*;

/// Byte-at-a-time reference used both as the test oracle and as the
/// documentation of what every vector kernel must produce.
pub(crate) fn scalar_masks(buf: &[u8; 64]) -> RawFastaMasks {
    let mut result = RawFastaMasks {
        open_brackets: 0,
        line_feeds: 0,
        carriage_returns: 0,
        two_bits: 0,
        mask_non_acgt: 0,
    };
    for (index, &byte) in buf.iter().enumerate() {
        let bit = 1u64 << index;
        result.open_brackets |= ((byte == b'>') as u64) * bit;
        result.line_feeds |= ((byte == b'\n') as u64) * bit;
        result.carriage_returns |= ((byte == b'\r') as u64) * bit;
        result.two_bits |= (((byte >> 1) & 3) as u128) << (2 * index);
        let upper = byte & 0b1101_1111;
        if !matches!(upper, b'A' | b'C' | b'G' | b'T') {
            result.mask_non_acgt |= bit;
        }
    }
    result
}

/// `kernel` on `block`, through its type, as the block loops call it.
pub(crate) fn extract_with(kernel: MaskKernel, block: &[u8; 64]) -> RawFastaMasks {
    assert!(kernel.is_supported(), "{kernel:?} is not supported here");
    // SAFETY: just checked.
    unsafe {
        match kernel {
            #[cfg(target_arch = "x86_64")]
            MaskKernel::Avx2 => Avx2::extract(block),
            #[cfg(target_arch = "x86_64")]
            MaskKernel::Ssse3 => Ssse3::extract(block),
            #[cfg(target_arch = "aarch64")]
            MaskKernel::Neon => Neon::extract(block),
            MaskKernel::Portable => Portable::extract(block),
        }
    }
}

/// The kernels of this build that this CPU runs, which are the ones tested.
pub(crate) fn supported_kernels() -> Vec<MaskKernel> {
    let kernels: Vec<_> = MaskKernel::all()
        .into_iter()
        .filter(|kernel| kernel.is_supported())
        .collect();
    eprintln!("kernels tested: {kernels:?}");
    kernels
}

#[test]
fn every_supported_kernel_matches_scalar_reference() {
    let kernels = supported_kernels();
    let mut state = 0x9e37_79b9u32;
    for round in 0..256 {
        let mut block = [0u8; 64];
        for (index, byte) in block.iter_mut().enumerate() {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            *byte = match (state as usize + index + round) % 17 {
                0 => b'>',
                1 => b'\n',
                2 => b'\r',
                3 => b'A',
                4 => b'c',
                5 => b'G',
                6 => b't',
                7 => b'N',
                8 => b'n',
                9 => b'R',
                _ => (state >> 24) as u8,
            };
        }
        for &kernel in &kernels {
            assert_eq!(
                extract_with(kernel, &block),
                scalar_masks(&block),
                "{kernel:?}"
            );
        }
    }
}

#[test]
fn fallback_matches_scalar_reference() {
    let mut state = 0x9e37_79b9u32;
    for round in 0..256 {
        let mut block = [0u8; 64];
        for (index, byte) in block.iter_mut().enumerate() {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            *byte = match (state as usize + index + round) % 17 {
                0 => b'>',
                1 => b'\n',
                2 => b'\r',
                3 => b'A',
                4 => b'c',
                5 => b'G',
                6 => b't',
                7 => b'N',
                8 => b'n',
                9 => b'R',
                _ => (state >> 24) as u8,
            };
        }
        assert_eq!(fallback::extract(&block), scalar_masks(&block));
        // Whatever kernel the CPU gets has to agree with it too.
        assert_eq!(
            fallback::extract(&block),
            extract_with(MaskKernel::detect(), &block)
        );
    }
}

/// A byte that matches, followed by one whose code differs in bit 0 only.
/// A borrow-based byte comparison reports the second byte as a match too,
/// so every adjacent pair is checked exhaustively.
#[test]
fn fallback_does_not_leak_between_adjacent_bytes() {
    for first in 0u16..256 {
        for second in 0u16..256 {
            let mut block = [b'x'; 64];
            block[0] = first as u8;
            block[1] = second as u8;
            assert_eq!(
                fallback::extract(&block),
                scalar_masks(&block),
                "bytes {first:#04x} {second:#04x}"
            );
        }
    }
}

#[test]
fn zero_bytes_are_not_acgt() {
    let block = [0u8; 64];
    for kernel in supported_kernels() {
        let masks = extract_with(kernel, &block);
        assert_eq!(masks.mask_non_acgt, u64::MAX, "{kernel:?}");
        assert_eq!(masks.open_brackets, 0, "{kernel:?}");
        assert_eq!(masks.line_feeds, 0, "{kernel:?}");
    }
}

#[test]
fn detect_picks_the_fastest_supported_kernel() {
    let detected = MaskKernel::detect();
    assert!(detected.is_supported());
    assert_eq!(Some(detected), supported_kernels().first().copied());
    assert!(MaskKernel::Portable.is_supported());
}

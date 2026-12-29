mod impls;

use crate::{AktorBell, AktorRinger};
use alloc::boxed::Box;
use portable_atomic::{AtomicBool, AtomicU32, AtomicUsize};
use portable_atomic_util::Arc;

pub struct AktorSampleWriter {
    ring: Arc<Ring>,
    cursor: usize,
}

pub struct AktorSampleReader {
    ring: Arc<Ring>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use]
pub struct AktorSampleRead {
    pub frames: usize,
    pub missing: usize,
    pub cut: bool,
}

const CUT: usize = 1 << (usize::BITS - 1);
const IDLE: usize = usize::MAX;

struct Ring {
    samples: Box<[AtomicU32]>,
    channels: usize,
    room: AktorRinger,
    written: AtomicUsize,
    read: AtomicUsize,
    copying: AtomicUsize,
    reader_gone: AtomicBool,
    writer_gone: AtomicBool,
}

#[track_caller]
pub fn aktor_samples(
    frames: usize,
    channels: usize,
    room: &AktorBell,
) -> (AktorSampleWriter, AktorSampleReader) {
    assert!(
        frames > 0 && channels > 0,
        "aktor_samples needs at least one frame and one channel, got {frames} frames and {channels} channels"
    );

    let Some(capacity) = frames
        .checked_mul(channels)
        .filter(|&n| n <= isize::MAX as usize / size_of::<AtomicU32>())
    else {
        panic!("aktor_samples buffer too large for {frames} frames and {channels} channels");
    };

    let ring = Arc::new(Ring {
        samples: (0..capacity).map(|_| AtomicU32::new(0)).collect(),
        channels,
        room: room.ringer(),
        written: AtomicUsize::new(0),
        read: AtomicUsize::new(0),
        copying: AtomicUsize::new(IDLE),
        reader_gone: AtomicBool::new(false),
        writer_gone: AtomicBool::new(false),
    });

    // The decoder can be waiting for this bell before it writes the first sample.
    ring.room.ring();
    (
        AktorSampleWriter {
            ring: ring.clone(),
            cursor: 0,
        },
        AktorSampleReader { ring },
    )
}

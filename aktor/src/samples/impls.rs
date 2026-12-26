use super::*;
use portable_atomic::Ordering::{Acquire, Relaxed, Release, SeqCst};

impl AktorSampleWriter {
    pub fn is_finished(&self) -> bool {
        self.ring.reader_gone.load(Acquire)
    }

    pub fn capacity(&self) -> usize {
        self.ring.samples.len() / self.ring.channels
    }

    pub fn queued(&self) -> usize {
        let ring = &self.ring;
        ring.used(ring.whole(self.cursor), ring.read.load(Acquire) & !CUT) / ring.channels
    }

    pub fn vacant(&self) -> usize {
        self.space() / self.ring.channels
    }

    fn space(&self) -> usize {
        let ring = &self.ring;
        let mut used = ring.used(self.cursor, ring.read.load(Acquire) & !CUT);

        // A clear can move the head past a block the reader is still copying.
        let copying = ring.copying.load(SeqCst);
        if copying != IDLE {
            used = used.max(ring.used(self.cursor, copying));
        }

        ring.samples.len().saturating_sub(used)
    }

    pub fn clear(&mut self) {
        self.cursor = self.ring.whole(self.cursor);
        self.ring.read.store(self.cursor | CUT, SeqCst);
        self.ring.room.ring();
    }

    #[must_use = "push the remaining samples again when there's room"]
    pub fn push<'a>(&mut self, samples: &'a [f32]) -> &'a [f32] {
        if self.is_finished() {
            return samples;
        }

        let ring = &self.ring;
        let count = samples.len().min(self.space());
        if count == 0 {
            return samples;
        }

        let (fit, rest) = samples.split_at(count);

        for (place, sample) in ring.places(self.cursor).zip(fit) {
            place.store(sample.to_bits(), Relaxed);
        }

        // A block can end between left and right. Only the writer sees
        // that last frame until the next push fills it in.
        self.cursor = ring.advance(self.cursor, count);
        let written = ring.whole(self.cursor);
        if written != ring.written.load(Relaxed) {
            ring.written.store(written, Release);
            ring.room.ring();
        }

        rest
    }
}
impl Drop for AktorSampleWriter {
    fn drop(&mut self) {
        self.ring.writer_gone.store(true, Release);
        self.ring.room.ring();
    }
}
impl AktorSampleReader {
    pub fn is_finished(&self) -> bool {
        self.ring.writer_gone.load(Acquire) && self.queued() == 0
    }

    pub fn queued(&self) -> usize {
        let ring = &self.ring;
        let head = ring.read.load(Acquire);
        let written = ring.written.load(Acquire);
        let used = ring.used(written, head & !CUT);
        if ring.read.load(Acquire) != head || used > ring.samples.len() {
            return 0;
        }

        used / ring.channels
    }

    pub fn read(&mut self, output: &mut [f32]) -> AktorSampleRead {
        let ring = &self.ring;
        let head = ring.read.load(Acquire);
        let start = head & !CUT;
        let wanted = output.len() / ring.channels;
        let mut result = AktorSampleRead {
            frames: 0,
            missing: 0,
            cut: false,
        };

        if wanted == 0 {
            return result;
        }
        if head == ring.written.load(Acquire) {
            if ring.read.load(Acquire) == head {
                result.missing = wanted;
            }
            return result;
        }

        // Before the reservation, repeated clears can wrap back to the
        // same head. After it, a push after clear belongs to the next
        // voice. Check both sides of the snapshot of written.
        ring.copying.store(start, SeqCst);
        let reserved = ring.read.load(SeqCst);
        let written = ring.written.load(Acquire);
        if reserved != head || ring.read.load(SeqCst) != head {
            ring.copying.store(IDLE, Release);
            ring.room.ring();
            return result;
        }

        let available = ring.used(written, start);
        let count = ring.whole(output.len().min(available));
        for (place, sample) in ring.places(start).zip(&mut output[..count]) {
            *sample = f32::from_bits(place.load(Relaxed));
        }

        result.frames = count / ring.channels;
        result.cut = head & CUT != 0;

        // A cut during the copy belongs to the next block.
        let end = ring.advance(start, count);
        let advanced = ring.read.compare_exchange(head, end, Release, Relaxed);
        if advanced.is_ok() && !result.cut {
            result.missing = wanted - result.frames;
        }

        ring.copying.store(IDLE, Release);
        ring.room.ring();

        result
    }
}
impl Drop for AktorSampleReader {
    fn drop(&mut self) {
        self.ring.reader_gone.store(true, Release);
        self.ring.room.ring();
    }
}
impl Ring {
    fn whole(&self, samples: usize) -> usize {
        samples - samples % self.channels
    }

    // One extra lap distinguishes full from empty. Wrapping at usize::MAX
    // could skip samples after about a day at 48 kHz on a 32 bit machine, half that in stereo.
    fn used(&self, written: usize, read: usize) -> usize {
        if written >= read {
            written - read
        } else {
            2 * self.samples.len() - read + written
        }
    }

    fn advance(&self, position: usize, count: usize) -> usize {
        let next = position + count;
        let laps = 2 * self.samples.len();

        if next < laps { next } else { next - laps }
    }

    fn places(&self, position: usize) -> impl Iterator<Item = &AtomicU32> {
        let start = if position < self.samples.len() {
            position
        } else {
            position - self.samples.len()
        };

        self.samples[start..].iter().chain(&self.samples[..start])
    }
}

shows! {
    [] AktorSampleWriter (writer => channels: writer.ring.channels);
    [] AktorSampleReader (reader => channels: reader.ring.channels);
}

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;

const FRAME_COUNT: u64 = 1_000_000;
const PAYLOAD_SIZE: usize = 64;
const RING_SIZE: usize = 1024; // Small ring so producer can lap consumer

struct TestFrame {
    sequence: AtomicU64,
    payload: [AtomicU64; PAYLOAD_SIZE / 8],
}

impl TestFrame {
    fn new() -> Self {
        const INIT: AtomicU64 = AtomicU64::new(0);
        Self {
            sequence: AtomicU64::new(0),
            payload: [INIT; PAYLOAD_SIZE / 8],
        }
    }

    fn write(&self, seq: u64) {
        let byte_val = seq % 256;
        let fill = byte_val * 0x0101010101010101; // repeat byte across u64
        for p in &self.payload {
            p.store(fill, Ordering::Relaxed);
        }
        self.sequence.store(seq, Ordering::Release);
    }

    fn read(&self) -> (u64, bool) {
        let seq = self.sequence.load(Ordering::Acquire);
        let expected_byte = seq % 256;
        let expected_fill = expected_byte * 0x0101010101010101;
        let mut valid = true;
        for p in &self.payload {
            if p.load(Ordering::Relaxed) != expected_fill {
                valid = false;
                break;
            }
        }
        (seq, valid)
    }
}

struct RingBuffer {
    slots: Box<[TestFrame]>,
    write_pos: AtomicU64,
}

impl RingBuffer {
    fn new() -> Self {
        let slots: Vec<TestFrame> = (0..RING_SIZE).map(|_| TestFrame::new()).collect();
        Self {
            slots: slots.into_boxed_slice(),
            write_pos: AtomicU64::new(0),
        }
    }
}

fn main() {
    let ring = Arc::new(RingBuffer::new());
    let ring_producer = Arc::clone(&ring);
    let ring_consumer = Arc::clone(&ring);

    let producer = thread::spawn(move || {
        for i in 1..=FRAME_COUNT {
            let idx = (i as usize - 1) % RING_SIZE;
            ring_producer.slots[idx].write(i);
            ring_producer.write_pos.store(i, Ordering::Release);
        }
    });

    let consumer = thread::spawn(move || {
        let mut mismatches = 0u64;
        let mut overwrites = 0u64;
        let mut expected_seq = 1u64;

        while expected_seq <= FRAME_COUNT {
            // Busy-loop to simulate slow consumer
            for _ in 0..50 {
                std::hint::black_box(());
            }

            let idx = ((expected_seq - 1) as usize) % RING_SIZE;
            let (seq, payload_valid) = ring_consumer.slots[idx].read();

            if seq == 0 {
                // Not written yet, spin
                continue;
            }

            if seq > expected_seq {
                // Frame was overwritten - producer lapped us
                overwrites += seq - expected_seq;
                expected_seq = seq;
            }

            if !payload_valid {
                mismatches += 1;
            }

            expected_seq += 1;
        }
        (mismatches, overwrites)
    });

    producer.join().unwrap();
    let (mismatches, overwrites) = consumer.join().unwrap();

    let total_issues = mismatches + overwrites;
    if total_issues == 0 {
        println!("PASS: {} frames verified with zero mismatches", FRAME_COUNT);
    } else {
        println!("FAIL: {} torn reads, {} overwrites detected", mismatches, overwrites);
    }
}

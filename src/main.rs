mod path;

use path::{Queue, Consumer};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;

const FRAMES_PER_PRODUCER: u64 = 100_000;
const PAYLOAD_SIZE: usize = 64;

#[derive(Debug)]
struct TestFrame {
    producer_id: u8,
    sequence: u64,
    payload: [u8; PAYLOAD_SIZE],
}

impl TestFrame {
    fn new(producer_id: u8, sequence: u64) -> Self {
        let fill_byte = ((producer_id as u64 * 1000 + sequence) % 256) as u8;
        Self {
            producer_id,
            sequence,
            payload: [fill_byte; PAYLOAD_SIZE],
        }
    }

    fn verify(&self) -> bool {
        let expected_byte = ((self.producer_id as u64 * 1000 + self.sequence) % 256) as u8;
        self.payload.iter().all(|&b| b == expected_byte)
    }
}

fn main() {
    let queue = Arc::new(Queue::new());
    let total_frames = AtomicU64::new(0);
    let total_frames_ref = Arc::new(total_frames);

    // Spawn 3 producer threads
    let producers: Vec<_> = (0..3)
        .map(|id| {
            let q = Arc::clone(&queue);
            let counter = Arc::clone(&total_frames_ref);
            thread::spawn(move || {
                for seq in 0..FRAMES_PER_PRODUCER {
                    let frame = TestFrame::new(id, seq);
                    q.producer(frame);
                    counter.fetch_add(1, Ordering::Relaxed);
                }
            })
        })
        .collect();

    // Consumer thread
    let queue_consumer = Arc::clone(&queue);
    let consumer_counter = Arc::clone(&total_frames_ref);
    let consumer = thread::spawn(move || {
        let mut consumer = Consumer::new(queue_consumer);
        let mut mismatches = 0u64;
        let mut received = 0u64;
        let mut per_producer = [0u64; 3];
        let expected_total = 3 * FRAMES_PER_PRODUCER;

        while received < expected_total {
            let frame = consumer.display();
            received += 1;

            if !frame.verify() {
                mismatches += 1;
            }

            if frame.producer_id < 3 {
                per_producer[frame.producer_id as usize] += 1;
            }
        }

        (mismatches, per_producer)
    });

    // Wait for producers
    for p in producers {
        p.join().unwrap();
    }

    let (mismatches, per_producer) = consumer.join().unwrap();

    println!("Received frames per producer: {:?}", per_producer);
    println!("Total frames: {}", per_producer.iter().sum::<u64>());

    if mismatches == 0 {
        println!("PASS: All frames verified with zero mismatches");
    } else {
        println!("FAIL: {} payload mismatches detected", mismatches);
    }
}

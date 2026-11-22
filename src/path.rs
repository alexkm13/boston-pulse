use std::sync::atomic::{AtomicUsize, AtomicU32, AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;

#[derive(Debug)]
pub struct Queue<T> {
    tickets: AtomicU32,
    flags: [AtomicBool; 4],
    slots: [UnsafeCell<Option<T>>; 4],
}

#[derive(Debug)]
pub struct Consumer<T> {
    servicing_ticket: u32,
    display: Arc<Queue<T>>,
}

unsafe impl<T: Send> Sync for Queue<T> {}

impl<T> Queue<T> {
    pub fn new() -> Self {
        Self {
            tickets: AtomicU32::new(0),
            flags: std::array::from_fn(|_| AtomicBool::new(true)),
            slots: std::array::from_fn(|_| UnsafeCell::new(None)),
        }
    }
    pub fn producer(&self, frame: T) {
        let ticket = self.tickets.fetch_add(1, Ordering::Relaxed);
        let i = (ticket % 4) as usize;
        while self.flags[i].load(Ordering::Acquire) != true {
            std::hint::spin_loop();
        }

        unsafe {
            *self.slots[i].get() = Some(frame);
        };

        self.flags[i].store(false, Ordering::Release);
    }
} 

impl<T> Consumer<T> {
    pub fn display(&mut self) -> T {
        let i = (self.servicing_ticket % 4) as usize;
        while self.display.flags[i].load(Ordering::Acquire) {
            std::hint::spin_loop();
        }
        let taken_frame: Option<T> = unsafe { (*self.display.slots[i].get()).take() };
        self.display.flags[i].store(true, Ordering::Release);
        self.servicing_ticket = self.servicing_ticket.wrapping_add(1); 
        taken_frame.unwrap() 
    }
    pub fn new(queue: Arc<Queue<T>>) -> Self {
        Self {
            servicing_ticket: 0,
            display: queue
        }
    }
}

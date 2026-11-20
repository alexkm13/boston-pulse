use std::sync::atomic::{AtomicUsize, AtomicU32, AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;

#[derive(Debug)]
pub struct Queue<T> {
    tickets: AtomicU32,
    flags: [AtomicBool; 4],
    slots: [UnsafeCell<T>; 4],
}

unsafe impl Sync<T> for Queue<T> {}

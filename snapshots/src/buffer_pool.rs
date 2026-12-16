//! Buffers recycled between a caller and its zstd workers, to avoid alloc churn on every frame.
use crossbeam_channel::{Receiver, Sender, unbounded};

/// Shared by a caller and its workers. The pool holds no more buffers than were ever in use at
/// once, so its memory is bounded by the caller's limit on frames in flight.
#[derive(Clone)]
pub(crate) struct BufferPool {
    done_sender: Sender<Vec<u8>>,
    available_receiver: Receiver<Vec<u8>>,
    /// Capacity of a new buffer, sized for the largest frame the caller expects
    buffer_capacity: usize,
}

impl BufferPool {
    pub(crate) fn new(buffer_capacity: usize) -> Self {
        let (done_sender, available_receiver) = unbounded();
        Self {
            done_sender,
            available_receiver,
            buffer_capacity,
        }
    }

    /// Returns an empty buffer, recycled if one is available.
    pub(crate) fn get(&self) -> Vec<u8> {
        self.available_receiver
            .try_recv()
            .unwrap_or_else(|_| Vec::with_capacity(self.buffer_capacity))
    }

    pub(crate) fn put(&self, mut buffer: Vec<u8>) {
        buffer.clear();
        self.done_sender
            .send(buffer)
            .expect("the pool should keep its channel open");
    }
}

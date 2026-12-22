use std::collections::VecDeque;
use std::mem;

use daymark::Baggage;
use opentelemetry_proto::tonic::logs::v1::LogRecord;

#[derive(Debug)]
pub struct QueuedEvent {
    pub seq: u64,
    pub resource: Baggage,
    pub record: LogRecord,
    pub encoded_len: usize,
    pub queue_bytes: usize,
}

pub struct EventQueue {
    entries: VecDeque<QueuedEvent>,
    max_events: usize,
    max_bytes: usize,
    bytes: usize,
    encoded_len: usize,
}

impl EventQueue {
    pub fn new(max_events: usize, max_bytes: usize) -> Self {
        Self {
            entries: VecDeque::new(),
            max_events,
            max_bytes,
            bytes: 0,
            encoded_len: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn is_full(&self) -> bool {
        self.len() >= self.max_events || self.max_bytes - self.bytes < size_of::<QueuedEvent>()
    }

    pub fn estimated_batch_bytes(&self) -> usize {
        self.encoded_len
    }

    pub fn front(&self) -> Option<&QueuedEvent> {
        self.entries.front()
    }

    pub fn take_all(&mut self) -> VecDeque<QueuedEvent> {
        self.bytes = 0;
        self.encoded_len = 0;
        mem::take(&mut self.entries)
    }

    pub fn push(&mut self, entry: QueuedEvent) -> bool {
        if self.len() >= self.max_events || entry.queue_bytes > self.max_bytes - self.bytes {
            return false;
        }
        self.bytes += entry.queue_bytes;
        self.encoded_len += entry.encoded_len;
        self.entries.push_back(entry);
        true
    }

    pub fn pop_batch(&mut self, max_events: usize, max_bytes: usize) -> Vec<QueuedEvent> {
        let mut batch = Vec::with_capacity(self.len().min(max_events));
        let mut remaining = max_bytes;
        while batch.len() < max_events
            && self
                .entries
                .front()
                .is_some_and(|entry| entry.encoded_len <= remaining)
        {
            let entry = self.entries.pop_front().unwrap();
            remaining -= entry.encoded_len;
            self.encoded_len -= entry.encoded_len;
            self.bytes -= entry.queue_bytes;
            batch.push(entry);
        }
        batch
    }
}

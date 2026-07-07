use super::*;
use std::collections::VecDeque;

/// Submission queue.
///
/// This handles storing pending commands and manages the queue head entry pointer.
pub(crate) struct SubmissionQueue {
    queue_size: usize,
    queue: VecDeque<SubmissionQueueEntry>,
    head_pointer: usize,
}

impl SubmissionQueue {
    pub(crate) const fn new(queue_size: u16, head_ptr: u16) -> Self {
        Self {
            queue_size: queue_size as usize,
            queue: VecDeque::new(),
            head_pointer: head_ptr as usize,
        }
    }

    /// Returns the number of commands in the queue.
    pub(crate) fn len(&self) -> usize {
        self.queue.len()
    }

    /// Push a SQE to the submission queue.
    ///
    /// Returns `Err(())` if the queue overflows.
    /// It is the hosts responsibility to ensure this doesn't overflow.
    pub(crate) fn push(&mut self, entry: SubmissionQueueEntry) -> Result<(), ()> {
        if self.queue.len() <= self.queue_size {
            self.queue.push_back(entry);
            Ok(())
        } else {
            Err(())
        }
    }

    /// Pops a submission queue entry, returns and increments the SQHP.
    pub(crate) fn pop(&mut self) -> Option<(SubmissionQueueEntry, u16)> {
        let rc = self.queue.pop_front()?;
        let head_pointer = self.head_pointer;
        self.head_pointer = self.head_pointer.wrapping_add(1);
        Some((rc, (head_pointer as u16) % (self.queue_size as u16)))
    }

    /// Returns a reference to an SQE.
    ///
    /// This can be used to prefetch data before the command is executed.
    pub(crate) fn inspect(&self, index: usize) -> Option<&SubmissionQueueEntry> {
        self.queue.get(index)
    }
}

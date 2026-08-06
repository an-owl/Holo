use super::*;
use std::collections::VecDeque;

/// Submission queue.
///
/// This handles storing pending commands and manages the queue head entry pointer.
pub(crate) struct SubmissionQueue {
    queue_size: usize,
    queue: VecDeque<(SubmissionQueueEntry, u16)>,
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

    pub(crate) fn get(&mut self, index: usize) -> Option<(SubmissionQueueEntry, u16)> {
        self.queue.remove(index)
    }

    /// Push a SQE to the submission queue.
    ///
    /// Returns `Err(())` if the queue overflows.
    /// It is the hosts responsibility to ensure this doesn't overflow.
    pub(crate) fn push(&mut self, entry: SubmissionQueueEntry) -> Result<(), ()> {
        if self.queue.len() <= self.queue_size {
            self.queue
                .push_back((entry, (self.head_pointer % self.queue_size) as u16));
            self.advance_head();
            Ok(())
        } else {
            Err(())
        }
    }

    fn advance_head(&mut self) {
        self.head_pointer = self.head_pointer.wrapping_add(1);
    }

    /// Returns a head pointer for a command which has been skipped.
    ///
    /// This should be used for commands that are executed immediately without being queued.
    pub(crate) fn skip_cmd(&mut self) -> u16 {
        let rc = self.head_pointer % self.queue_size;
        self.advance_head();
        rc as u16
    }

    /// Pops a submission queue entry, returns and increments the SQHP.
    pub(crate) fn pop(&mut self) -> Option<(SubmissionQueueEntry, u16)> {
        let rc = self.queue.pop_front()?;
        Some(rc)
    }

    /// Returns a reference to an SQE.
    ///
    /// This can be used to prefetch data before the command is executed.
    pub(crate) fn inspect(&self, index: usize) -> Option<&SubmissionQueueEntry> {
        self.queue.get(index).map(|e| &e.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn push_pop() {
        let mut queue = SubmissionQueue::new(1024, 0);
        queue.push(zerocopy::transmute!([0u8; 64])).unwrap();
        queue.push(zerocopy::transmute!([0u8; 64])).unwrap();
        queue.push(zerocopy::transmute!([0u8; 64])).unwrap();

        queue.pop();
        queue.pop();
        queue.pop();
        queue.pop().ok_or(()).unwrap_err()
    }

    #[test]
    fn inspect() {
        let mut queue = SubmissionQueue::new(1024, 0);
        let mut r = [0u8; 64];
        queue.push(zerocopy::transmute!(r)).unwrap();
        r[2] = 1;
        queue.push(zerocopy::transmute!(r)).unwrap();
        r[2] = 2;
        queue.push(zerocopy::transmute!(r)).unwrap();

        assert_eq!(queue.inspect(0).unwrap().header.command_id.0, 0);
        assert_eq!(queue.inspect(1).unwrap().header.command_id.0, 1);
        assert_eq!(queue.inspect(2).unwrap().header.command_id.0, 2);
    }

    #[test]
    fn skip() {
        let mut queue = SubmissionQueue::new(1024, 0);
        let mut r = [0u8; 64];
        queue.push(zerocopy::transmute!(r)).unwrap();
        r[2] = 1;
        queue.push(zerocopy::transmute!(r)).unwrap();
        r[2] = 2;
        queue.push(zerocopy::transmute!(r)).unwrap();

        assert_eq!(queue.inspect(0).unwrap().header.command_id.0, 0);
        assert_eq!(queue.inspect(1).unwrap().header.command_id.0, 1);
        assert_eq!(queue.inspect(2).unwrap().header.command_id.0, 2);

        assert_eq!(queue.skip_cmd(), 3);
        assert_eq!(queue.skip_cmd(), 4);

        assert_eq!(queue.pop().unwrap().1, 0);
        assert_eq!(queue.pop().unwrap().1, 1);
        assert_eq!(queue.pop().unwrap().1, 2);
    }
}

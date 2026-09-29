use bitflags::bitflags;
use holo_common::command::*;
use std::collections::VecDeque;
use std::ops::Deref;
use std::sync::atomic::Ordering;

/// Submission queue.
///
/// This handles storing pending commands and manages the queue head entry pointer.
// todo: Change this so it's an MMU accelerated ringbuffer where the position is the SQ head pointer
// This will need a tag to indicate the command has been run though.
// Maybe use a command specific opcode?
pub(crate) struct SubmissionQueue {
    queue_size: usize,
    queue: VecDeque<TaggedEntry>,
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
        self.queue
            .remove(index)
            .map(|entry| (entry.sqe, entry.sq_head_pointer))
    }

    /// Push a SQE to the submission queue.
    ///
    /// Returns `Err(())` if the queue overflows.
    /// It is the hosts responsibility to ensure this doesn't overflow.
    pub(crate) fn push(&mut self, entry: SubmissionQueueEntry) -> Result<(), ()> {
        if self.queue.len() <= self.queue_size {
            let entry = TaggedEntry {
                sqe: entry,
                entry_state: AtomicEntryState::new(),
                sq_head_pointer: (self.head_pointer % self.queue_size) as u16,
            };
            self.queue.push_back(entry);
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
        Some((rc.sqe, rc.sq_head_pointer))
    }

    /// Returns a reference to an SQE.
    ///
    /// This can be used to prefetch data before the command is executed.
    pub(crate) fn inspect(&self, index: usize) -> Option<&TaggedEntry> {
        self.queue.get(index)
    }

    /// Fetches the requested [SubmissionQueueEntry] and SQ head pointer if it's present
    /// for the purpose of invalidating it.
    pub(crate) fn remove(&mut self, cid: CommandId) -> Option<(SubmissionQueueEntry, u16)> {
        for i in 0..self.queue.len() {
            if self.queue[i].header.command_id == cid {
                let Some(TaggedEntry {
                    sqe,
                    sq_head_pointer,
                    ..
                }) = self.queue.remove(i)
                else {
                    continue;
                };
                return Some((sqe, sq_head_pointer));
            }
        }

        None
    }
}

pub(crate) struct TaggedEntry {
    sqe: SubmissionQueueEntry,
    entry_state: AtomicEntryState,
    sq_head_pointer: u16,
}

impl TaggedEntry {
    pub(crate) fn fetched_data(&self) {
        self.entry_state.update(|mut s| {
            s.set(EntryState::FETCHED_DATA, true);
            s
        })
    }

    pub(crate) fn state(&self) -> EntryState {
        self.entry_state.get()
    }
}

impl Deref for TaggedEntry {
    type Target = SubmissionQueueEntry;

    fn deref(&self) -> &Self::Target {
        &self.sqe
    }
}

bitflags! {
    pub(crate) struct EntryState: u16 {
        const FETCHED_DATA = 1 << 1;
    }
}

struct AtomicEntryState(std::sync::atomic::AtomicU16);

impl AtomicEntryState {
    const fn new() -> Self {
        Self(std::sync::atomic::AtomicU16::new(0))
    }

    fn get(&self) -> EntryState {
        EntryState::from_bits_retain(self.0.load(Ordering::Relaxed))
    }

    fn set(&self, state: EntryState) {
        self.0.store(state.bits(), Ordering::Relaxed);
    }

    fn update<F: Fn(EntryState) -> EntryState>(&self, f: F) {
        self.set(f(self.get()));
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

        assert_eq!(queue.inspect(0).unwrap().header.command_id.raw(), 0);
        assert_eq!(queue.inspect(1).unwrap().header.command_id.raw(), 1);
        assert_eq!(queue.inspect(2).unwrap().header.command_id.raw(), 2);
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

        assert_eq!(queue.inspect(0).unwrap().header.command_id.raw(), 0);
        assert_eq!(queue.inspect(1).unwrap().header.command_id.raw(), 1);
        assert_eq!(queue.inspect(2).unwrap().header.command_id.raw(), 2);

        assert_eq!(queue.skip_cmd(), 3);
        assert_eq!(queue.skip_cmd(), 4);

        assert_eq!(queue.pop().unwrap().1, 0);
        assert_eq!(queue.pop().unwrap().1, 1);
        assert_eq!(queue.pop().unwrap().1, 2);
    }
}

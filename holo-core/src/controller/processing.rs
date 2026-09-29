use holo_common::command::{CompletionQueueEntry, NoHeadPtr, SubmissionQueueEntry};

pub(crate) mod admin;
pub(crate) mod io;

pub trait CommandProcessor: Send + 'static {
    /// Submit a command to run.
    /// This returns a future that returns a [tokio::task::JoinHandle].
    /// The future returns once the command has begun processing.
    /// The processor is allowed to stall command processing for any reason,
    /// but should attempt to limit it to internal synchronization.
    fn run(
        &self,
        submission_queue_entry: SubmissionQueueEntry,
        data: Vec<Box<[u8]>>,
    ) -> impl Future<
        Output = impl Future<Output = (CompletionQueueEntry<NoHeadPtr>, Vec<Box<[u8]>>)> + Send,
    > + Send;
}

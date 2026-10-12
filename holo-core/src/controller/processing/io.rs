use crate::command::io::*;
use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use holo_common::command::{
    CompletionQueueEntry, CompletionStatus, NoHeadPtr, NvmeGenericStatus, SubmissionQueueEntry,
};
use std::num::NonZeroU8;
use std::sync::Arc;
use tracing::instrument;

pub use crate::command::admin::identify::IdentifyArgs;
pub use bogus_processor::BogusProcessor;
pub use file_io::FileIo;
pub use mem_kv::MemKv;

pub(crate) static LBA_FORMATS: [LbaFormat; 64] = {
    let mut def = [LbaFormat {
        meta_size: 0,
        lba_size: None,
        performance: RelativePerformance::Best,
    }; 64];
    def[0] = LbaFormat {
        meta_size: 0,
        lba_size: NonZeroU8::new(9),
        performance: RelativePerformance::Best,
    };
    def[1] = LbaFormat {
        meta_size: 0,
        lba_size: NonZeroU8::new(12),
        performance: RelativePerformance::Best,
    };
    def
};

mod bogus_processor;
mod file_io;
mod mem_kv;

pub struct IoCommandProcessor {
    pub(crate) controller: Arc<super::super::Controller>,
}

impl super::CommandProcessor for IoCommandProcessor {
    #[instrument(skip_all, fields(cid = %sqe.header.command_id))]
    fn run(
        &self,
        sqe: SubmissionQueueEntry,
        data: Vec<Box<[u8]>>,
    ) -> impl Future<
        Output = impl Future<Output = (CompletionQueueEntry<NoHeadPtr>, Vec<Box<[u8]>>)> + Send,
    > + Send {
        async move {
            let sets = self.controller.io_sets.read().await;
            let Some(f) = sets.get(sqe.nsid) else {
                return async move {
                    (
                        CompletionQueueEntry::new_no_head(
                            sqe.header.command_id,
                            CompletionStatus::new_simple(
                                NvmeGenericStatus::InvalidNamespaceOrFormat,
                            ),
                            0u64,
                        ),
                        vec![],
                    )
                }
                .boxed();
            };

            f.run_cmd(sqe, data).await
        }
    }
}

pub trait IoCommandEngine: Send + Sync + 'static {
    fn run_cmd<'a>(
        &'a self,
        sqe: SubmissionQueueEntry,
        data: Vec<Box<[u8]>>,
    ) -> BoxFuture<'a, BoxFuture<'static, (CompletionQueueEntry<NoHeadPtr>, Vec<Box<[u8]>>)>>;

    fn identify_ns(&self, args: IdentifyArgs) -> BoxFuture<'_, (CompletionStatus, Box<[u8]>)>;
}

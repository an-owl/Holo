use crate::nvm::command::{
    CompletionQueueEntry, NoHeadPtr, NvmeGenericStatus, SubmissionQueueEntry,
};
use bitfield::{bitfield_bitrange, bitfield_fields};
use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use holo_nvme::nvm::command::CompletionStatus;
use std::sync::Arc;
use tracing::{error, info, instrument};
use zerocopy::{Immutable, IntoBytes, TryFromBytes};

mod bogus_processor;
pub use bogus_processor::BogusProcessor;

pub struct IoCommandProcessor {
    pub(crate) queue: Arc<QueueWorker<IoQueue>>,
    pub(crate) controller: Arc<super::super::Controller>,
}

impl super::CommandProcessor for IoCommandProcessor {
    fn run(
        &self,
        sqe: SubmissionQueueEntry,
        data: Vec<Box<[u8]>>,
    ) -> impl Future<
        Output = impl Future<Output = (CompletionQueueEntry<NoHeadPtr>, Vec<Box<[u8]>>)> + Send,
    > + Send {
        async move {
            let sets = self.controller.io_sets.read().await;
            let Some(f) = sets.get(&sqe.nsid) else {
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
}

#[derive(Clone, Copy, Debug, TryFromBytes, Immutable)]
#[repr(u8)]
enum NvmCmd {
    Flush = 0x0,
    Write = 0x1,
    Read = 0x2,
    WriteUncorrectable = 0x4,
    Compare = 0x5,
    WriteZeroes = 0x8,
    Verify = 0xc,
    Copy = 0x19,
}

pub trait NvmIoNamespace: Send + Sync + 'static {
    const NAME: &'static str;

    /// Flushes all buffered data to the non-volatile media.
    ///
    /// If the namespace is associated with a file then the implementation should be cautious
    /// to flush the data depending on whether a volatile write cache is enabled within [holo_nvme].
    fn flush(
        &self,
    ) -> impl Future<Output = impl Future<Output = CompletionStatus> + Send + 'static> + Send;

    /// Reads `len * lba_size` bytes starting at the LBA `offset`.
    fn read(
        &self,
        offset: u64,
        len: u16,
        profile: NvmIoArgs,
    ) -> impl Future<
        Output = impl Future<Output = (CompletionStatus, Vec<Box<[u8]>>)> + Send + 'static,
    > + Send;

    /// Writes `data` as a contiguous buffer to `offset` for `len * lba_size` bytes.
    ///
    /// If `profile.fua` is set then the data should not be cached and if the namespace is
    /// associated with a file then the file should be flushed after the write operation is completed.
    fn write(
        &self,
        offset: u64,
        len: u16,
        data: Vec<Box<[u8]>>,
        profile: NvmIoArgs,
    ) -> impl Future<Output = impl Future<Output = CompletionStatus> + Send + 'static> + Send;
}

impl<T> IoCommandEngine for T
where
    T: NvmIoNamespace,
{
    #[instrument(skip_all)]
    fn run_cmd<'a>(
        &'a self,
        sqe: SubmissionQueueEntry,
        data: Vec<Box<[u8]>>,
    ) -> BoxFuture<'a, BoxFuture<'static, (CompletionQueueEntry<NoHeadPtr>, Vec<Box<[u8]>>)>> {
        async move {
            let Ok(opcode): Result<NvmCmd, _> = zerocopy::try_transmute!(sqe.header.command_opcode)
            else {
                error!(
                    "Io command has invalid opcode {:#X}",
                    sqe.header.command_opcode
                );
                return async move {
                    (
                        CompletionQueueEntry::new_no_head(
                            sqe.header.command_id,
                            CompletionStatus::new_simple(NvmeGenericStatus::InvalidCommandOpcode),
                            0u64,
                        ),
                        vec![],
                    )
                }
                .boxed();
            };

            info!("Attempting to {:?} - NS {:x?}", opcode, sqe.nsid);
            match opcode {
                NvmCmd::Flush => {
                    let f = self.flush().await;
                    FutureExt::map(f, move |s| {
                        (
                            CompletionQueueEntry::new_no_head(sqe.header.command_id, s, 0u64),
                            vec![],
                        )
                    })
                    .boxed()
                }

                NvmCmd::Read => {
                    let args = NvmIoArgs::from_sqe(&sqe);
                    let (pos, len) = NvmIoArgs::geom(&sqe);

                    let f = self.read(pos, len, args).await;
                    FutureExt::map(f, move |(s, d)| {
                        (
                            CompletionQueueEntry::new_no_head(sqe.header.command_id, s, 0u64),
                            d,
                        )
                    })
                    .boxed()
                }

                NvmCmd::Write => {
                    let args = NvmIoArgs::from_sqe(&sqe);
                    let (pos, len) = NvmIoArgs::geom(&sqe);

                    let f = self.write(pos, len, data, args).await;
                    FutureExt::map(f, move |s| {
                        (
                            CompletionQueueEntry::new_no_head(sqe.header.command_id, s, 0),
                            vec![],
                        )
                    })
                    .boxed()
                }

                _ => async move {
                    (
                        CompletionQueueEntry::new_no_head(
                            sqe.header.command_id,
                            CompletionStatus::new_simple(NvmeGenericStatus::InvalidCommandOpcode),
                            0u64,
                        ),
                        vec![],
                    )
                }
                .boxed(),
            }
        }
        .boxed()
    }
}

pub struct NvmIoArgs {
    pub fua: bool,
}

impl NvmIoArgs {
    fn from_sqe(sqe: &SubmissionQueueEntry) -> Self {
        let dw12 = NvmIoDword12(sqe.dword_10[2]);

        NvmIoArgs {
            fua: dw12.forced_unit_access(),
        }
    }

    /// Fetches to operation position and length from the given [SubmissionQueueEntry]
    fn geom(sqe: &SubmissionQueueEntry) -> (u64, u16) {
        let len = NvmIoDword12(sqe.dword_10[2]).lba_len() as u16;
        let pos_raw = sqe.dword_10[..2].as_bytes().try_into().unwrap();
        let pos = u64::from_be_bytes(pos_raw);
        (pos, len)
    }
}

struct NvmIoDword12(u32);

bitfield_bitrange!(struct NvmIoDword12(u32));

impl NvmIoDword12 {
    bitfield_fields! {
        u32;
        lba_len, _: 15,0;
        command_extension_type, _: 19,16;
        storage_tag_check, _: 24;
        protection_information, _: 29,26;
        forced_unit_access, _: 30;
        limited_retry, _: 31;
    }
}

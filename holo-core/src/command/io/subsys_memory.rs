use crate::command::admin::identify::NsDescriptor;
use crate::command::io::{NsFeatures, NvmIdentifyNs};
use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use holo_common::command::IoCommandEngine;
use holo_common::command::identify::{IdentifyArgs, IdentifyPage};
use holo_common::command::{
    CommandSet, CompletionQueueEntry, CompletionStatus, NvmeGenericStatus, SubmissionQueueEntry,
};
use memmap2::{Advice, UncheckedAdvice};
use serde::Deserialize;
use std::fs::File;
use std::num::{NonZeroU8, NonZeroU32, NonZeroU64};
use std::os::fd::AsRawFd;
use std::sync::Arc;
use tracing::{debug, error, info, trace, warn};
use zerocopy::{Immutable, IntoBytes, TryFromBytes};

pub const SLM_VERSION: u32 = (1 << 16) | (1 << 8);
const PAGE_SIZE: usize = 4096;
const PAGE_MASK: usize = PAGE_SIZE - 1;
pub const NAME: &str = "sys-mem";

#[derive(Debug, Clone, Copy, Eq, PartialEq, TryFromBytes)]
#[repr(u8)]
pub enum Opcode {
    Copy = 1,
    Read = 2,
    Fill = 4,
    Write = 5,
}

/// The Subsystem Local Memory (3) command set trait.
///
/// All commands from the host must be dword aligned. Data may be accessed internally with byte granularity.
/// Implementations should *not* assess data ranges. This shall be performed by the controller.
///
/// Holo whill not provide atomic guarantees (i.e. atomic granularity = 1)
///
/// This trait does not include a flush command. Flush shall always be a no-op and so will be
/// discarded by the controller.
///
/// This command set does not use any form of command synchronization,
/// commands may begin execution immediately.
pub(crate) trait SubsystemLocalMemory {
    /// Fills the specified memory region with zeros.
    fn fill(self, pos: u64, len: u32) -> impl Future<Output = CompletionStatus> + Send + 'static;

    /// Read `len` bytes beginning at `pos`.
    fn read(
        self,
        pos: u64,
        len: u32,
    ) -> impl Future<Output = (CompletionStatus, Box<[u8]>)> + Send + 'static;

    /// Write `len` bytes beginning at `pos`.
    fn write(
        self,
        pos: u64,
        len: u32,
        data: Vec<Box<[u8]>>,
    ) -> impl Future<Output = CompletionStatus> + Send + 'static;

    fn identify(&self) -> super::NvmIdentifyNs;

    fn cmd_specific_identify_ns(&self) -> SlmIdentifyNs;

    /// This fn is in the code path for handling [IdentifyPage::IoCommandIdentifyNamespace]
    /// when CSI is set to [crate::nvm::command::CommandSet::NvmIo] and NSID is set to this namespace.
    fn cmd_set_controller_struct(&self) -> SlmCommandSetIdentifyNs {
        SlmCommandSetIdentifyNs::new()
    }

    /// Returns the namespace descriptors for the namespace.
    ///
    /// This is required to return at least one descriptor.
    // This uses Vec which isn't really ideal, but this is not called frequently anyway
    fn get_descriptors(&self) -> Vec<NsDescriptor>;

    #[allow(dead_code)]
    fn get_fd(&self) -> i32;
}

#[derive(IntoBytes, Immutable)]
#[repr(C, packed)]
pub(crate) struct SlmIdentifyNs {
    namespace_size: u64,
    number_of_formats: u8,          // Must be set to zero
    optimal_write_granularity: u32, // This is misaligned.
    copy_max_len: Option<NonZeroU64>,
    copy_max_single_source_range: Option<NonZeroU32>,
    copy_max_source_range_count: Option<NonZeroU8>,
    _reserved: [u8; 486], // :(
    formats: [SlmFormat; 32],
}

impl SlmIdentifyNs {
    pub(crate) const fn new(size: u64) -> Self {
        let mut formats = [SlmFormat::invalid(); _];
        formats[0] = SlmFormat::valid();
        Self {
            namespace_size: size,
            number_of_formats: 0,
            optimal_write_granularity: 64,
            copy_max_len: None,
            copy_max_single_source_range: None,
            copy_max_source_range_count: None,
            _reserved: [0; _],
            formats,
        }
    }
}

#[derive(Copy, Clone, IntoBytes, Immutable)]
#[repr(C)]
pub(crate) struct SlmFormat {
    data_size: u8, // must be set to zero.
    _reserved: [u8; 14],
    valid: u8, // Bit 7 indicates valid.
}

impl SlmFormat {
    const fn valid() -> Self {
        Self {
            data_size: 0,
            _reserved: [0; _],
            valid: 1 << 7,
        }
    }

    const fn invalid() -> Self {
        Self {
            data_size: 0,
            _reserved: [0; _],
            valid: 0,
        }
    }
}

#[derive(IntoBytes, Immutable)]
#[allow(unused)]
pub(crate) struct SlmCommandSetIdentifyNs {
    version: u32,
}

impl SlmCommandSetIdentifyNs {
    pub(crate) const fn new() -> Self {
        Self {
            version: SLM_VERSION,
        }
    }
}

impl Default for SlmCommandSetIdentifyNs {
    fn default() -> Self {
        Self::new()
    }
}

/// This is *the* namespace for Subsystem Local Memory.
/// Internally it uses an anonymous `mmap`ed memory region.
///
/// The memory region is allowed by the NVMe Subsystem Local Memory specification to be mutable aliased.
/// It is the hosts job to ensure that the stored data remains sane.
///
/// # Safety
///
/// MemoryNamespace allows aliased mutable access to this for the purpose of command operation.
/// The mapped *memory* is owned by the namespace, the *data within* is owned by the host.
/// It is therefore the hosts job to ensure that memory safety of the contained data.
pub(crate) struct MemoryNamespace {
    mmap: memmap2::MmapMut,
    file: File,
    pointer: *mut u8,
    config: NamespaceConfig,
}

impl Drop for MemoryNamespace {
    fn drop(&mut self) {
        let _ = self
            .file
            .set_len(0) // We cant unlink the file but we can delete its data.
            .inspect_err(|e| error!("Failed to perform cleanup: {e}"));
    }
}

#[derive(Deserialize, Debug)]
struct NamespaceConfig {
    #[serde(with = "byte_unit_serde")]
    size: u64,

    /// Enable promotion to hugepage
    #[serde(default)]
    enable_hugepage: bool,

    /// Indicates the minimum length for a "fill" command to clear the indicated memory range.
    #[serde(with = "byte_unit_serde", default = "default_inval_threshold")]
    inval_threshold: u64,
}

fn default_inval_threshold() -> u64 {
    65536
}

impl MemoryNamespace {
    pub(crate) fn new(cfg: &str) -> anyhow::Result<Self> {
        let cfg: NamespaceConfig = toml::from_str(cfg)?;

        let file = tempfile::tempfile()?;
        file.set_len(cfg.size)?;

        info!("Creating Subsystem Local Memory namespace with config {cfg:?}");
        // tempfile::tempfile()
        let mut mmap = unsafe {
            memmap2::MmapOptions::new()
                .len(cfg.size.try_into()?)
                .map_mut(&file)?
        };

        if cfg.enable_hugepage {
            let _ = mmap
                .advise(Advice::HugePage)
                .inspect_err(|e| error!("Failed to enable hugepage: {e}"));
        }

        Ok(Self {
            pointer: mmap.as_mut_ptr(),
            mmap,
            config: cfg,
            file,
        })
    }

    /// Determines if the given args are within namespace memory range.
    const fn pos_sane(&self, offset: u64, len: u32) -> bool {
        offset + len as u64 <= self.config.size
    }

    /// Attempts to set `MADV_REMOVE` advise for the given range for the
    /// If the range is not page aligned then extra leading and trailing bytes will be set to zero.
    ///
    /// If the call to `madvise` fails then memory will not be modified.
    unsafe fn try_invaladate_unaligned(&self, offset: u64, len: u32) -> anyhow::Result<()> {
        // Note that the system memory layout shall prevent overflows & data truncation
        let bottom_len = len as usize & PAGE_MASK;

        let inval_offset = offset as usize + bottom_len;
        let inval_len = len as usize - bottom_len;

        let tail_len = (len as usize - bottom_len) & PAGE_MASK;
        let tail_offset = offset as usize + (len as usize - tail_len);

        // SAFETY: Upheld by host
        unsafe {
            self.invalidate(inval_offset, inval_len)?;
            self.set_zero(offset as usize, bottom_len);
            self.set_zero(tail_offset, tail_len);
        }

        Ok(())
    }

    /// Attempts to remove the indicated range, freeing the associated memory.
    /// Upon success, all subsequent reads shall return `0`.
    unsafe fn invalidate(&self, offset: usize, len: usize) -> anyhow::Result<()> {
        // SAFETY: It's the hosts job to ensure this is safe. Not mine.
        // It's their data.
        anyhow::ensure!(len != 0, "Invalidate len is zero");
        unsafe {
            self.mmap
                .unchecked_advise_range(UncheckedAdvice::Remove, offset, len)
        }?;
        Ok(())
    }

    /// Sets the indicated range to zero.
    unsafe fn set_zero(&self, offset: usize, len: usize) {
        // SAFETY: Upheld by caller
        unsafe { self.pointer.byte_add(offset).write_bytes(0, len) };
    }
}

// SAFETY: MemoryNamespace contains a mutable raw pointer.
// See struct doc for why this is safe.
unsafe impl Send for MemoryNamespace {}
unsafe impl Sync for MemoryNamespace {}

#[derive(Clone)]
pub(crate) struct ArcSlm(Arc<MemoryNamespace>);

impl ArcSlm {
    pub(crate) fn new(cfg: &str) -> anyhow::Result<Self> {
        Ok(ArcSlm(Arc::new(MemoryNamespace::new(cfg)?)))
    }
}

impl SubsystemLocalMemory for ArcSlm {
    #[tracing::instrument(skip(self))]
    async fn fill(self, pos: u64, len: u32) -> CompletionStatus {
        debug!("Fill");
        if !self.0.pos_sane(pos, len) {
            return CompletionStatus::new_simple(NvmeGenericStatus::LbaOutOfRange);
        }
        if len >= self.0.config.inval_threshold as u32 {
            debug!("Attempting to madvise");

            // SAFETY: Is upheld by host.
            let rc = unsafe { self.0.try_invaladate_unaligned(pos, len) };

            if rc.is_ok() {
                return CompletionStatus::success();
            }
        }

        // SAFETY: It is the hosts job to maintain data safety
        unsafe { self.0.set_zero(pos as usize, len as usize) };
        CompletionStatus::success()
    }

    #[tracing::instrument(skip(self))]
    async fn read(self, pos: u64, len: u32) -> (CompletionStatus, Box<[u8]>) {
        debug!("Read");

        if !self.0.pos_sane(pos, len) {
            return (
                CompletionStatus::new_simple(NvmeGenericStatus::LbaOutOfRange),
                Box::from([]),
            );
        }
        (
            CompletionStatus::success(),
            // SAFETY: It is the hosts job to maintain data safety
            Box::from(&self.0.mmap[pos as usize..pos as usize + len as usize]),
        )
    }

    #[tracing::instrument(skip(self, data))]
    async fn write(self, pos: u64, len: u32, data: Vec<Box<[u8]>>) -> CompletionStatus {
        debug!("Write");
        if data.iter().map(|b| b.len()).sum::<usize>() < len as usize {
            return CompletionStatus::new_simple(NvmeGenericStatus::DataSglLengthInvalid);
        }
        if !self.0.pos_sane(pos, len) {
            return CompletionStatus::new_simple(NvmeGenericStatus::LbaOutOfRange);
        }

        let mut offset = pos as usize;
        let mut remain = len as usize;
        for i in data {
            let len = i.len().min(remain);
            trace!("Writing {len} bytes at {offset}");
            // SAFETY: It is the hosts job to maintain data safety
            // self.0.pos_sane() ensures that the data cannot overflow the allocated memory
            unsafe { self.0.pointer.byte_add(offset).copy_from(i.as_ptr(), len) };
            offset += len;
            remain -= len;
            if remain == 0 {
                break;
            }
        }

        CompletionStatus::success()
    }

    fn identify(&self) -> NvmIdentifyNs {
        NvmIdentifyNs::new(0, 0, 0, NsFeatures::empty(), 0)
    }

    fn cmd_specific_identify_ns(&self) -> SlmIdentifyNs {
        SlmIdentifyNs::new(self.0.config.size)
    }

    fn get_descriptors(&self) -> Vec<NsDescriptor> {
        vec![NsDescriptor::CommandSetId(CommandSet::SubsystemMemory)]
    }
    fn get_fd(&self) -> i32 {
        self.0.file.as_raw_fd()
    }
}

impl IoCommandEngine for ArcSlm {
    fn run_cmd(
        &self,
        sqe: SubmissionQueueEntry,
        data: Vec<Box<[u8]>>,
    ) -> holo_common::command::BoxedCommand<'_> {
        async move {
            let Ok(opcode) = Opcode::try_read_from_bytes(&[sqe.header.command_opcode]) else {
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

            let offset = sqe.dword_10[0] as u64 | ((sqe.dword_10[1] as u64) << 32);
            let len = sqe.dword_10[2];

            // Guarantee that args are aligned to dword
            if (offset as u32 | len) & (4 - 1) != 0 {
                return async move {
                    (
                        CompletionQueueEntry::new_no_head(
                            sqe.header.command_id,
                            CompletionStatus::new_simple(NvmeGenericStatus::InvalidFieldInCommand),
                            0u64,
                        ),
                        vec![],
                    )
                }
                .boxed();
            }

            match opcode {
                Opcode::Copy => {
                    return async move {
                        (
                            CompletionQueueEntry::new_no_head(
                                sqe.header.command_id,
                                CompletionStatus::new_simple(
                                    NvmeGenericStatus::InvalidCommandOpcode,
                                ),
                                0u64,
                            ),
                            vec![vec![].into_boxed_slice()],
                        )
                    }
                    .boxed();
                }
                Opcode::Read => self
                    .clone()
                    .read(offset, len)
                    .map(move |(sts, d)| {
                        (
                            CompletionQueueEntry::new_no_head(sqe.header.command_id, sts, 0u64),
                            vec![d],
                        )
                    })
                    .boxed(),
                Opcode::Fill => self
                    .clone()
                    .fill(offset, len)
                    .map(move |sts| {
                        (
                            CompletionQueueEntry::new_no_head(sqe.header.command_id, sts, 0u64),
                            vec![],
                        )
                    })
                    .boxed(),
                Opcode::Write => self
                    .clone()
                    .write(offset, len, data)
                    .map(move |sts| {
                        (
                            CompletionQueueEntry::new_no_head(sqe.header.command_id, sts, 0u64),
                            vec![],
                        )
                    })
                    .boxed(),
            }
        }
        .boxed()
    }

    fn identify_ns(&self, args: IdentifyArgs) -> BoxFuture<'_, (CompletionStatus, Box<[u8]>)> {
        async move {
            let mut out_data = Vec::with_capacity(0x1000);
            match args.cns {
                IdentifyPage::Namespace => out_data.extend(self.identify().as_bytes()),
                IdentifyPage::NamespaceDescriptorList => {
                    for i in self.get_descriptors() {
                        i.push_vec(&mut out_data);
                    }
                }
                IdentifyPage::IoCommandIdentifyNamespace => {
                    out_data.extend(self.cmd_specific_identify_ns().as_bytes())
                }
                IdentifyPage::IoCommandIdentifyController => {
                    out_data.extend(self.cmd_set_controller_struct().as_bytes())
                }
                _ => {
                    warn!(
                        "Invalid identify page for {}",
                        std::any::type_name::<IdentifyPage>()
                    );
                    return (
                        CompletionStatus::new_simple(NvmeGenericStatus::InvalidFieldInCommand),
                        vec![].into_boxed_slice(),
                    );
                }
            }
            (CompletionStatus::success(), out_data.into_boxed_slice())
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn ns_read() {
        let ns = ArcSlm(Arc::new(MemoryNamespace::new("size = '64Ki'").unwrap()));
        let (sts, data) = ns
            .clone()
            .read(0, (byte_unit::Byte::KIBIBYTE.as_u64() * 64) as u32)
            .await;
        assert_eq!(sts, CompletionStatus::success());
        assert!(data.iter().find(|e| **e != 0).is_none());
    }

    #[tokio::test]
    async fn ns_read_oob() {
        let ns = ArcSlm(Arc::new(MemoryNamespace::new("size = '64Ki'").unwrap()));
        let (sts, data) = ns
            .clone()
            .read(4, (byte_unit::Byte::KIBIBYTE.as_u64() * 64) as u32)
            .await;
        assert_ne!(sts, CompletionStatus::success());
        assert!(data.iter().find(|e| **e != 0).is_none());
    }

    #[tokio::test]
    async fn ns_write() {
        let ns = ArcSlm(Arc::new(MemoryNamespace::new("size = '64Ki'").unwrap()));
        let sts = ns
            .clone()
            .write(0, 0x1000, vec![vec![1u8; 0x1000].into_boxed_slice()])
            .await;
        assert_eq!(sts, CompletionStatus::success());

        let (sts, data) = ns.clone().read(0, 0x1004).await;
        assert_eq!(sts, CompletionStatus::success());
        assert!(data[..0x1000].iter().find(|e| **e != 1).is_none());
        assert!(data[0x1000..].iter().find(|e| **e != 0).is_none());

        let sts = ns
            .clone()
            .write(0xffc, 8, vec![vec![2; 8].into_boxed_slice()])
            .await;
        assert_eq!(sts, CompletionStatus::success());

        let (sts, data) = ns.clone().read(0, 0x1004).await;
        assert_eq!(sts, CompletionStatus::success());
        assert!(data[..0xffc].iter().find(|e| **e != 1).is_none());
        assert!(data[0xffc..0x1004].iter().find(|e| **e != 2).is_none());

        let (sts, data) = ns
            .clone()
            .read(0, (byte_unit::Byte::KIBIBYTE.as_u64() * 64) as u32)
            .await;
        assert_eq!(sts, CompletionStatus::success());
        assert!(data[..0xffc].iter().find(|e| **e != 1).is_none());
        assert!(data[0xffc..0x1004].iter().find(|e| **e != 2).is_none());
        assert!(data[0x1004..].iter().find(|e| **e != 0).is_none());

        let sts = ns
            .clone()
            .write(
                0,
                (byte_unit::Byte::KIBIBYTE.as_u64() * 64) as u32,
                vec![
                    vec![3u8; 0xffc].into_boxed_slice(),
                    vec![4; 0x8].into_boxed_slice(),
                    vec![5; (byte_unit::Byte::KIBIBYTE.as_u64() as usize * 63) - 4]
                        .into_boxed_slice(),
                ],
            )
            .await;
        assert_eq!(sts, CompletionStatus::success());

        let (sts, data) = ns
            .clone()
            .read(0, (byte_unit::Byte::KIBIBYTE.as_u64() * 64) as u32)
            .await;
        assert_eq!(sts, CompletionStatus::success());

        let mut last = 0xff;
        for (i, b) in data.iter().enumerate() {
            if *b != last {
                println!("{i}: Byte changed to {b}");
                last = *b;
            }
        }

        assert!(data[..0xffc].iter().find(|e| **e != 3).is_none());
        assert!(data[0xffc..0x1004].iter().find(|e| **e != 4).is_none());
        assert!(data[0x1004..].iter().find(|e| **e != 5).is_none());
    }

    #[tokio::test]
    async fn ns_fill() {
        let ns = ArcSlm(Arc::new(
            MemoryNamespace::new("size = '64Ki'\ninval_threshold = '4Ki'").unwrap(),
        ));
        assert_eq!(
            ns.clone()
                .write(0, 64 * 1024, vec![vec![0xff; 64 * 1024].into_boxed_slice()])
                .await,
            CompletionStatus::success()
        );

        ns.clone().fill(0, 32).await;
        let (sts, data) = ns.clone().read(0, 64).await;
        assert_eq!(sts, CompletionStatus::success());
        assert!(data[..32].iter().find(|e| **e != 0).is_none());
        assert!(data[32..].iter().find(|e| **e != 0xff).is_none());

        ns.clone().fill(0, 32).await;
        let (sts, data) = ns.clone().read(0, 0x1000).await;
        assert_eq!(sts, CompletionStatus::success());
        assert!(data[..32].iter().find(|e| **e != 0).is_none());
        assert!(data[32..].iter().find(|e| **e != 0xff).is_none());

        assert_eq!(
            ns.clone().fill(0x1000, 0x1000).await,
            CompletionStatus::success()
        );
        let (sts, data) = ns.clone().read(0, 0x3000).await;
        assert_eq!(sts, CompletionStatus::success());
        assert!(data[..32].iter().find(|e| **e != 0).is_none());
        assert!(data[32..0x1000].iter().find(|e| **e != 0xff).is_none());
        assert!(data[0x1000..0x2000].iter().find(|e| **e != 0x0).is_none());
        assert!(data[0x2000..].iter().find(|e| **e != 0xff).is_none());
    }

    #[tokio::test]
    async fn invalidate() {
        let ns = ArcSlm(Arc::new(
            MemoryNamespace::new("size = '64Ki'\ninval_threshold = '4Ki'").unwrap(),
        ));
        let sts = ns
            .clone()
            .write(0, 64 * 1024, vec![vec![0xff; 64 * 1024].into_boxed_slice()])
            .await;
        assert_eq!(sts, CompletionStatus::success());

        unsafe { ns.0.try_invaladate_unaligned(0, 4096) }.unwrap();
        let (sts, data) = ns.clone().read(0, 0x2000).await;
        assert_eq!(sts, CompletionStatus::success());
        assert!(data[..0x1000].iter().find(|e| **e != 0).is_none());
        assert!(data[0x1000..].iter().find(|e| **e != 0xff).is_none());

        // Invalid: The invalidate len is zero.
        unsafe { ns.0.try_invaladate_unaligned(0x1010, 0xff0).unwrap_err() };
    }
}

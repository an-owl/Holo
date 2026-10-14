use holo_common::command::CompletionStatus;
use std::num::{NonZeroU8, NonZeroU32, NonZeroU64};
use zerocopy::TryFromBytes;

pub const SLM_VERSION: u32 = (1 << 16) | (1 << 8);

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
    ) -> impl Future<Output = (CompletionStatus, Vec<Box<[u8]>>)> + Send + 'static;

    /// Write `len` bytes beginning at `pos`.
    fn write(
        self,
        pos: u64,
        len: u32,
        data: Vec<Box<[u8]>>,
    ) -> impl Future<Output = CompletionStatus> + Send + 'static;

    fn identify(&self) -> SlmIdentifyNs;

    /// This fn is in the code path for handling [IdentifyPage::IoCommandIdentifyNamespace]
    /// when CSI is set to [crate::nvm::command::CommandSet::NvmIo] and NSID is set to this namespace.
    fn cmd_set_id_ns(&self) -> SlmCommandSetIdentifyNs {
        SlmCommandSetIdentifyNs::new()
    }

    /// Returns the namespace descriptors for the namespace.
    ///
    /// This is required to return at least one descriptor.
    // This uses Vec which isn't really ideal, but this is not called frequently anyway
    fn get_descriptors(&self) -> Vec<NsDescriptor>;

    fn get_fd(&self) -> i32;
}

#[derive(IntoBytes)]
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

#[derive(Copy, Clone, IntoBytes)]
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

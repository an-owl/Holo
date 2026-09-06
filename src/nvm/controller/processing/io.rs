use crate::nvm::command::{
    CompletionQueueEntry, NoHeadPtr, NvmeGenericStatus, SubmissionQueueEntry,
};
use bitfield::{bitfield_bitrange, bitfield_fields};
use bitflags::bitflags;
use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use holo_nvme::nvm::command::CompletionStatus;
use std::num::{NonZeroU8, NonZeroU16};
use std::sync::Arc;
use tracing::{error, info, instrument, trace};
use zerocopy::{Immutable, IntoBytes, TryFromBytes, Unaligned};

static LBA_FORMATS: [LbaFormat; 64] = {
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
pub use super::admin::IdentifyArgs;
use crate::nvm::controller::processing::admin::identify::IdentifyPage;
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

    fn identify_ns(&self, args: IdentifyArgs) -> BoxFuture<(CompletionStatus, Box<[u8]>)>;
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

    fn identify(&self) -> impl Future<Output = NvmIdentifyNs> + Send;

    /// Returns the namespace descriptors for the namespace.
    ///
    /// This is required to return at least one descriptor.
    // This uses Vec which isn't really ideal, but this is not called frequently anyway
    fn get_descriptors(
        &self,
    ) -> impl Future<Output = Vec<super::admin::identify::NsDescriptor>> + Send;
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

    #[instrument(skip(self))]
    fn identify_ns(&self, args: IdentifyArgs) -> BoxFuture<'_, (CompletionStatus, Box<[u8]>)> {
        use IntoBytes as _;
        async move {
            let mut v = Vec::with_capacity(4096);
            match args.cns {
                IdentifyPage::Namespace => {
                    v.extend_from_slice(self.identify().await.as_bytes());
                }

                IdentifyPage::NamespaceDescriptorList => {
                    let descriptors = self.get_descriptors().await;
                    for d in descriptors {
                        trace!("Writing {d:?} into buffer");
                        d.push_vec(&mut v);
                    }
                    trace!("Completing with {} bytes", v.len());
                }
                IdentifyPage::IoCommandIdentifyNsStruct => {
                    self.identify().await;
                }
                e => {
                    error!("{e:?} not implemented");
                    todo!()
                }
            }
            v.resize(4096, 0);
            (CompletionStatus::success(), v.into_boxed_slice())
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

#[repr(C, packed)]
#[derive(IntoBytes, Immutable, Unaligned)]
pub struct NvmIdentifyNs {
    /// Maximum LBA number.
    size: u64,
    /// Number of blocks that can be allocated to this namespace.
    ///
    /// Does not include spare LBAs
    ///
    /// This field must be less than or equal to [Self::size].
    ///
    /// If [`NsFeatures::THIN_PROVISIONING`] in the [Self::features] field
    /// is not set then this field must be equal to [Self::size].
    capacity: u64,
    /// Indicates the number of blocks *currently* allocated to this namespace.
    ///
    /// This field must be less than or equal to the [Self::capacity] field.
    ///
    /// If [`NsFeatures::THIN_PROVISIONING`] in the [Self::features] field is clear then this
    /// **may** always report the same value as [Self::size].
    utilisation: u64,
    features: NsFeatures,
    // todo: Document
    number_of_lba_formats: u8,
    formatted_lba_size: FormattedSize,
    metadata_capabilities: MetadataCapabilities,
    e2edata_protection_capabilities: E2EDataProtectionCapabilities,
    e2e_settings: E2ESettings,
    ns_multi_path_sharing: u8,
    reservation_capabilities: u8,
    format_progress: u8,
    dealloc_block_features: DeallocBlockFeatures,
    ns_atomic_write_normal: Option<NonZeroU16>,
    ns_atomic_write_power_fail: Option<NonZeroU16>,
    ns_atomic_cmp_and_write_unit: Option<NonZeroU16>,
    ns_atomic_boundary_size_normal: Option<NonZeroU16>,
    ns_atomic_atomic_boundary_offset: Option<NonZeroU16>,
    ns_atomic_boundary_size_power_fail: Option<NonZeroU16>,
    ns_optimal_io_boundary: Option<NonZeroU16>,
    nvm_capacity: u128, // I think this is in bytes, but the definition doesn't define a granularity
    preferred_write_granularity: u16,
    preferred_write_alignment: u16,
    preferred_dealloc_granularity: u16,
    preferred_dealloc_alignment: u16,
    optimal_write_size: u16,
    max_single_source_range_len: u16,
    max_copy_len: u32,
    max_copy_source_len: u8,
    per_key_io_status: PerKeyIoStatus,
    num_unique_lba_formats: u8,
    _reserved0: u8,
    key_per_io_data_access_alignment_and_granularity: u32,
    _reserved1: [u8; 3],
    ana_group_id: u32,
    _reserved2: [u8; 3],
    ns_attrs: u8,
    nvm_set_id: u16,
    endurance_group_id: u16,
    ns_globally_unique_id: u128,
    ieee_euid: u64,
    lba_format: [LbaFormat; 64],
}

impl NvmIdentifyNs {
    /// Constructs a new identify namespace structure.
    ///
    /// # Panics
    ///
    /// - The expression `size >= cap >= util` must be true.
    /// - Format index must be less than 64.
    /// - If `size != cap` then [NsFeatures::THIN_PROVISIONING] must be set.
    const fn new(size: u64, cap: u64, util: u64, features: NsFeatures, format_index: u8) -> Self {
        assert!(size >= cap);
        assert!(cap >= util);
        assert!(
            (size != cap) == features.contains(NsFeatures::THIN_PROVISIONING),
            "If `size` != `cap` then THIN_PROVISIONING but be set"
        );

        Self {
            size,
            capacity: cap,
            utilisation: util,
            features,
            number_of_lba_formats: 0,
            formatted_lba_size: FormattedSize::new(format_index, false),
            metadata_capabilities: MetadataCapabilities::empty(),
            e2edata_protection_capabilities: E2EDataProtectionCapabilities::empty(),
            e2e_settings: E2ESettings::new(0, false),
            ns_multi_path_sharing: 0,
            reservation_capabilities: 0,
            format_progress: 0,
            dealloc_block_features: DeallocBlockFeatures::empty(),
            ns_atomic_write_normal: None,
            ns_atomic_write_power_fail: None,
            ns_atomic_cmp_and_write_unit: None,
            ns_atomic_boundary_size_normal: None,
            ns_atomic_atomic_boundary_offset: None,
            ns_atomic_boundary_size_power_fail: None,
            ns_optimal_io_boundary: None,
            nvm_capacity: 0,
            preferred_write_granularity: 0,
            preferred_write_alignment: 0,
            preferred_dealloc_granularity: 0,
            preferred_dealloc_alignment: 0,
            optimal_write_size: 0,
            max_single_source_range_len: 0,
            max_copy_len: 0,
            max_copy_source_len: 0,
            per_key_io_status: PerKeyIoStatus::empty(),
            num_unique_lba_formats: 0,
            _reserved0: 0,
            key_per_io_data_access_alignment_and_granularity: 0,
            _reserved1: [0; _],
            ana_group_id: 0,
            _reserved2: [0; _],
            ns_attrs: 0,
            nvm_set_id: 0,
            endurance_group_id: 0,
            ns_globally_unique_id: 0,
            ieee_euid: 0,
            lba_format: LBA_FORMATS,
        }
    }
}

#[derive(IntoBytes, Immutable, Copy, Clone, Debug)]
pub struct NsFeatures(u8);

bitflags::bitflags! {
    impl NsFeatures: u8 {
        /// Indicates that the namespace supports LBA's greater than the number of blocks allocated
        /// to the namespace.
        ///
        /// See [NvmIdentifyNs::capacity] & [NvmIdentifyNs::utilisation]
        const THIN_PROVISIONING = 1 << 0;
        /// When set the host should use atomic boundaries defined by the namespace not the controller.
        const NAMESPACE_SUPPORTED_ATOMIC_BOUNDARY = 1 << 1;
        /// Indicates the controller supports deallocated or unwritten block errors
        ///
        // todo: more info in section 3.3.3.2.1
        const DEALLOCATED_ERROR = 1 << 2;
        // I have no idea what this does.
        const UID_REUSE = 1 << 3;
        /// Indicates support for multiple atomicity write modes.
        const MULTIPLE_ATOMICY_MODE = 1 << 6;
        // IDK, something to do with optional write performance field that I skipped
        const OPTIONAL_READ_PERFORMANCE = 1 << 7;
    }
}

#[derive(Debug, Copy, Clone, IntoBytes, Immutable)]
pub struct FormattedSize(u8);

impl FormattedSize {
    /// Constructs a new instance of `Self`.
    ///
    /// - `format` indicates the format type that is used.
    /// - `meta_as_extension` indicates that metadata is transferred as an extenstion to LBA data,
    /// and that it cannot be sent using the medata pointer. This is not applicable when metadata
    /// is not transferred.
    ///
    // This definition seems to conflict with MetadataCapabilities
    ///
    /// # Panics
    ///
    /// This fn will panic if `format > 64`
    pub const fn new(format: u8, meta_as_extension: bool) -> Self {
        Self(0)
            .metadata_as_extended_lba(meta_as_extension)
            .set_format_lower(format)
            .set_format_upper(format)
    }

    const fn set_format_upper(self, format_index: u8) -> Self {
        assert!(format_index <= 64);
        let raw = self.0 & !(((1 << 2) - 1) << 5); // clear bits 5|6
        Self(((format_index >> 4) << 6) | raw) // set bits
    }

    const fn set_format_lower(self, format_index: u8) -> Self {
        assert!(format_index <= 64);
        let raw = self.0 & 0xf; // clear lower nibble
        Self((format_index & 0xf) | raw)
    }

    const fn metadata_as_extended_lba(self, v: bool) -> Self {
        let raw = self.0 & !(1 << 4);
        Self(raw | ((v as u8) << 4))
    }
}

#[derive(Debug, Copy, Clone, IntoBytes, Immutable)]
struct MetadataCapabilities(u8);

bitflags! {
    impl MetadataCapabilities: u8 {
        const METADATA_AS_EXTENDED_LBA = 1 << 0;
        const METADATA_AS_SEPERATE_BUFFER = 1 << 1;
    }
}

/// Indicates protection capabilities.
#[derive(Debug, Copy, Clone, IntoBytes, Immutable)]
struct E2EDataProtectionCapabilities(u8);

bitflags! {
    impl E2EDataProtectionCapabilities: u8 {
        const PROTECTION_INFO_TYPE_1_SUPPORTED = 1 << 0;
        const PROTECTION_INFO_TYPE_2_SUPPORTED = 1 << 1;
        const PROTECTION_INFO_TYPE_3_SUPPORTED = 1 << 2;
        const PROTECTION_INFO_FIRST = 1 << 3;
        const PROTECTION_INFO_LAST = 1 << 4;
    }
}

#[derive(Debug, Copy, Clone, IntoBytes, Immutable)]
struct E2ESettings(u8);

impl E2ESettings {
    /// Returns `Self`.
    ///
    /// - `typ` indicates the protection information type. `0` indicates that protection information is not enabled.
    /// - `protect_first` indicates whether the protection information is in the first bytes.
    /// When set to `false` indicates that protection information is in the last bytes.
    /// This value is ignored when protection information is disabled.
    const fn new(typ: u8, protect_first: bool) -> Self {
        assert!(typ < 4);

        Self(typ & ((protect_first as u8) << 3))
    }
}

#[derive(Debug, Copy, Clone, IntoBytes, Immutable)]
struct DeallocBlockFeatures(u8);

bitflags! {
    impl DeallocBlockFeatures: u8 {
        /// Indicates support for the "deallocate" bit in the [NvmCmd::WriteZeroes] command.
        const WRITE_ZEROS_DEALLOCATION_SUPPPORT = 1 << 3;
        // IDK
        const GUARD_DEALLOC_STATUS = 1 << 4;
    }
}

impl DeallocBlockFeatures {
    const fn set_dealloc_read_behaviour(self, behaviour: DeallocationReadBehaviour) -> Self {
        let t = self.0 | !((1 << 3) - 1);
        Self(t | behaviour as u8)
    }
}

#[repr(u8)]
#[derive(Debug, Copy, Clone, IntoBytes, Immutable)]
enum DeallocationReadBehaviour {
    NotReported = 0,
    AllZero = 1,
    AllOne = 2,
}

#[derive(Debug, Copy, Clone, IntoBytes, Immutable)]
struct PerKeyIoStatus(u8);

bitflags! {
    impl PerKeyIoStatus: u8 {
        const ENABLED = 1 << 0;
        const SUPPORTED = 1 << 1;
    }
}

#[derive(Debug, Copy, Clone, IntoBytes, Immutable)]
#[repr(C)]
struct LbaFormat {
    /// Metadata block size in bytes.
    meta_size: u16,
    /// LBA size as (2^N). Values below 9 are not allowed.
    ///
    /// None indicates this format is invalid.
    lba_size: Option<NonZeroU8>,
    performance: RelativePerformance,
}

#[repr(u8)]
#[derive(Debug, Copy, Clone, IntoBytes, Immutable)]
enum RelativePerformance {
    Best,
    Better,
    Good,
    Degraded,
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn nvm_id_size() {
        assert_eq!(size_of::<NvmIdentifyNs>(), 383);
    }
}

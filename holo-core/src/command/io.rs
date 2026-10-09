use bitfield::{bitfield_bitrange, bitfield_fields};
use bitflags::bitflags;
use holo_common::command::{CompletionStatus, SubmissionQueueEntry};
use std::num::{NonZeroU8, NonZeroU16, NonZeroU32, NonZeroU64};
use zerocopy::{Immutable, IntoBytes, TryFromBytes, Unaligned};

pub const NVM_IO_VERSION: u32 = 0x00010200;

pub mod kv;

#[derive(Clone, Copy, Debug, TryFromBytes, Immutable)]
#[repr(u8)]
pub enum NvmCmd {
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
    ///
    /// The NVMe specification passes the len as a zero-based [`u16`],
    /// the [IoCommandEngine] must increments this value by one.
    /// The len will never be greater than `0x10000` and will never be `0`
    fn read(
        &self,
        offset: u64,
        len: u32,
        profile: NvmIoArgs,
    ) -> impl Future<
        Output = impl Future<Output = (CompletionStatus, Vec<Box<[u8]>>)> + Send + 'static,
    > + Send;

    /// Writes `data` as a contiguous buffer to `offset` for `len * lba_size` bytes.
    ///
    /// If `profile.fua` is set then the data should not be cached and if the namespace is
    /// associated with a file then the file should be flushed after the write operation is completed.
    ///
    /// The NVMe specification passes the len as a zero-based [`u16`],
    /// the [IoCommandEngine] must increments this value by one.
    /// The len will never be greater than `0x10000` and will never be `0`
    fn write(
        &self,
        offset: u64,
        len: u32,
        data: Vec<Box<[u8]>>,
        profile: NvmIoArgs,
    ) -> impl Future<Output = impl Future<Output = CompletionStatus> + Send + 'static> + Send;

    fn identify(&self) -> impl Future<Output = NvmIdentifyNs> + Send;

    /// This fn is in the code path for handling [IdentifyPage::IoCommandIdentifyNamespace]
    /// when CSI is set to [crate::nvm::command::CommandSet::NvmIo] and NSID is set to this namespace.
    fn cmd_set_id_ns(&self) -> IoIdentifyNs {
        IoIdentifyNs::new()
    }

    fn cmd_set_ns_struct(&self) -> IoCmdIdentifyNsDataStruct;

    /// Returns the namespace descriptors for the namespace.
    ///
    /// This is required to return at least one descriptor.
    // This uses Vec which isn't really ideal, but this is not called frequently anyway
    fn get_descriptors(
        &self,
    ) -> impl Future<Output = Vec<crate::command::admin::identify::NsDescriptor>> + Send;
}

#[macro_export]
macro_rules! impl_io_cmd_engine {
    ($typ:ty as NvmIoNamespace) => {

        impl $crate::processing::io::IoCommandEngine for $typ
        where
            $typ: $crate::command::io::NvmIoNamespace,
        {
            fn run_cmd<'a>(
                &'a self,
                sqe: ::holo_common::command::SubmissionQueueEntry,
                data: ::std::vec::Vec<::std::boxed::Box<[u8]>>,
            ) -> ::futures_util::future::BoxFuture<'a, ::futures_util::future::BoxFuture<'static, (::holo_common::command::CompletionQueueEntry<::holo_common::command::NoHeadPtr>, ::std::vec::Vec<::std::boxed::Box<[u8]>>)>> {
                let span = ::tracing::span!(::tracing::Level::INFO, "IoCommandEngine::identify_ns", nsid = ?sqe.nsid);
                ::futures_util::FutureExt::boxed(
                    ::tracing::Instrument::instrument(
                        async move {
                            let Ok(opcode): ::std::result::Result::<$crate::command::io::NvmCmd, _> = ::zerocopy::try_transmute!(sqe.header.command_opcode)
                            else {
                                ::tracing::error!(
                                    "Io command has invalid opcode {:#X}",
                                    sqe.header.command_opcode
                                );
                                return futures_util::FutureExt::boxed(async move {
                                    (
                                        ::holo_common::command::CompletionQueueEntry::new_no_head(
                                            sqe.header.command_id,
                                            ::holo_common::command::CompletionStatus::new_simple(::holo_common::command::NvmeGenericStatus::InvalidCommandOpcode),
                                            0u64,
                                        ),
                                        ::std::vec![],
                                    )
                                });
                            };

                            ::tracing::info!("Attempting to {:?} - NS {:x?}", opcode, sqe.nsid);
                            match opcode {
                                $crate::command::io::NvmCmd::Flush => {
                                    let f = $crate::command::io::NvmIoNamespace::flush(self).await;
                                    ::futures_util::FutureExt::boxed(::futures_util::FutureExt::map(f, move |s| {
                                        (
                                            ::holo_common::command::CompletionQueueEntry::new_no_head(sqe.header.command_id, s, 0u64),
                                            ::std::vec![],
                                        )
                                    }))
                                }

                                $crate::command::io::NvmCmd::Read => {
                                    let args = $crate::command::io::NvmIoArgs::from_sqe(&sqe);
                                    let (pos, len) = $crate::command::io::NvmIoArgs::geom(&sqe);

                                    let f = $crate::command::io::NvmIoNamespace::read(self, pos, len, args).await;
                                    ::futures_util::FutureExt::boxed( ::futures_util::FutureExt::map(f, move |(s, d)| {
                                        (
                                            ::holo_common::command::CompletionQueueEntry::new_no_head(sqe.header.command_id, s, 0u64),
                                            d,
                                        )
                                    }))
                                }

                                $crate::command::io::NvmCmd::Write => {
                                    let args = $crate::command::io::NvmIoArgs::from_sqe(&sqe);
                                    let (pos, len) = $crate::command::io::NvmIoArgs::geom(&sqe);

                                    let f = $crate::command::io::NvmIoNamespace::write(self, pos, len, data, args).await;
                                    ::futures_util::FutureExt::boxed( ::futures_util::FutureExt::map(f, move |s| {
                                        (
                                            ::holo_common::command::CompletionQueueEntry::new_no_head(sqe.header.command_id, s, 0),
                                            ::std::vec![],
                                        )
                                    }))
                                }

                                _ => ::futures_util::FutureExt::boxed(async move {
                                    (
                                        ::holo_common::command::CompletionQueueEntry::new_no_head(
                                            sqe.header.command_id,
                                            ::holo_common::command::CompletionStatus::new_simple(::holo_common::command::NvmeGenericStatus::InvalidCommandOpcode),
                                            0u64,
                                        ),
                                        vec![],
                                    )
                                }),
                            }
                        },
                        span
                    )
                )
            }

            fn identify_ns(&self, args: $crate::command::admin::identify::IdentifyArgs) -> ::futures_util::future::BoxFuture<'_, (CompletionStatus, Box<[u8]>)> {
                let span = ::tracing::span!(::tracing::Level::INFO, "IoCommandEngine::identify_ns");
                ::futures_util::FutureExt::boxed(
                    ::tracing::Instrument::instrument(
                        async move {
                            let mut v = ::std::vec::Vec::with_capacity(4096);
                            match args.cns {
                                $crate::command::admin::identify::IdentifyPage::Namespace => v.extend_from_slice(::zerocopy::IntoBytes::as_bytes(&$crate::command::io::NvmIoNamespace::identify(self).await)),

                                $crate::command::admin::identify::IdentifyPage::NamespaceDescriptorList => {
                                    let descriptors = $crate::command::io::NvmIoNamespace::get_descriptors(self).await;
                                    for d in descriptors {
                                        ::tracing::trace!("Writing {d:?} into buffer");
                                        d.push_vec(&mut v);
                                    }
                                    ::tracing::trace!("Completing with {} bytes", v.len());
                                }
                                $crate::command::admin::identify::IdentifyPage::IoCommandIdentifyNamespace => {
                                    if args.command_set_id == ::holo_common::command::CommandSet::NvmIo as u8 {
                                        v.extend_from_slice(::zerocopy::IntoBytes::as_bytes(&$crate::command::io::NvmIoNamespace::cmd_set_id_ns(self)));
                                    } else {
                                        return (
                                            ::holo_common::command::CompletionStatus::new_simple(::holo_common::command::NvmeGenericStatus::InvalidFieldInCommand),
                                            ::std::vec![].into_boxed_slice(),
                                        );
                                    }
                                }
                                $crate::command::admin::identify::IdentifyPage::IoCommandIdentifyNsStruct => {
                                    v.extend_from_slice(::zerocopy::IntoBytes::as_bytes(&$crate::command::io::NvmIoNamespace::cmd_set_ns_struct(self)))
                                }
                                e => {
                                    ::tracing::error!("{e:?} not implemented");
                                    todo!()
                                }
                            }
                            v.resize(4096, 0);
                            (::holo_common::command::CompletionStatus::success(), v.into_boxed_slice())
                        },
                        span
                    )
                )
            }
        }
    };
    ($typ:ty as KeyValueNamespace) => {
        impl $crate::processing::io::IoCommandEngine for $typ
        where
            $typ: $crate::command::io::kv::KeyValueNamespace,
        {
            fn run_cmd<'a>(&'a self, sqe: ::holo_common::command::SubmissionQueueEntry, data: ::std::vec::Vec<::std::boxed::Box<[u8]>>) -> ::futures_util::future::BoxFuture<'a, ::futures_util::future::BoxFuture<'static, (::holo_common::command::CompletionQueueEntry<::holo_common::command::NoHeadPtr>, ::std::vec::Vec<::std::boxed::Box<[u8]>>)>> {
                let span = ::tracing::span!(::tracing::Level::INFO, "IoCommandEngine::run_cmd", nsid = ?sqe.nsid);
                ::futures_util::FutureExt::boxed(
                    ::tracing::Instrument::instrument(async move {
                        let Ok(opcode): ::std::result::Result<$crate::command::io::kv::Opcode, _> = ::zerocopy::TryFromBytes::try_read_from_bytes(&[sqe.header.command_opcode]) else {
                            return ::futures_util::FutureExt::boxed(async move {
                                (
                                    ::holo_common::command::CompletionQueueEntry::new_no_head(sqe.header.command_id, ::holo_common::command::CompletionStatus::new_simple(::holo_common::command::NvmeGenericStatus::InvalidCommandOpcode), 0),
                                    vec![]
                                )
                            })
                        };
                        ::tracing::debug!("{:?}", opcode);
                        let key = match $crate::command::io::kv::Key::new(&sqe) {
                            Ok(key) => key,
                            Err(e) => return ::futures_util::FutureExt::boxed(async move {
                                (
                                    ::holo_common::command::CompletionQueueEntry::new_no_head(sqe.header.command_id, ::holo_common::command::CompletionStatus::new_simple(e), 0),
                                    ::std::vec![]
                                )
                            })
                        };
                        let host_buffer_len = sqe.dword_10[0];
                        match opcode {
                            $crate::command::io::kv::Opcode::Flush => {
                                $crate::impl_io_cmd_engine!(@internal_insert_data $crate::command::io::kv::KeyValueNamespace::flush(self).await, sqe)
                            }
                            $crate::command::io::kv::Opcode::Store => {
                                let store_opts = $crate::command::io::kv::StoreOption::from_bits_retain((sqe.dword_10[1] >> 8) as u8);
                                if ::bitflags::Flags::contains_unknown_bits(&store_opts) {
                                    ::tracing::warn!(options = ?store_opts, "Unknown bits in command options")
                                }
                                $crate::impl_io_cmd_engine!(@internal_insert_data $crate::command::io::kv::KeyValueNamespace::store(self, key, data, store_opts).await, sqe)
                            }
                            $crate::command::io::kv::Opcode::Retrieve => {
                                let retrieve_option = (sqe.dword_10[1] >> 8) as u8;
                                if retrieve_option > 1 {
                                    ::tracing::warn!("Unknown retrieve option {:#x}", retrieve_option);
                                }
                                ::futures_util::FutureExt::boxed(
                                    ::futures_util::FutureExt::map(
                                        $crate::command::io::kv::KeyValueNamespace::retrieve(self, key, host_buffer_len, retrieve_option != 0).await,
                                        move |(sts,data,payload)| {
                                            (::holo_common::command::CompletionQueueEntry::new_no_head(sqe.header.command_id, sts, payload), ::std::vec![data])
                                        }
                                    )
                                )
                            }
                            $crate::command::io::kv::Opcode::Delete => {
                                // Todo: We need to determine if EDNEK is enabled
                                $crate::impl_io_cmd_engine!(@internal_insert_data $crate::command::io::kv::KeyValueNamespace::delete(self, key).await, sqe)
                            }
                            $crate::command::io::kv::Opcode::Exist => {
                                $crate::impl_io_cmd_engine!(@internal_insert_data $crate::command::io::kv::KeyValueNamespace::exists(self, key).await, sqe)
                            }
                            $crate::command::io::kv::Opcode::List => {
                                $crate::impl_io_cmd_engine!(@internal_wrap $crate::command::io::kv::KeyValueNamespace::list(self, key, host_buffer_len).await, sqe)
                            }
                        }
                    }, span )
                )
            }

            fn identify_ns(&self, args: $crate::command::admin::identify::IdentifyArgs) -> ::futures_util::future::BoxFuture<'_, (CompletionStatus, Box<[u8]>)> {
                let span = ::tracing::span!(::tracing::Level::INFO, "IoCommandEngine::identify_ns");
                ::futures_util::FutureExt::boxed(
                    ::tracing::Instrument::instrument(
                        async move {
                            let mut v = ::std::vec::Vec::with_capacity(4096);
                            match args.cns {
                                $crate::command::admin::identify::IdentifyPage::Namespace => v.extend_from_slice(::zerocopy::IntoBytes::as_bytes(&$crate::command::io::kv::KeyValueNamespace::identify(self).await)),

                                $crate::command::admin::identify::IdentifyPage::NamespaceDescriptorList => {
                                    let descriptors = $crate::command::io::kv::KeyValueNamespace::get_descriptors(self).await;
                                    for d in descriptors {
                                        ::tracing::trace!("Writing {d:?} into buffer");
                                        d.push_vec(&mut v);
                                    }
                                    ::tracing::trace!("Completing with {} bytes", v.len());
                                }
                                $crate::command::admin::identify::IdentifyPage::IoCommandIdentifyNamespace => {
                                    if args.command_set_id == ::holo_common::command::CommandSet::NvmIo as u8 {
                                        v.extend_from_slice(::zerocopy::IntoBytes::as_bytes(&$crate::command::io::kv::KeyValueNamespace::cmd_set_id_ns(self)));
                                    } else {
                                        return (
                                            CompletionStatus::new_simple(::holo_common::command::NvmeGenericStatus::InvalidFieldInCommand),
                                            ::std::vec![].into_boxed_slice(),
                                        );
                                    }
                                }
                                $crate::command::admin::identify::IdentifyPage::IoCommandIdentifyNsStruct => {
                                    v.extend_from_slice(::zerocopy::IntoBytes::as_bytes(&$crate::command::io::kv::KeyValueNamespace::cmd_set_ns_struct(self)))
                                }
                                e => {
                                    ::tracing::error!("{e:?} not implemented");
                                    todo!()
                                }
                            }
                            v.resize(4096, 0);
                            (::holo_common::command::CompletionStatus::success(), v.into_boxed_slice())
                        },
                        span
                    )
                )
            }
        }
    };
    (@internal_wrap $func:expr, $sgl:ident) => {
        ::futures_util::FutureExt::boxed(::futures_util::FutureExt::map($func, move |(sts, data)| {
            (::holo_common::command::CompletionQueueEntry::new_no_head(
                $sgl.header.command_id,
                sts,
                0u64,
            ), data)
        }))
    };
    (@internal_insert_data $func:expr, $sgl:ident) => {
        ::futures_util::FutureExt::boxed(::futures_util::FutureExt::map($func, move |sts| {
            (
                ::holo_common::command::CompletionQueueEntry::new_no_head(
                    $sgl.header.command_id,
                    sts,
                    0u64,
                ),
                ::std::vec![]
            )
        }))
    };
}

#[derive(Debug, Clone, Copy, Default)]
pub struct NvmIoArgs {
    pub fua: bool,
}

impl NvmIoArgs {
    pub fn from_sqe(sqe: &SubmissionQueueEntry) -> Self {
        let dw12 = NvmIoDword12(sqe.dword_10[2]);

        NvmIoArgs {
            fua: dw12.forced_unit_access(),
        }
    }

    /// Fetches to operation position and length from the given [SubmissionQueueEntry]
    pub fn geom(sqe: &SubmissionQueueEntry) -> (u64, u32) {
        let len_raw = NvmIoDword12(sqe.dword_10[2]).lba_len() as u16;
        let len = len_raw as u32 + 1;
        let pos_raw = sqe.dword_10[..2].as_bytes().try_into().unwrap();
        let pos = u64::from_le_bytes(pos_raw);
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
    _reserved1: [u8; 4],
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
    pub const fn new(
        size: u64,
        cap: u64,
        util: u64,
        features: NsFeatures,
        format_index: u8,
    ) -> Self {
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
            number_of_lba_formats: 1,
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
            lba_format: crate::controller::processing::io::LBA_FORMATS,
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
#[expect(unused)]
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
    #[expect(unused)]
    const fn set_dealloc_read_behaviour(self, behaviour: DeallocationReadBehaviour) -> Self {
        let t = self.0 | !((1 << 3) - 1);
        Self(t | behaviour as u8)
    }
}

#[repr(u8)]
#[derive(Debug, Copy, Clone, IntoBytes, Immutable)]
#[expect(unused)]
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
pub struct LbaFormat {
    /// Metadata block size in bytes.
    pub meta_size: u16,
    /// LBA size as (2^N). Values below 9 are not allowed.
    ///
    /// None indicates this format is invalid.
    pub lba_size: Option<NonZeroU8>,
    pub performance: RelativePerformance,
}

#[repr(u8)]
#[derive(Debug, Copy, Clone, IntoBytes, Immutable)]
pub enum RelativePerformance {
    Best = 0,
    Better = 1,
    Good = 2,
    Degraded = 3,
}

/// I/O Command Set Specific Identify Controller Data Structure
///
/// CNS `0x6` && CSI `0x0`
#[derive(IntoBytes, Immutable)]
#[repr(C)]
pub struct IoIdentifyController {
    verify_size_limit: Option<NonZeroU8>,
    write_zeros_limit: Option<NonZeroU8>,
    write_uncorrectable_limit: Option<NonZeroU8>,
    dataset_management_range_limit: Option<NonZeroU8>,
    dataset_management_range_size_limit: Option<NonZeroU32>,
    dataset_management_size_limit: Option<NonZeroU64>,
    per_key_io_cap: PerKeyIo,
    write_zeros_with_deallocate_limit: Option<NonZeroU8>,
    admin_optional_command_support: AdminOptionalCommandSupport,
    version: u32,
    lba_migration_queue_format: u8,
    _pad: [u8; 7],
}

impl IoIdentifyController {
    pub const fn new() -> Self {
        Self {
            verify_size_limit: None,
            write_zeros_limit: None,
            write_uncorrectable_limit: None,
            dataset_management_range_limit: None,
            dataset_management_range_size_limit: None,
            dataset_management_size_limit: None,
            per_key_io_cap: PerKeyIo::empty(),
            write_zeros_with_deallocate_limit: None,
            admin_optional_command_support: AdminOptionalCommandSupport::empty(),
            version: NVM_IO_VERSION,
            lba_migration_queue_format: 0,
            _pad: [0; _],
        }
    }
}

#[derive(Immutable, IntoBytes)]
pub struct PerKeyIo(u8);

#[derive(Immutable, IntoBytes)]
pub struct AdminOptionalCommandSupport(u16);

bitflags! {
    impl PerKeyIo: u8 {
        const PER_KEY_IO_SUPPORTED = 1 << 0;
        const PER_KEY_IO_SCOPE = 1 << 1;
    }

    impl AdminOptionalCommandSupport: u16 {
        const REPORTING_ALLCOATED_LBA_SUPPORTED = 1 << 0;
    }
}

/// I/O Command Set Specific Identify Namespace Data Structure
///
/// CNS `0x5`
#[derive(Immutable, IntoBytes)]
#[repr(C)]
pub struct IoIdentifyNs {
    logical_block_storage_tag: u64,
    protection_storage_capabilities: u8,
    protection_format_atr: u8,
    _reserved: [u8; 2],
    lba_format: [LbaFormat; 64], // Note: this is the incorrect type
    namespace_preferred_dealloc_granularity: Option<NonZeroU32>,
    preferred_read_granularity: Option<NonZeroU32>,
    preferred_read_alignment: Option<NonZeroU32>,
    ns_optimal_read_size: Option<NonZeroU32>,
    preferred_dealloc_align_large: Option<NonZeroU32>,
    lba_placement_format_shard_size: Option<NonZeroU32>,
    tracked_lba_allocation_granularity: Option<NonZeroU32>,
}

impl IoIdentifyNs {
    pub const fn new() -> Self {
        Self {
            logical_block_storage_tag: 0,
            protection_storage_capabilities: 0,
            protection_format_atr: 0,
            _reserved: [0; _],
            // All zeros
            lba_format: [LbaFormat {
                meta_size: 0,
                lba_size: None,
                performance: RelativePerformance::Best,
            }; _],
            namespace_preferred_dealloc_granularity: None,
            preferred_read_granularity: None,
            preferred_read_alignment: None,
            ns_optimal_read_size: None,
            preferred_dealloc_align_large: None,
            lba_placement_format_shard_size: None,
            tracked_lba_allocation_granularity: None,
        }
    }
}

/// I/O Command Set Independent Identify Namespace data structure
///
/// CNS `0x8`
#[derive(Immutable, IntoBytes)]
#[repr(C)]
pub struct IoCmdIdentifyNsDataStruct {
    common_features: NsCommonFeatures,
    multi_path_ns_sharing: NsSharing,
    reservation_caps: ReservationCapabilities,
    format_progress: FormatProgress,
    ana_group_id: u32,
    /// NSATTR field
    currently_write_protected: bool,
    _reserved0: u8,
    nvm_set_id: u16,
    endurance_group_id: u16,
    status: NsStatus,
    per_key_io_status: PerKeyIoStatus,
    max_key_tag: Option<NonZeroU16>,
    _reserved1: u16,
    reachability_group_id: u32,
}

impl IoCmdIdentifyNsDataStruct {
    pub const fn new(ready: bool, io_impacted: IoImpacted) -> Self {
        Self {
            common_features: NsCommonFeatures::empty(),
            multi_path_ns_sharing: NsSharing::empty(),
            reservation_caps: ReservationCapabilities::empty(),
            format_progress: FormatProgress::NOT_SUPPORTED,
            ana_group_id: 0,
            currently_write_protected: false,
            _reserved0: 0,
            nvm_set_id: 0,
            endurance_group_id: 0,
            status: NsStatus::new(ready, Some(io_impacted)),
            per_key_io_status: PerKeyIoStatus::empty(),
            max_key_tag: None,
            _reserved1: 0,
            reachability_group_id: 0,
        }
    }
}

#[derive(Immutable, IntoBytes)]
pub struct NsCommonFeatures(u8);

#[derive(Immutable, IntoBytes)]
pub struct NsSharing(u8);

#[derive(Immutable, IntoBytes)]
pub struct ReservationCapabilities(u8);

bitflags! {
    impl NsCommonFeatures: u8 {
        /// Indicates that UID for this namespace is never reused.
        const UID_NO_REUSE = 1 << 3;
        const ROTATIONAL_MEDIA = 1 << 4;
        const VOLATILE_WRITE_CACHE_NOT_PRESENT = 1 << 5;
    }

    impl NsSharing: u8 {
        const SHARED_NS = 1 << 0;
        const DISPERSED_NS = 1 << 1;
    }

    impl ReservationCapabilities: u8 {
        const PERSIST_THROUGH_POWER_LOSS = 1 << 0;
        const WRITE_EXCLUSIVE = 1 << 1;
        const EXCLUSIVE_ACCESS = 1 << 2;
        const WRITE_EXCLUSIVE_REGISTERENTS_ONLY = 1 << 3;
        const EXCLUSIVE_ACCESS_REGISTERENTS_ONLY = 1 << 4;
        const WRITE_EXCLUSIVE_ALL_REGISTRENTS = 1 << 5;
        const EXCLUSIVE_ACCESS_ALL_REGUSTRENTS = 1 << 6;
        const IGNORE_EXISTING_KEY = 1 << 7;
    }
}

#[derive(Immutable, IntoBytes, Copy, Clone)]
pub struct FormatProgress(u8);

impl FormatProgress {
    pub const NOT_SUPPORTED: Self = Self(0);

    pub const SUPPORTED: Self = Self(1 << 7);

    pub const fn progress(self, progress: u8) -> Self {
        assert!(progress <= (u8::MAX >> 1));
        let n = self.0 & !Self::SUPPORTED.0;
        Self(n | progress)
    }
}

#[derive(Immutable, IntoBytes)]
#[expect(unused)]
pub struct NsStatus(u8);

impl NsStatus {
    pub const fn new(ready: bool, status: Option<IoImpacted>) -> Self {
        let status = match status {
            Some(i) => (i as u8) << 1,
            None => 0,
        };

        Self(status | ready as u8)
    }
}

#[repr(u8)]
pub enum IoImpacted {
    Fine = 0x2,
    Degraded = 0x3,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::mem::offset_of;

    #[test]
    fn nvm_id_size() {
        assert_eq!(offset_of!(NvmIdentifyNs, format_progress), 32);
        assert_eq!(offset_of!(NvmIdentifyNs, preferred_write_granularity), 64);
        assert_eq!(offset_of!(NvmIdentifyNs, _reserved0), 83);
        assert_eq!(offset_of!(NvmIdentifyNs, ana_group_id), 92);
        assert_eq!(offset_of!(NvmIdentifyNs, lba_format), 128);
        assert_eq!(size_of::<NvmIdentifyNs>(), 384);
    }

    #[test]
    fn ident_ctl_size() {
        assert_eq!(
            offset_of!(IoIdentifyController, dataset_management_size_limit),
            8
        );

        assert_eq!(
            offset_of!(IoIdentifyController, lba_migration_queue_format),
            24
        );
    }

    #[test]
    fn identify_ns_size() {
        assert_eq!(offset_of!(IoIdentifyNs, lba_format), 12);
        assert_eq!(
            offset_of!(IoIdentifyNs, namespace_preferred_dealloc_granularity),
            268
        );
        assert_eq!(size_of::<IoIdentifyNs>(), 296)
    }

    #[test]
    fn io_identify_ns_struct() {
        assert_eq!(size_of::<IoCmdIdentifyNsDataStruct>(), 24)
    }

    #[test]
    fn get_io_args() {
        let sqe = SubmissionQueueEntry {
            header: holo_common::command::SqeHeader {
                command_opcode: 0,
                command_options: zerocopy::transmute!(0u8),
                command_id: zerocopy::transmute!(0u16),
            },
            nsid: holo_common::command::NamespaceId(1),
            dword_2: [0; _],
            metadata_ptr: 0,
            data_ptr: zerocopy::transmute!([0u8; 16]),
            dword_10: [0; _],
        };
        let t = NvmIoArgs::from_sqe(&sqe);
        assert_eq!(t.fua, false);
        let (pos, len) = NvmIoArgs::geom(&sqe);
        assert_eq!(pos, 0);
        assert_eq!(len, 1);

        let sqe = SubmissionQueueEntry {
            header: holo_common::command::SqeHeader {
                command_opcode: 0,
                command_options: zerocopy::transmute!(0u8),
                command_id: zerocopy::transmute!(0u16),
            },
            nsid: holo_common::command::NamespaceId(1),
            dword_2: [0; _],
            metadata_ptr: 0,
            data_ptr: zerocopy::transmute!([0u8; 16]),
            dword_10: [0x3fff0, 0, 0x80000000, 7, 0, 0],
        };
        let t = NvmIoArgs::from_sqe(&sqe);
        assert_eq!(t.fua, false);
        let (pos, len) = NvmIoArgs::geom(&sqe);
        assert_eq!(pos, 0x3fff0);
        assert_eq!(len, 1);
    }
}

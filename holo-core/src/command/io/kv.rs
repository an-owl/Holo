use crate::command::io::{
    FormatProgress, IoCmdIdentifyNsDataStruct, NsFeatures, ReservationCapabilities,
};
use holo_common::command::{CompletionStatus, NvmeGenericStatus, SubmissionQueueEntry};
use std::cmp::Ordering;
use std::num::NonZeroU32;
use tracing::warn;
use zerocopy::{Immutable, IntoBytes, TryFromBytes};

/// Version 1.3
pub const KV_VERSION: u32 = (1 << 16) | (3 << 8);
pub const KEY_MAX_LEN: usize = 16;

#[derive(Debug, Copy, Clone, Hash)]
pub struct Key {
    key: tinyvec::ArrayVec<[u8; KEY_MAX_LEN]>,
}

impl Key {
    pub fn new(sqe: &SubmissionQueueEntry) -> Result<Self, NvmeGenericStatus> {
        if sqe.dword_10[1] as u8 > KEY_MAX_LEN as u8 {
            warn!("Invalid key length: {}", sqe.dword_10[1] as u8);
            return Err(NvmeGenericStatus::InvalidFieldInCommand);
        }
        let mut raw = tinyvec::ArrayVec::new();
        raw.extend_from_slice(sqe.dword_2.as_bytes());
        raw.extend_from_slice(sqe.dword_10[4..=5].as_bytes());

        let len = sqe.dword_10[1] as usize;
        raw.truncate(len);
        Ok(Key { key: raw })
    }

    const LIST_KEY_ALIGN: usize = 4;

    /// Outputs an array containing the key formatted for the [KeyValueNamespace::list] command.
    pub fn as_list_entry(&self) -> tinyvec::ArrayVec<[u8; KEY_MAX_LEN + Self::LIST_KEY_ALIGN]> {
        let mut out = tinyvec::ArrayVec::new();
        out.extend_from_slice(&(self.len() as u16).to_le_bytes()[..]);
        out.extend_from_slice(&self.key);
        let pad_len = Self::LIST_KEY_ALIGN - (out.len() % Self::LIST_KEY_ALIGN);
        if pad_len != 4 {
            out.resize(out.len() + pad_len, 0);
        }
        out
    }

    fn as_int(&self) -> (u16, u128) {
        let len = self.key.len();
        let mut raw = [0u8; 16];
        raw[..len].copy_from_slice(self.key.as_slice());
        (len as u16, u128::from_le_bytes(raw))
    }
}

impl<const N: usize> From<[u8; N]> for Key {
    fn from(arr: [u8; N]) -> Self {
        let mut v = tinyvec::ArrayVec::new();
        v.extend_from_slice(arr.as_slice());
        Self { key: v }
    }
}

impl PartialEq for Key {
    fn eq(&self, other: &Self) -> bool {
        self.as_int() == other.as_int()
    }
}

impl Eq for Key {}

impl PartialOrd for Key {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Key {
    fn cmp(&self, other: &Self) -> Ordering {
        let this = self.as_int();
        let other = other.as_int();

        match this.0.cmp(&other.0) {
            Ordering::Equal => this.1.cmp(&other.1),
            r => r,
        }
    }
}

impl std::ops::Deref for Key {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        self.key.as_slice()
    }
}

bitflags::bitflags! {
    /// StoreOption contains extra options for the [KeyValueNamespace::store] command.
    ///
    /// It is stored in the second byte of the SQE at dword 11
    #[derive(Debug)]
    pub struct StoreOption: u8 {
        /// Disallow creating an entry if the key has no associated value.
        const NO_CREATE = 1 << 0;
        /// Disallow overwriting the value associated with the key.
        const NO_OVERWRITE = 1 << 1;
        /// Disable compression for the value.
        /// If the namespace does not support compression this is ignored.
        const NO_COMPRESSION = 1 << 2;
    }
}

impl std::fmt::Display for Key {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut raw = [0u8; KEY_MAX_LEN];
        let slice = self.key.as_slice();
        raw[..slice.len()].copy_from_slice(slice);
        let int = u128::from_ne_bytes(raw);
        write!(f, "{int:#x}/{}", slice.len())
    }
}

/// This trait defines the key-value comman set.
/// The current revision is defined at [KV_VERSION], all implementations must conform to this revision.
///
/// The key-value interface defines a way to store data using key-value lookups rather than a
/// traditional block based interface.
/// All IO is based around a [Key], which may be up to 16 bytes, key sizes must be byte aligned.
/// Storage is measured in bytes, there is no block size.
/// The namespace format may my limited by the number of keys, key size and value sizes.
/// The key-value command set *may* implement compression. No compression implementation is
/// defined by the specification.
///
/// All operations must be atomic.
pub trait KeyValueNamespace: Send + Sync + 'static {
    const NAME: &'static str;

    /// See [super::NvmIoNamespace::flush]
    fn flush(
        &self,
    ) -> impl Future<Output = impl Future<Output = CompletionStatus> + Send + 'static> + Send;

    /// Deletes the entry specified by the `key`.
    ///
    /// If `key` does not exist then this command shall return [NvmeGenericStatus::KvKeyDoesNotExist].
    /// If "Error on Delete of Non-Existent KV Key (EDNEK)" is enabled then the result shall be
    /// modified by the caller.
    fn delete(
        &self,
        key: Key,
    ) -> impl Future<Output = impl Future<Output = CompletionStatus> + Send + 'static> + Send;

    /// Returns a list of keys in the namespace until the host buffer is filled.
    /// The keys may be given in an implementation specific order, keys must always be returned in the same order
    /// in the absense of any command that modifies the key entries.
    ///
    /// The returned entries will begin at `start_key`.
    /// If `start_key` is not present then the next key (as defined by the implementations ordering)
    /// shall be the first key that is greater than `start_key`.
    /// A key with a length of zero shall always be the lowest value key.
    ///
    /// Note: The NVMe/KV specification 1.3 does not define which key is returned first if `start_key` is not present.
    /// Holo does define this.
    fn list(
        &self,
        start_key: Key,
        host_buffer_size: u32,
    ) -> impl Future<
        Output = impl Future<Output = (CompletionStatus, Vec<Box<[u8]>>)> + Send + 'static,
    > + Send;

    /// If the key is present returns [NvmeGenericStatus::Success] if the key is not present returns
    /// [NvmeGenericStatus::KvKeyDoesNotExist]
    fn exists(
        &self,
        key: Key,
    ) -> impl Future<Output = impl Future<Output = CompletionStatus> + Send + 'static> + Send;

    /// Stores the given data with the given key. The length of the value is given by the SGL/PRP.
    ///
    /// - If an entry does not exist at `key` and [StoreOption::CREATE] then this command must return
    /// [NvmeGenericStatus::KvKeyDoesNotExist], and the value mist not be updated.
    /// - If an entry exists and [StoreOption::OVERWRITE] then this command must return
    /// [NvmeGenericStatus::KeyExists], and the value mist not be updated.
    fn store(
        &self,
        key: Key,
        data: Vec<Box<[u8]>>,
        options: StoreOption,
    ) -> impl Future<Output = impl Future<Output = CompletionStatus> + Send + 'static> + Send;

    /// Returns up to the first `host_buffer_size` bytes of the value specified by `key`.
    ///
    /// If host buffer size is greater than the value size then only the fist `host_buffer_size`
    /// bytes of the value shall be returned.
    /// If `host_buffer_size` is less than the size of the value then the buffer shall be padded with zeros.
    ///
    /// If `raw == true` then the raw (uncompressed) value shall be returned. If the value was not
    /// compressed then the returned value shall not be compressed.
    /// If compression is not supported then this field is ignored.
    fn retrieve(
        &self,
        key: Key,
        host_buffer_size: u32,
        raw: bool,
    ) -> impl Future<
        Output = impl Future<Output = (CompletionStatus, Box<[u8]>, u64)> + Send + 'static,
    > + Send;

    fn identify(&self) -> impl Future<Output = KvIdentifyNs> + Send;

    fn cmd_set_id_ns(&self) -> KvCommandSetControllerData {
        KvCommandSetControllerData::new()
    }

    fn cmd_set_ns_struct(&self) -> IoCmdIdentifyNsDataStruct;

    fn get_descriptors(
        &self,
    ) -> impl Future<Output = Vec<crate::command::admin::identify::NsDescriptor>>;
}

#[derive(IntoBytes, Immutable)]
#[repr(C)]
pub struct KvCommandSetControllerData {
    version: u32,
}

impl KvCommandSetControllerData {
    const fn new() -> Self {
        KvCommandSetControllerData {
            version: KV_VERSION,
        }
    }
}

#[derive(IntoBytes, Immutable)]
#[repr(C)]
pub struct KvIdentifyNs {
    /// Total size of the namespace in bytes.
    ns_size: u64,
    _reserved0: [u8; 8],
    /// Indicates the number bytes that are allocated within the namespace.
    ns_util: u64,
    /// Only [NsFeatures::UID_REUSE] may be set.
    ns_features: NsFeatures,
    /// Indicates the number of valid formats in the [Self::formats] field.
    number_of_formats: u8,
    multi_path_io_and_ns_sharing_cap: u8,
    reservation_capabilities: ReservationCapabilities,
    format_progress: FormatProgress,
    /// Lower 4 bits contain the index of the format used by this namespace.
    kv_format_capabilities: u8,
    _reserved1: [u8; 2],
    /// Reports the optimal granularity for the namespace size.
    ns_optimal_value_granularity: Option<NonZeroU32>,
    ana_group_id: u32,
    _reserved2: [u8; 3],
    ns_attrs: u8,
    nvm_set_id: u16,
    endurance_group_id: u16,
    ns_guid: u128,
    ieee_euid: u64,
    /// Reports the supported formats for the namespace.
    ///
    /// Unlike NVM-IO this is not global. The supported formats are local to the namespace.
    formats: [KvFormat; 16],
    // Required to prevent auto-padding
    // This is reserved by the specification.
    _reserved_pad: [u8; 8],
}

impl KvIdentifyNs {
    pub const fn new(size: u64, util: u64, optimal_granularity: Option<NonZeroU32>) -> Self {
        Self {
            ns_size: size,
            _reserved0: [0; _],
            ns_util: util,
            ns_features: NsFeatures::empty(),
            number_of_formats: 0,
            multi_path_io_and_ns_sharing_cap: 0,
            reservation_capabilities: ReservationCapabilities::empty(),
            format_progress: FormatProgress::NOT_SUPPORTED,
            kv_format_capabilities: 0,
            _reserved1: [0; _],
            ns_optimal_value_granularity: optimal_granularity,
            ana_group_id: 0,
            _reserved2: [0; _],
            ns_attrs: 0,
            nvm_set_id: 0,
            endurance_group_id: 0,
            ns_guid: 0,
            ieee_euid: 0,
            formats: [KvFormat::empty(); 16],
            _reserved_pad: [0; _],
        }
    }

    /// Appends a new namespace format to `self`
    ///
    /// # Panics
    ///
    /// If more than 16 formats are appended then this fn will panic.
    pub const fn new_format(&mut self, format: KvFormat) -> &mut Self {
        assert!(self.number_of_formats < 16);
        self.number_of_formats += 1;
        self.formats[self.number_of_formats as usize] = format;
        self
    }
}

#[derive(IntoBytes, Immutable, Copy, Clone)]
#[repr(C)]
pub struct KvFormat {
    key_max_len: u16,
    _reserved0: u8,
    additional_format_options: super::RelativePerformance,
    max_value_len: u32,
    max_keys: u32,
    _pad: [u8; 4],
}

impl KvFormat {
    const fn empty() -> Self {
        Self::new(0, super::RelativePerformance::Best, 0, 0)
    }

    pub const fn new(
        key_max_len: u16,
        performance: super::RelativePerformance,
        max_value_len: u32,
        max_keys: u32,
    ) -> Self {
        Self {
            key_max_len,
            _reserved0: 0,
            additional_format_options: performance,
            max_value_len,
            max_keys,
            _pad: [0; _],
        }
    }
}

/// Opcodes for the key-value command set.
///
/// See [KeyValueNamespace] for usage descriptions.
#[derive(
    Copy, Clone, IntoBytes, TryFromBytes, Immutable, Ord, PartialOrd, Eq, PartialEq, Debug,
)]
#[repr(u8)]
pub enum Opcode {
    Flush = 0,
    Store = 0x1,
    Retrieve = 0x2,
    List = 0x6,
    Delete = 0x10,
    Exist = 0x14,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::mem::offset_of;

    #[test]
    fn id_ns_geometry() {
        assert_eq!(offset_of!(KvIdentifyNs, ns_optimal_value_granularity), 32);
        assert_eq!(offset_of!(KvIdentifyNs, ieee_euid), 64);
        assert_eq!(offset_of!(KvIdentifyNs, formats), 72);
        assert_eq!(size_of::<KvIdentifyNs>(), 336);
    }

    #[test]
    fn assert_format_geom() {
        assert_eq!(size_of::<KvFormat>(), 16);
    }

    #[test]
    fn key_list_entry() {
        let k = u128::MAX;
        let key = Key {
            key: tinyvec::ArrayVec::from_array_len(k.to_le_bytes(), 16),
        };

        key.as_list_entry();
        assert_eq!(
            key.as_list_entry().as_slice(),
            [
                16, 0, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
                0xff, 0xff, 0xff, 0xff, 0, 0
            ]
        )
    }

    #[test]
    fn key_list_entry_unaligned() {
        let k = u128::MAX;
        let key = Key {
            key: tinyvec::ArrayVec::from_array_len(k.to_le_bytes(), 3),
        };

        key.as_list_entry();
        assert_eq!(
            key.as_list_entry().as_slice(),
            [3, 0, 0xff, 0xff, 0xff, 0, 0, 0]
        )
    }

    #[test]
    fn key_list_entry_aligned() {
        let k = u128::MAX;
        let key = Key {
            key: tinyvec::ArrayVec::from_array_len(k.to_le_bytes(), 6),
        };

        key.as_list_entry();
        assert_eq!(
            key.as_list_entry().as_slice(),
            [6, 0, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]
        )
    }
}

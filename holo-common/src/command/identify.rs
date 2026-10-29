use crate::command::SubmissionQueueEntry;
use zerocopy::{IntoBytes, TryFromBytes};

#[derive(Debug, Copy, Clone)]
pub struct IdentifyArgs {
    pub cns: IdentifyPage, // sqe pos = 40
    pub cid: u16,
    pub command_specific_id: u16,
    pub command_set_id: u8,
    pub uuid_index: u8,
}

impl IdentifyArgs {
    /// Constructs Self from a [SubmissionQueueEntry].
    ///
    /// # Errors
    ///
    /// This may fail if the [SubmissionQueueEntry] contains invalid arguments for `Self`.
    /// On failure this will return an integer indicating which field of the [SubmissionQueueEntry]
    /// was invalid. The caller should return a [crate::nvm::command::CompletionQueueEntry] with the status set to
    /// [crate::nvm::command::NvmeGenericStatus::InvalidFieldInCommand].
    pub fn from_sqe(sqe: &SubmissionQueueEntry) -> Result<Self, u64> {
        let cns = zerocopy::try_transmute!(sqe.dword_10[0].as_bytes()[0]).map_err(|_| 40u64)?;
        Ok(Self {
            cns,
            cid: u16::from_le_bytes(sqe.dword_10[0].as_bytes()[2..4].try_into().unwrap()),
            command_specific_id: u16::from_le_bytes(
                sqe.dword_10[1].as_bytes()[0..2].try_into().unwrap(),
            ),
            command_set_id: sqe.dword_10[1].as_bytes()[3],
            uuid_index: sqe.dword_10[4].as_bytes()[1] & ((1 << 6) - 1),
        })
    }
}

#[repr(u8)]
#[derive(Copy, Clone, Debug, Eq, PartialEq, TryFromBytes, IntoBytes)]
pub enum IdentifyPage {
    Namespace = 0,
    Controller = 1,
    ActiveNamespaceIdList = 2,
    NamespaceDescriptorList = 3,
    NvmSetList = 4,
    IoCommandIdentifyNamespace = 5,
    IoCommandIdentifyController = 6,
    ActiveNsIdList = 7,
    IoCommandIdentifyNsStruct = 8,
    IdNamespaceWithFormat = 9,
    IoCommandIdNamespaceWithFormat = 0xa,
    AllocatedNsidList = 0x10,
    ///Identify Namespace data structure for the specified allocated NSID.
    IdentifyNamespaceForNsid = 0x11,
    ControllersWithNs = 0x12,
    ControllersInSubsystem = 0x13,
    PrimaryCapabilitiesForController = 0x14,
    SecondaryCapabilitiesForController = 0x15,
    NsGranularityList = 0x16,
    UuidList = 0x17,
    DomainList = 0x18,
    EnduranceGroupList = 0x19,
    IoCommandAllocatedNsList = 0x1a,
    IoCommandNsDataForNsid = 0x1b,
    IoCommandDataStruct = 0x1c,
    UnderlyingNsList = 0x1d,
    GetPortsList = 0x1e,
    IoCommandIndependentDataForNsid = 0x1f,
    SupportedStateFormats = 0x20,
}

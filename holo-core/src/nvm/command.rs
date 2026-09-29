use crate::sgl;
use bitfield::bitfield;
use std::fmt::{Debug, Display, Formatter};
use std::marker::PhantomData;
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, TryFromBytes};

pub use crate::nvm::controller::processing::admin::log_page::{
    CommandSubmissionAndExecution, CommandSubmissionAndExecutionRelaxations,
    CommandsAndEffectsBits, CommandsAndEffectsField,
};

pub(super) mod admin;
pub(super) mod fabrics;
pub(super) mod queue;

#[repr(C)]
#[derive(Debug, FromBytes, KnownLayout, Immutable, Clone)]
pub struct SubmissionQueueEntry {
    pub(crate) header: SqeHeader,
    pub(crate) nsid: NamespaceId,
    pub(crate) dword_2: [u32; 2],
    pub(crate) metadata_ptr: u64,
    pub(crate) data_ptr: sgl::SglDescriptorRaw,
    pub(crate) dword_10: [u32; 6],
}

impl SubmissionQueueEntry {
    /// Assumes the SQE was submitted to the admin queue and determines if the command can skip the queue.
    pub const fn is_immediate(&self) -> bool {
        if self.is_fabric_immediate() {
            return true;
        }

        let opcode = self.header.command_opcode;
        opcode == admin::AdminCommand::KeepAlive as u8 || opcode == admin::AdminCommand::Abort as u8
    }

    pub const fn is_fabric_immediate(&self) -> bool {
        self.header.command_opcode == fabrics::FabricHeaderOpcode::Fabrics as u8
            && (self.nsid.0 as u8 == fabrics::FabricOpcode::Disconnect as u8
                || self.nsid.0 as u8 == fabrics::FabricOpcode::PropertyGet as u8
                || self.nsid.0 as u8 == fabrics::FabricOpcode::PropertySet as u8)
    }
}

#[derive(Debug, Copy, Clone, FromBytes, KnownLayout, Immutable)]
#[repr(C)]
pub(crate) struct SqeHeader {
    pub(crate) command_opcode: u8,
    pub(crate) command_options: CommandOptions,
    pub(crate) command_id: CommandId,
}

#[repr(transparent)]
#[derive(
    Debug, Copy, Clone, PartialOrd, Ord, Eq, PartialEq, FromBytes, KnownLayout, Immutable, IntoBytes,
)]
pub struct CommandId(u16);

impl CommandId {
    pub(crate) fn new(raw: u16) -> Self {
        Self(raw)
    }

    pub(crate) fn raw(&self) -> u16 {
        self.0
    }
}

impl Display for CommandId {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:#x}", self.0)
    }
}

bitfield! {
    #[derive(Copy, Clone, FromBytes, KnownLayout, Immutable)]
    #[repr(transparent)]
    pub struct CommandOptions(u8);
    impl Debug;
    fused_operation_inner, _ : 1,0;
    data_type_inner, _ : 7,6;
}

impl CommandOptions {
    /// Returns whether this command is [Fused].
    ///
    /// This fn will return `Err(())` if this field has an invalid value.
    #[expect(unused)]
    pub(super) fn fused(self) -> Result<Fused, ()> {
        match self.fused_operation_inner() {
            0 => Ok(Fused::NotFused),
            1 => Ok(Fused::FusedFirst),
            2 => Ok(Fused::FusedSecond),
            3 => Err(()),
            _ => unreachable!(),
        }
    }

    /// Returns the [TransferType] this command uses
    ///
    /// This fn will return `Err(())` if this field has an invalid value.
    pub(super) fn transfer_type(self) -> Result<TransferType, ()> {
        match self.data_type_inner() {
            0 => Ok(TransferType::Prp),
            1 => Ok(TransferType::Sgl),
            2 => Ok(TransferType::SglWithMetadata),
            3 => Err(()),
            _ => unreachable!(),
        }
    }
}

#[repr(u8)]
pub(super) enum Fused {
    NotFused = 0,
    FusedFirst = 1,
    FusedSecond = 2,
}

#[repr(C)]
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub(super) enum TransferType {
    Prp = 0,
    Sgl = 1,
    SglWithMetadata = 2,
}

impl TransferType {
    // These are value aliases, so use variant naming convention.
    #[allow(non_upper_case_globals)]
    const FabricsNoData: Self = Self::Prp;
    #[allow(non_upper_case_globals)]
    const FabricsYesData: Self = Self::SglWithMetadata;
}

#[repr(transparent)]
#[derive(
    Debug, PartialEq, Eq, Clone, Copy, Ord, PartialOrd, FromBytes, KnownLayout, Immutable, IntoBytes,
)]
pub struct NamespaceId(pub u32);

impl NamespaceId {
    pub(crate) const BROADCAST: NamespaceId = NamespaceId(0xffffffff);
}

/// Specifies the data to be used for this command when this command uses [TransferType::Prp].
/// Otherwise, this is reserved.
///
/// This library currently only supports NVMe/TCP which does not support PRP's
#[derive(Copy, Clone, FromBytes, KnownLayout, Immutable)]
pub struct DataPointer {
    _reserved: [u64; 2],
}

impl Debug for DataPointer {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        // Print name and no data, this is not currently used.
        f.debug_tuple(std::any::type_name::<Self>()).finish()
    }
}

#[repr(C, packed)]
#[derive(Copy, Clone, Debug, IntoBytes, Immutable)]
pub struct CompletionQueueEntry<T> {
    pub payload: [u8; 8],
    pub sq_head_pointer: u16,
    _sq_id: u16, // Reserved, but named anyway.
    pub cid: CommandId,
    pub status: CompletionStatus,

    _pd: PhantomData<T>,
}

#[derive(Debug, Copy, Clone)]
pub enum NoHeadPtr {}

#[derive(Debug, Copy, Clone)]
pub enum Complete {}

impl CompletionQueueEntry<Complete> {
    pub(crate) fn new<P: CompletionData>(
        cid: CommandId,
        status: CompletionStatus,
        head_ptr: u16,
        payload: P,
    ) -> Self {
        Self {
            cid,
            status,
            sq_head_pointer: head_ptr,
            _sq_id: 0,
            payload: payload.raw().to_le_bytes(),
            _pd: PhantomData,
        }
    }
}

impl CompletionQueueEntry<NoHeadPtr> {
    pub(crate) fn new_no_head<P: CompletionData>(
        cid: CommandId,
        status: CompletionStatus,
        payload: P,
    ) -> Self {
        Self {
            cid,
            status,
            sq_head_pointer: 0,
            _sq_id: 0,
            payload: payload.raw().to_le_bytes(),
            _pd: PhantomData,
        }
    }

    pub(crate) fn set_head_ptr(self, head_ptr: u16) -> CompletionQueueEntry<Complete> {
        CompletionQueueEntry::<Complete> {
            cid: self.cid,
            status: self.status,
            sq_head_pointer: head_ptr,
            _sq_id: 0,
            payload: self.payload,
            _pd: PhantomData,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, IntoBytes, Immutable)]
pub struct CompletionStatus(u16);

impl CompletionStatus {
    pub const fn success() -> Self {
        Self(0)
    }

    pub fn new_simple<S: StatusCodeSet>(status: S) -> Self {
        Self::new(status, false, None)
    }

    pub fn new_from_general(status: GeneralStatus) -> Self {
        match status {
            GeneralStatus::General(s) => Self::new_simple(s),
            GeneralStatus::Command(s) => Self::new_simple(s),
            GeneralStatus::Media(s) => Self::new_simple(s),
            GeneralStatus::Path(s) => Self::new_simple(s),
            GeneralStatus::Fabrics(s) => Self::new_simple(s),
        }
    }

    pub fn new<S: StatusCodeSet>(
        status: S,
        more: bool,
        retry: Option<RetryDelay>,
    ) -> CompletionStatus {
        let mut n = status.into_raw() as u16;
        n |= (S::STATUS_SET as u16) << 9; // set status code bits 11:9
        if let Some(delay) = retry {
            n |= 1 << 14; // Set retry bit: 14
            n |= (delay as u16) << 12 // Set delay 12:13
        }
        n |= (more as u16) << 15; // set more bit: 15
        CompletionStatus(n)
    }
}

pub trait CompletionData: Sized {
    fn raw(&self) -> u64;
}

impl CompletionData for u64 {
    fn raw(&self) -> u64 {
        *self
    }
}

#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum RetryDelay {
    Now = 0,
    DelayOne,
    DelayTwo,
    DelayThree,
}

pub trait StatusCodeSet: zerocopy::IntoBytes + zerocopy::Immutable + Copy + Clone {
    const STATUS_SET: u8;

    fn into_raw(self) -> u16 {
        (self.as_bytes()[0] as u16) << 1
    }
    fn into_generic(self) -> GeneralStatus;
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, IntoBytes, Immutable)]
pub enum NvmeGenericStatus {
    Success = 0x00,
    InvalidCommandOpcode = 0x01,
    InvalidFieldInCommand = 0x02,
    CommandIdConflict = 0x03,
    DataTransferError = 0x04,
    CommandAbortedDueToPowerLossNotification = 0x05,
    InternalDeviceError = 0x06,
    CommandAbortRequested = 0x07,
    CommandAbortedDueToSqDeletion = 0x08,
    CommandAbortedDueToFailedFusedCommand = 0x09,
    CommandAbortedDueToMissingFusedCommand = 0x0A,
    InvalidNamespaceOrFormat = 0x0B,
    CommandSequenceError = 0x0C,
    InvalidSglSegDescriptor = 0x0D,
    InvalidNumSglDescriptors = 0x0E,
    DataSglLengthInvalid = 0x0F,
    MetadataSglLengthInvalid = 0x10,
    SglDescriptorTypeInvalid = 0x11,
    InvalidControllerMemBuf = 0x12,
    InvalidPrpOffset = 0x13,
    AtomicWriteUnitExceeded = 0x14,
    OperationDenied = 0x15,
    InvalidSglOffset = 0x16,
    // 0x17 reserved
    HostIdInconsistentFormat = 0x18,
    KeepAliveExpired = 0x19,
    KeepAliveInvalid = 0x1A,
    AbortedPreempt = 0x1B,
    SanitizeFailed = 0x1C,
    SanitizeInProgress = 0x1D,
    SglDataBlockGranularityInvalid = 0x1E,
    CommandInvalidInCmb = 0x1F,
    CommandNamespaceIsProtected = 0x20,
    CommandInterrupted = 0x21,
    TransientTransportError = 0x22,
    CommandProhibited = 0x23, // by command and feature lockdown
    AdminCommandMediaNotReady = 0x24,
    InvalidKeyTag = 0x25,
    HostDispersedNamespaceSupportNotEnabled = 0x26,
    HostIdentifierNotInitialized = 0x27,
    IncorrectKey = 0x28,
    FdpDisabled = 0x29,
    InvalidPlacementHandleList = 0x2A,
    SanitizeNamespaceFailed = 0x2B,
    SanitizeNamespaceInProgress = 0x2C,
    LbaOutOfRange = 0x80,
    CapacityExceeded = 0x81,
    NamespaceNotReady = 0x82,
    ReservationConflict = 0x83,
    FormatInProgress = 0x84,
    InvalidValueSize = 0x85,
    InvalidKeySize = 0x86,
    KvKeyDoesNotExist = 0x87,
    UnrecoveredError = 0x88,
    KeyExists = 0x89,
}

impl StatusCodeSet for NvmeGenericStatus {
    const STATUS_SET: u8 = 0;

    fn into_generic(self) -> GeneralStatus {
        GeneralStatus::General(self)
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, IntoBytes, Immutable)]
#[repr(u8)]
pub enum NvmeCommandStatus {
    CqInvalid = 0x00,
    InvalidQueueID = 0x01,
    InvalidQueueSize = 0x02,
    AbortLimitExceeded = 0x03,
    // Reserved
    AsyncEventRequestLimitExceeded = 0x05,
    InvalidFirmwareSlot = 0x06,
    InvalidFirmwareImage = 0x07,
    InvalidInvalidVector = 0x08,
    InvalidInvalidLogPage = 0x09,
    InvalidInvalidFormat = 0x0a,
    FwNeedsConvReset = 0x0b,
    InvalidQueueDeletion = 0x0c,
    FeatureIdentifierNotSavable = 0x0d,
    FeatureNotChangeable = 0x0e,
    FeatureNotPerNamespace = 0x0f,
    FwNeedsSubsysReset = 0x10,
    FwNeedsReset = 0x11,
    FwNeedsMaxTimeViolation = 0x12,
    FwActivateProhibited = 0x13,
    OverlappingRange = 0x14,
    NamespaceInsufficientCap = 0x15,
    NamespaceIdUnavailable = 0x16,
    // Reserved
    NamespaceAlreadyAttached = 0x18,
    NamespaceIsPrivate = 0x19,
    NamespaceNotAttached = 0x1a,
    ThinProvisioningNotSupported = 0x1b,
    ControllerListInvalid = 0x1c,
    SelfTestInProgress = 0x1d,
    BootPartitionWriteProhibited = 0x1e,
    ControllerIdInvalid = 0x1f,
    SecondaryControllerStateInvalid = 0x20,
    CtrlResNumInvalid = 0x21,
    InvalidResourceIdentifier = 0x22,
    SanitiseProhibitedWhilePersistentMemoryEnabled = 0x23,
    AnaGroupIdInvalid = 0x24,
    AnaAttachFailed = 0x25,
    InsufficientCapacity = 0x26,
    NamespaceAttachmentLimitExceeded = 0x27,
    ProhibitionOfCommandExecutionNotSupported = 0x28,
    IoCommandSetNotSupported = 0x29,
    IoCommandSetNotEnabled = 0x2A,
    IoCommandSetCombinationInvalid = 0x2B,
    InvalidIoCommandSet = 0x2C,
    IdentUnavailable = 0x2d,
    NamespaceDispersed = 0x2e,
    InvalidDiscoveryInformation = 0x2f,
    ZoningStructureLocked = 0x30,
    ZoningStructureNotFound = 0x31,
    InsufficientDiscoveryResources = 0x32,
    RequestedFunctionDisabled = 0x33,
    ZoneGroupOriginatorInvalid = 0x34,
    InvalidHost = 0x35,
    InvalidNvmSubsys = 0x36,
    InvalidControllerDataQueue = 0x37,
    NotEnoughResources = 0x38,
    ControllerSuspended = 0x39,
    ControllerNotSuspended = 0x3a,
    ControllerDataQueueFull = 0x3b,
    RequestExceedsMaxNsSanitiseInProgress = 0x3c,
    ManufacturingDefaultPersonalityRequired = 0x3d,
    InvalidPowerLimit = 0x3e,
    CrossControllerResetInProgress = 0x3f,
    CrossControllerResetLogPageFull = 0x40,
    CrossControllerResetLimitExceeded = 0x41,

    // IO command errors
    ConflictingAttributes = 0x80,
    InvalidProtectionInformation = 0x81,
    AttemptedToWriteToReadOnlyRange = 0x82,
    CommandSizeLimitExceeded = 0x83,
    InvalidCommandId = 0x84,
    IncompatibleNamespaceOrFormat = 0x85,
    FastCopyNotPossible = 0x86,
    OverlappingIoRange = 0x87,
    NamespaceNotReachable = 0x88,
    InsufficentResources = 0x89,
    InsufficentProgramResources = 0x8A,
    InvalidMemoryNmaespace = 0x8B,
    InvalidMemoryRangeSet = 0x8C,
    InvalidMemoryRangeSetId = 0x8D,
    InvalidProgramData = 0x8E,
    InvalidProgramIndex = 0x8F,
    InvalidProgramType = 0x90,
    MaximumMemoryRangesExceeded = 0x91,
    MaximumMEmoryRangeSetsExceeded = 0x92,
    MaxumumProgramsActivated = 0x93,
    MaxumumProgramBytesExceeded = 0x94,
    MemoryRangeSetInUse = 0x95,
    NoProgram = 0x96,
    OverlappingMemoryRanges = 0x97,
    ProgramNotActivated = 0x98,
    ProgramInUse = 0x99,
    ProgramIndexNotDownloadable = 0x9A,
    ProgramTooBig = 0x9B,
    SuccessfulMediaVerificationRead = 0x9C,
    ZonedBoundaryCopyError = 0xb8,
    ZoneIsFull = 0xb9,
    ZoneIsReadOnly = 0xba,
    ZoneIsOffline = 0xbb,
    ZoneInvalidWrite = 0xbc,
    TooManyActiveZones = 0xbd,
    InvalidZoneStateTransition = 0xbe,
}

impl StatusCodeSet for NvmeCommandStatus {
    const STATUS_SET: u8 = 1;

    fn into_generic(self) -> GeneralStatus {
        GeneralStatus::Command(self)
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, IntoBytes, Immutable)]
#[repr(u8)]
pub enum MediaIntegrityError {
    WriteFault = 0x80,
    UnrecoveredReadError = 0x81,
    E2EGuardCheckError = 0x82,
    E2EApplicationTagCheckError = 0x83,
    E2EReferenceTagCheckError = 0x84,
    ComapreFailure = 0x85,
    AccessDenied = 0x86,
    DeallocatedOrUnwrittenLogicalBlock = 0x87,
    E2EStorageTagCheckError = 0x88,
}

impl StatusCodeSet for MediaIntegrityError {
    const STATUS_SET: u8 = 2;

    fn into_generic(self) -> GeneralStatus {
        GeneralStatus::Media(self)
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, IntoBytes, Immutable)]
#[repr(u8)]
pub enum RelatedPathStatusCodes {
    /// Indicates an internal error occurred on the controller
    InternalError = 0,
    AsymmetricAccessPersistentLoss = 1,
    AsymmetricAccessInaccessible = 2,
    AsymmetricAccessTransaction = 3,
    ControllerDetectedPathingError = 0x60,
    HostPathingError = 0x70,
    CommandAbortedByHost = 0x71,
}

impl StatusCodeSet for RelatedPathStatusCodes {
    const STATUS_SET: u8 = 3;

    fn into_generic(self) -> GeneralStatus {
        GeneralStatus::Path(self)
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, IntoBytes, Immutable)]
#[repr(u8)]
pub enum FabricsStatus {
    IncompatibleFormat = 0x80,
    ControllerBusy = 0x81,
    ConnectInvalidParameters = 0x82,
    ConnectRestartDiscovery = 0x83,
    ConnectInvalidHost = 0x84,
    InvalidQueueType = 0x85,
    DriverRestart = 0x90,
    AuthenticationRequired = 0x91,
}

impl StatusCodeSet for FabricsStatus {
    const STATUS_SET: u8 = 1;

    fn into_generic(self) -> GeneralStatus {
        GeneralStatus::Fabrics(self)
    }
}

/// A struct that may contain any completion status.
pub enum GeneralStatus {
    General(NvmeGenericStatus),
    Command(NvmeCommandStatus),
    Media(MediaIntegrityError),
    Path(RelatedPathStatusCodes),
    Fabrics(FabricsStatus),
}

impl<S: StatusCodeSet> From<S> for GeneralStatus {
    fn from(s: S) -> Self {
        StatusCodeSet::into_generic(s)
    }
}

/// Indicates command data direction.
#[repr(C)]
#[derive(Copy, Clone, Ord, PartialOrd, Eq, PartialEq, Debug)]
pub enum CommandDataDirection {
    None = 0,
    Write = 1,
    Read = 2,
    Bidirectional = 3,
}

#[repr(u8)]
#[derive(
    Copy, Clone, Ord, PartialOrd, Eq, PartialEq, Debug, IntoBytes, Immutable, TryFromBytes,
)]
pub enum CommandSet {
    NvmIo = 0,
    KeyValue = 1,
    ZonedNameSpace = 2,
    SubsystemMemory = 3,
    ComputationalPrograms = 4,
}

impl CommandDataDirection {
    pub fn from_u8(value: u8) -> Self {
        match value & 0x3 {
            0 => CommandDataDirection::None,
            1 => CommandDataDirection::Write,
            2 => CommandDataDirection::Read,
            3 => CommandDataDirection::Bidirectional,
            _ => unreachable!(),
        }
    }

    /// Indicates whether the controller must receive data before command execution begins.
    pub fn inbound(self) -> bool {
        match self {
            CommandDataDirection::Write | CommandDataDirection::Bidirectional => true,
            CommandDataDirection::Read | CommandDataDirection::None => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn completion_status_layout() {
        let cs = CompletionStatus::new_simple(NvmeCommandStatus::InvalidQueueID);
        assert_eq!((cs.0 >> 1) as u8, NvmeCommandStatus::InvalidQueueID as u8);
        assert_eq!((cs.0 >> 9) & 0b111, 1);
    }

    #[test]
    fn completion_status_layout_lba() {
        let cs = CompletionStatus::new_simple(NvmeGenericStatus::LbaOutOfRange);
        assert_eq!((cs.0 >> 1) as u8, NvmeGenericStatus::LbaOutOfRange as u8);
        assert_eq!((cs.0 >> 9) & 0b111, 0);
    }
}

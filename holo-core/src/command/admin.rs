use zerocopy::{Immutable, IntoBytes, KnownLayout, TryFromBytes};

pub(crate) mod features;
pub(crate) mod identify;
pub mod log_page;

#[holo_macros::command_set(pub(crate) ADMIN_COMMAND_MANIFEST)]
#[repr(u8)]
#[derive(
    Debug,
    PartialEq,
    Eq,
    Clone,
    Copy,
    Ord,
    PartialOrd,
    TryFromBytes,
    KnownLayout,
    Immutable,
    IntoBytes,
)]
#[expect(unused)]
pub(crate) enum AdminCommand {
    DeleteIoSubmissionQueue = 0x00,
    CreateIoSubmissionQueue = 0x01,
    #[cmd]
    GetLogPage = 0x02,
    DeleteIoCompletionQueue = 0x04,
    CreateIoCompletionQueue = 0x05,
    #[cmd]
    Identify = 0x06,
    Abort = 0x08,
    SetFeatures = 0x9,
    #[cmd]
    GetFeatures = 0xA,
    AsyncEventReq = 0xc,
    NamespaceManagement = 0xd,
    FirmwareCommit = 0x10,
    FirmwareImageDownload = 0x11,
    DeviceSelfTest = 0x14,
    NamespaceAttachment = 0x15,
    KeepAlive = 0x18,
    DirectiveSend = 0x19,
    DirectiveReceive = 0x1a,
    VirtualizationManagement = 0x1c,
    NvmeMiSend = 0x1d,
    NvmeMiReceive = 0x1e,
    CapacityManagement = 0x20,
    DiscoveryInformationManagement = 0x21,
    FabricZoningReceive = 0x22,
    Lockdown = 0x24,
    FabricZoningLookup = 0x25,
    ClearExportedNvmResourceConfig = 0x28,
    FabricZoningSend = 0x29,
    CreateExportedNvmSubsystem = 0x2A,
    ManageExportedNvmSubsystem = 0x2d,
    ManageExportedNamespace = 0x31,
    ManageExportedPort = 0x35,
    CrossControllerReset = 0x38,
    SendDiscoveryLogPage = 0x39,
    TrackSend = 0x3d,
    TrackReceive = 0x3e,
    MigrationSend = 0x41,
    MigrationReceive = 0x42,
    ControllerDataQueue = 0x45,
    DoorbellBufferConfig = 0x7c,
    Fabrics = 0xf7,
    FormatNvm = 0x80,
    SecuritySend = 0x81,
    SecurityReceive = 0x82,
    Sanitize = 0x84,
    LoadProgram = 0x85,
    GetLbaStatus = 0x86,
    ProgramActivationManagement = 0x88,
    MemoryRangeSetManagement = 0x89,
    SanitizeNamespace = 0x8c,
}

use bitfield::bitfield;
use bitflags::{Flags, bitflags};
use holo_common::command::SubmissionQueueEntry;
use zerocopy::{Immutable, IntoBytes, TryFromBytes};

#[repr(u8)]
#[allow(unused)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, TryFromBytes)]
pub(crate) enum FeatureId {
    Arbitration = 1,
    PowerManagement = 2,
    TemperatureThreshold = 4,
    VolatileWriteCache = 6,
    NumberQueues = 7,
    InterruptCoalescing = 8,
    InterruptVectorConfiguration = 9,
    AsyncEventConfiguration = 0xb,
    AutonomousPowerStateConfiguration = 0xc,
    HostMemoryBuffer = 0xd,
    Timestamp = 0xe,
    KeepAliveTimer = 0xf,
    HostControlledThermalManagement = 0x10,
    NonOperationalPowerStateConfig = 0x11,
    ReadRecoveryLevelConfig = 0x12,
    PredictableLatencyModeConfig = 0x13,
    PredictableLatencyModeWindow = 0x14,
    HostBehaviourSupport = 0x16,
    SanitizeConfig = 0x17,
    EnduranceGroupEventConfiguration = 0x18,
    IoCommandSetProfile = 0x19,
    SpinupControl = 0x1a,
    PowerLossSignalling = 0x1b,
    FlexableDataPlacement = 0x1d,
    FlexableDataPlacementEvents = 0x1e,
    NamespaceAdminLabel = 0x1f,
    ControllerDataQueue = 0x21,
    ConfigurableDevicePersonality = 0x22,
    PowerLimit = 0x23,
    PowerThreshold = 0x24,
    PowerMeasurement = 0x25,
    EmbeddedManagementControllerAddress = 0x78,
    HostManagementAgentAddress = 0x79,
    EnhancedControllerMetadata = 0x7d,
    NamespaceMetadata = 0x7e,
    SoftwareProgressMarker = 0x80,
    HostIdentifier = 0x81,
    ReservationNotificationMask = 0x82,
    ReservationPersistence = 0x83,
    NamespaceWriteProtectionConfig = 0x84,
    BootPartitionWriteConfig = 0x85,
}

impl FeatureId {
    /// Fetches the [FeatureId] from the [SubmissionQueueEntry] and whether the "save" bit is set.
    pub fn try_from_cqe(cqe: &SubmissionQueueEntry) -> Option<(Self, bool)> {
        let t = cqe.dword_10[0];
        let bytes = t.to_le_bytes();
        let feat: Self = zerocopy::try_transmute!(bytes[0]).ok()?;
        let save = bytes[3] >> 7 != 0;
        Some((feat, save))
    }
}

#[repr(C)]
#[derive(Clone, Copy, PartialEq, Eq, Debug, TryFromBytes, Immutable, IntoBytes)]
pub(crate) struct HostBehaviourSupport {
    pub(crate) advanced_command_retry_enable: bool,
    pub(crate) extended_telemetry_data_area_4_supported: bool,
    pub(crate) lba_format_extension_enable: bool,
    pub(crate) host_dispersed_namespace_support: bool,
    pub(crate) copy_descriptors_used: CopyDescriptorFormatsEnable,
}

impl Feature for HostBehaviourSupport {
    fn is_sane(&self) -> bool {
        !self.copy_descriptors_used.contains_unknown_bits()
    }

    /// Checks that all usable fields have been fetched and that no values
    fn try_close(mut self) -> Result<(), ()> {
        self.copy_descriptors_used.set(
            CopyDescriptorFormatsEnable::IGNORE_1 | CopyDescriptorFormatsEnable::IGNORE_0,
            false,
        );

        // RustRover is throwing an erroneous error here.
        // Apparently `bool` doesnt implement `Immutable`
        match zerocopy::IntoBytes::as_bytes(&mut self)
            .iter()
            .find(|&&b| b != 0)
        {
            Some(_) => Err(()),
            None => Ok(()),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, TryFromBytes, Immutable, IntoBytes)]
#[repr(transparent)]
pub(crate) struct CopyDescriptorFormatsEnable(u16);

bitflags! {
    impl CopyDescriptorFormatsEnable: u16 {
        const IGNORE_0 = 1 << 0;
        const IGNORE_1 = 1 << 1;
        const COPY_DESCRIPTOR_FORMAT_2_ENABLE = 1 << 2;
        const COPY_DESCRIPTOR_FORMAT_3_ENABLE = 1 << 3;
        const COPY_DESCRIPTOR_FORMAT_4_ENABLE = 1 << 4;
    }
}

pub(crate) trait Feature: Sized + IntoBytes + Immutable {
    fn is_sane(&self) -> bool;

    fn try_close(mut self) -> Result<(), ()> {
        // RustRover is throwing an erroneous error here.
        // Apparently `bool` doesnt implement `Immutable`
        match zerocopy::IntoBytes::as_bytes(&mut self)
            .iter()
            .find(|&&b| b != 0)
        {
            Some(_) => Err(()),
            None => Ok(()),
        }
    }
}

pub(crate) const FEATURES_MANIFEST: [FeaturesManifestEntry; 256] = {
    let mut base = [FeaturesManifestEntry::empty(); _];

    base[FeatureId::HostBehaviourSupport as usize] = FeaturesManifestEntry::from_bits_truncate(
        FeaturesManifestEntry::SUPPORTED.bits()
            | FeaturesManifestEntry::NAMESPACE_CAPABILITY_CHANGE.bits()
            | FeaturesManifestEntry::CONTROLLER_SCOPE.bits(),
    );

    base
};

#[derive(Copy, Clone, PartialEq, Eq, IntoBytes, Immutable)]
pub(crate) struct FeaturesManifestEntry(u32);

bitflags! {
    impl FeaturesManifestEntry: u32 {
        const SUPPORTED = 1 << 0;
        const USER_DATA_CONTENT_CHANGE = 1 << 1;
        const NAMESPACE_CAPABILITY_CHANGE = 1 << 2;
        const NAMESPACE_INVENTORY_CHANGE = 1 << 3;
        const CONTROLLER_CAPABILITY_CHANGE = 1 << 4;
        const UUID_SELECTION_SUPPPORTED = 1 << 19;
        const NAMESPACE_SCOPE = 1 << 20;
        const CONTROLLER_SCOPE = 1 << 21;
        const NVM_SET_SCOPE = 1 << 22;
        const ENDURANCE_GROUP_SCOPE = 1 << 23;
        const DOMAIN_SCOPE = 1 << 24;
        const NVM_SUBSYSTEM_SCOPE = 1 << 25;
        const CONTROLLER_DATA_QUEUE = 1 << 26;
    }
}

pub(crate) struct ArbitrationArgs {
    pub(crate) burst_size: u8,
}

impl ArbitrationArgs {
    pub(crate) fn new(sqe: &SubmissionQueueEntry) -> Self {
        bitfield! {
            struct ArbitrationRaw(u32);
            burst_size, _: 2,0;
        }

        let r = ArbitrationRaw(sqe.dword_10[1]);
        Self {
            burst_size: 1 << r.burst_size(),
        }
    }
}

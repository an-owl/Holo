use crate::nvm::command::{CompletionStatus, NvmeCommandStatus, SubmissionQueueEntry};
use bitflags::{Flags, bitflags};
use std::sync::atomic::Ordering;
use tracing::{debug, error, instrument, warn};
use zerocopy::{Immutable, IntoBytes, TryFromBytes};

#[repr(u8)]
#[allow(unused)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, TryFromBytes)]
pub(super) enum FeatureId {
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
    advanced_command_retry_enable: bool,
    extended_telemetry_data_area_4_supported: bool,
    lba_format_extension_enable: bool,
    host_dispersed_namespace_support: bool,
    copy_descriptors_used: CopyDescriptorFormatsEnable,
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

trait Feature: Sized + IntoBytes + Immutable {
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

#[instrument(skip(cx, data))]
pub(super) fn set_features(
    cx: &super::AdminCommandProcessor,
    feature: FeatureId,
    save: bool,
    data: Vec<Box<[u8]>>,
) -> CompletionStatus {
    let data_len = data.iter().map(|e| e.len()).sum::<usize>();
    if data_len != 512 {
        warn!("Unexpected SetFeatures data length: {data_len}, expected 512 bytes");
    }
    if save {
        error!("Save bit was set");
        return CompletionStatus::new_simple(NvmeCommandStatus::FeatureIdentifierNotSavable);
    }

    debug!("Setting {feature:?}");
    match feature {
        FeatureId::Arbitration => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::PowerManagement => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::TemperatureThreshold => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::VolatileWriteCache => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::NumberQueues => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::InterruptCoalescing => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::InterruptVectorConfiguration => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::AsyncEventConfiguration => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::AutonomousPowerStateConfiguration => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::HostMemoryBuffer => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::Timestamp => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::KeepAliveTimer => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::HostControlledThermalManagement => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::NonOperationalPowerStateConfig => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::ReadRecoveryLevelConfig => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::PredictableLatencyModeConfig => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::PredictableLatencyModeWindow => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::HostBehaviourSupport => {
            let Some(ctl) = cx.0.controller.upgrade() else {
                panic!("Controller vanished")
            };

            let mut args_raw = [0u8; size_of::<HostBehaviourSupport>()];
            for (&src, dst) in data.iter().flatten().zip(args_raw.iter_mut()) {
                *dst = src;
            }

            let args: Result<HostBehaviourSupport, _> = zerocopy::try_transmute!(args_raw);
            match args {
                Ok(mut args) => {
                    if args.is_sane() {
                        debug!("{args:?}");
                        let acre = std::mem::take(&mut args.advanced_command_retry_enable);
                        if args.try_close().is_err() {
                            return CompletionStatus::new_simple(
                                NvmeCommandStatus::FeatureNotChangeable,
                            );
                        }

                        ctl.state
                            .advanced_command_retry
                            .store(acre, Ordering::Relaxed);

                        CompletionStatus::success()
                    } else {
                        error!("Args not sane, returning error");
                        CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
                    }
                }

                Err(_) => CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable),
            }
        }
        FeatureId::SanitizeConfig => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::EnduranceGroupEventConfiguration => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::IoCommandSetProfile => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::SpinupControl => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::PowerLossSignalling => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::FlexableDataPlacement => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::FlexableDataPlacementEvents => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::NamespaceAdminLabel => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::ControllerDataQueue => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::ConfigurableDevicePersonality => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::PowerLimit => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::PowerThreshold => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::PowerMeasurement => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::EmbeddedManagementControllerAddress => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::HostManagementAgentAddress => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::EnhancedControllerMetadata => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::NamespaceMetadata => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::SoftwareProgressMarker => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::HostIdentifier => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::ReservationNotificationMask => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::ReservationPersistence => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::NamespaceWriteProtectionConfig => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
        FeatureId::BootPartitionWriteConfig => {
            CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable)
        }
    }
}

pub(super) const FEATURES_MANIFEST: [FeaturesManifestEntry; 256] = {
    let mut base = [FeaturesManifestEntry::empty(); _];

    base[FeatureId::HostBehaviourSupport as usize] = FeaturesManifestEntry::from_bits_truncate(
        FeaturesManifestEntry::SUPPORTED.bits()
            | FeaturesManifestEntry::NAMESPACE_CAPABILITY_CHANGE.bits()
            | FeaturesManifestEntry::CONTROLLER_SCOPE.bits(),
    );

    base
};

#[derive(Copy, Clone, PartialEq, Eq, IntoBytes, Immutable)]
pub(super) struct FeaturesManifestEntry(u32);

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

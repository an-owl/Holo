use crate::nvm::controller::ControllerId;
use bitfield::{bitfield_bitrange, bitfield_fields};
use bitflags::bitflags;
use holo_common::command::SubmissionQueueEntry;
use holo_common::string::Pstr;
use std::num::*;
use zerocopy::{Immutable, IntoBytes, TryFromBytes};

#[derive(Debug, Copy, Clone)]
#[expect(unused)]
pub struct IdentifyArgs {
    pub cns: IdentifyPage, // sqe pos = 40
    pub cid: ControllerId,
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
    pub(super) fn from_sqe(sqe: &SubmissionQueueEntry) -> Result<Self, u64> {
        let cns = zerocopy::try_transmute!(sqe.dword_10[0].as_bytes()[0]).map_err(|_| 40u64)?;
        Ok(Self {
            cns,
            cid: ControllerId(u16::from_le_bytes(
                sqe.dword_10[0].as_bytes()[2..4].try_into().unwrap(),
            )),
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
#[expect(unused)]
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

#[repr(u8)]
#[expect(unused)]
#[derive(Copy, Clone, Debug, TryFromBytes, IntoBytes)]
pub(super) enum CommandSetIdentifiers {
    Nvm = 0,
    KeyValue = 1,
    ZonedNamespace = 2,
    SubsystemLocalMemory = 3,
    ComputationalPrograms = 4,
}

#[repr(C)]
#[derive(Clone, IntoBytes, Immutable)]
pub(super) struct IdentifyCtl {
    id: PciId,
    serial_number: Pstr<20>,
    model_number: Pstr<40>,
    firmware_revision: Pstr<8>,
    recommended_arbitration_burst: u8,
    ieee_oui_id: [u8; 3],
    multi_path_cap: MultiPathCapabilities,
    max_data_transfer_size: u8,
    controller_id: ControllerId,
    nvme_version: u32,
    rtd3_resume_latency: Option<NonZeroU32>,
    rtd3_entry_latency: Option<NonZeroU32>,
    optional_async_events: OptionalAsyncEvents,
    controller_attr: ControllerAttrs,
    read_recovery_levels: u16,
    boot_partition_capabilities: u8,
    _reserved: u8,
    nvm_subsystem_shutdown_latency: u32,
    _reserved2: [u8; 2],
    power_loss_signalling: u8,
    controller_type: ControllerType,
    fru_globally_unique_id: Unaligned128,
    command_retry_delay_1: u16,
    command_retry_delay_2: u16,
    command_retry_delay_3: u16,
    controller_reachability_capabilities: ControllerReachability,

    // These the controller_instance* fields are used to difference between controller sessions.
    controller_instance_uniquer: Option<NonZeroU8>,
    controller_instance_random_number: Option<NonZeroU64>,
    _reserved3: [u8; 96],

    // NVMe-MI stuff (unused)
    _reserved_nvme_mi: [u8; 13],
    nvme_subsys_report: NvmeSubsysReport,
    vpd_write_cycle_info: u8,
    mi_endpoint_capabilities: u8,

    admin_command_set_attrs: AdminCommandSetAttrs,
    io_command_set_attrs: NvmCommandSetAttributes,
    fabrics_specific: FabricsSpecific,
    power_state_descriptors: [[u8; 32]; 32],
    vendor_specific: [u8; 1024],
}

impl IdentifyCtl {
    pub const fn new(
        id: PciId,
        ctl_id: ControllerId,
        subsys_nqn: crate::NvmeQualifiedName,
    ) -> Self {
        let serial_number = match option_env!("HOLO_SERIAL") {
            Some(serial_number) => serial_number,
            None => "0",
        };

        Self {
            id,
            serial_number: Pstr::new_from_str(serial_number),
            model_number: Pstr::new_from_str("Holo"),
            firmware_revision: Pstr::new_from_str(env!("CARGO_PKG_VERSION")),
            // I have no particular rationale for this value.
            recommended_arbitration_burst: 2,
            ieee_oui_id: [0, 0, 0],
            multi_path_cap: MultiPathCapabilities::from_bits_retain(
                MultiPathCapabilities::MULTI_PORT.bits()
                    | MultiPathCapabilities::MULTI_CONTROLLERS.bits(),
            ),
            // Maximum amount of data that can be transferred using TCP
            // todo: review for RDMA
            max_data_transfer_size: 32, // `1 << max_data_transfer_size` == actual
            controller_id: ctl_id,
            nvme_version: super::super::super::properties::constants::NVME_VERSION,
            rtd3_resume_latency: None,
            rtd3_entry_latency: None,
            optional_async_events: OptionalAsyncEvents::empty(),
            controller_attr: ControllerAttrs::HOST_ID_SUPPORT,
            read_recovery_levels: 0,
            boot_partition_capabilities: 0,
            _reserved: 0,
            nvm_subsystem_shutdown_latency: 0,
            _reserved2: [0; _],
            power_loss_signalling: 0,
            controller_type: ControllerType::IoController,
            fru_globally_unique_id: Unaligned128::new(0),
            command_retry_delay_1: 5,    // 0.5s
            command_retry_delay_2: 10_0, // 10s
            command_retry_delay_3: 30_0, // 30s
            controller_reachability_capabilities: ControllerReachability::empty(),
            controller_instance_uniquer: None,
            controller_instance_random_number: None,
            _reserved3: [0; _],
            _reserved_nvme_mi: [0; _],
            nvme_subsys_report: NvmeSubsysReport::empty(),
            // Bit 7 == present
            vpd_write_cycle_info: 0,
            mi_endpoint_capabilities: 0,
            admin_command_set_attrs: AdminCommandSetAttrs::new(),
            io_command_set_attrs: NvmCommandSetAttributes::new(subsys_nqn),
            fabrics_specific: FabricsSpecific::new(),
            power_state_descriptors: [[0; _]; _],
            vendor_specific: [0; _],
        }
    }

    pub(super) fn transmute(self) -> [u8; 4096] {
        // SAFETY: [u8;4096] has no invalid variants
        // We cannot use IntoBytes here because Option<NonZeroUN> does not implement Immutable.
        unsafe { std::mem::transmute(self) }
    }
}

#[repr(C)]
#[derive(Clone, IntoBytes, Immutable)]
struct AdminCommandSetAttrs {
    // Admin command set attributes & controller capabilities
    optional_command_support: OptionalAdminCommands,
    abort_limit: u8,               // zero based
    async_event_request_limit: u8, // zero based
    firmware_updates: FirmwareUpdates,
    log_page_attrs: LogPageAttrs,
    error_log_page_entries: u8, // zero based
    number_of_power_states: u8,

    // `true` indicates common command format, `false` indicates vendor defined format
    admin_vendor_specific_command_config: bool,
    autonomous_power_state_transition_support: bool,

    warning_composite_temp_threshold: u16,
    critical_composite_temp_threshold: u16,

    maximum_time_for_firmware_activation: Option<NonZeroU16>,
    // memory only
    host_memory_buffer_preferred_size: Option<NonZeroU32>,
    host_memory_buffer_min_size: u32,
    total_nvm_capacity: Unaligned128,
    unallocated_nvm_capacity: Unaligned128,
    replay_protected_memory_block_support: ReplayProtectedMemoryBuffer,
    extended_self_test_time: u16,
    device_self_test_options: SelfTestOptions,
    firmware_update_granularity: u8,
    // I have no idea what the values of this field does.
    keep_alive_support: u16,
    // This is a boolean value
    host_controlled_thermal_management: u16,
    min_therm_management_temp: Option<NonZeroU16>,
    max_therm_management_temp: Option<NonZeroU16>,
    sanitise_capabilities: SanitiseCapabilities,
    host_memory_buffer_min_descriptor_size: Option<NonZeroU32>,
    host_memory_buffer_max_descriptors: Option<NonZeroU16>,
    nvm_set_id_maximum: u16,
    endurance_group_id_maximum: u16,
    ana_transition_time: Option<NonZeroU8>,
    asymmetric_ns_access_cap: AsymmetricNsAccessCap,
    ana_group_id_max: Option<NonZeroU32>,
    num_ana_groups_id: u32,
    persistent_event_log_size: u32,
    domain_id: u16,
    key_per_io: PerKeyIo,
    _reserved4: u8,
    // NVMe 2.1 requires this to be non-zero when supported
    max_time_for_firmware_activation_without_reset: Option<NonZeroU16>,
    _reserved5: [u8; 6],
    max_endurance_group_capacity: Unaligned128,
    temp_threshold_hysteresis_attr: Option<NonZeroU8>,
    max_unlimited_power_attributes: UnlimitedPowerScale,
    command_quiesce_time: Option<NonZeroU16>,
    configurable_personality_attr: u16,
    max_unlimited_power: u16,
    interval_power_measurement_sample_rate: u16,
    max_stop_measurement_time: u16,
    _reserved6: [u8; 116],
}

impl AdminCommandSetAttrs {
    const fn new() -> Self {
        Self {
            optional_command_support: OptionalAdminCommands::empty(),
            // 0 == Maximum -> aborts are semi-immediate and use internal messaging.
            // No theoretical limit is defined
            abort_limit: u8::MAX,
            // Actual = 16
            // This uses messaging too but its more efficient to use a fixed count,
            // due to queueing limitations.
            async_event_request_limit: 15,

            // The number of firmware slots must be set when this is enabled.
            firmware_updates: FirmwareUpdates::empty(),
            log_page_attrs: LogPageAttrs::empty(),
            // One
            error_log_page_entries: 0,
            // One
            number_of_power_states: 0,
            // Spec defined format
            admin_vendor_specific_command_config: true,
            autonomous_power_state_transition_support: false,

            // todo: Make configurable, fetch the actual properties from the CPU.
            // At compile time, or runtime?
            // 90C
            warning_composite_temp_threshold: 363,
            // 95C
            critical_composite_temp_threshold: 368,

            // None is undefined
            maximum_time_for_firmware_activation: None,

            host_memory_buffer_preferred_size: None,
            host_memory_buffer_min_size: 0,
            total_nvm_capacity: Unaligned128::new(0),
            unallocated_nvm_capacity: Unaligned128::new(0),
            replay_protected_memory_block_support: ReplayProtectedMemoryBuffer::not_supported(),
            extended_self_test_time: 0,
            device_self_test_options: SelfTestOptions::empty(),
            firmware_update_granularity: 0,

            // I thought the granularity was already 500ms
            // fixme I suppose
            keep_alive_support: 5,

            host_controlled_thermal_management: 0,
            min_therm_management_temp: None,
            max_therm_management_temp: None,
            sanitise_capabilities: SanitiseCapabilities::empty(),
            host_memory_buffer_min_descriptor_size: None,
            host_memory_buffer_max_descriptors: None,
            nvm_set_id_maximum: 0,
            endurance_group_id_maximum: 0,
            ana_transition_time: None,
            asymmetric_ns_access_cap: AsymmetricNsAccessCap::empty(),
            ana_group_id_max: None,
            num_ana_groups_id: 0,
            persistent_event_log_size: 0,
            // todo: Currently all entities are in domain `0`
            domain_id: 0,

            key_per_io: PerKeyIo::empty(),
            _reserved4: 0,
            max_time_for_firmware_activation_without_reset: None,
            _reserved5: [0; _],
            max_endurance_group_capacity: Unaligned128::new(0),
            temp_threshold_hysteresis_attr: None,
            max_unlimited_power_attributes: UnlimitedPowerScale::NotSupported,
            command_quiesce_time: None,
            configurable_personality_attr: 0,
            max_unlimited_power: 0,
            interval_power_measurement_sample_rate: 0,
            max_stop_measurement_time: 0,
            _reserved6: [0; _],
        }
    }
}

#[repr(C)]
#[derive(Clone, IntoBytes, Immutable)]
struct NvmCommandSetAttributes {
    sq_ent_size: QueueEntSize,
    cq_ent_size: QueueEntSize,
    max_outstanding_commands: u16,
    number_of_namespaces: u32,
    optional_command_support: OptionalNvmCommandSupport,
    fused_operation_support: u16,
    format_nvm_attributes: FormatNvmAttributes,
    volatile_write_cache: Option<NonZeroU8>,
    atomic_write_unit_normal: u16,
    atomic_write_unit_power_fail: u16,
    io_command_set_vendor_specific_command_config: bool,
    namespace_write_protection_capabilities: NsWriteProtectionCap,
    atomic_compare_and_write_unit: u16, // prob change to Option<NonZero16>
    copy_descriptor_formats_supported: u16, // just a bitmask only bits 0..=4 are defined.
    sgl_support: SglSupport,
    max_number_of_allowed_namespaces: u32,
    max_domain_namespace_attachments: Unaligned128,
    max_io_controller_namespace_attachments: u32,
    optimal_aggregated_queue_depth: u32,
    recommended_host_initiated_refresh_interval: u8,
    host_initiated_refresh_time: Option<NonZeroU8>,
    controller_max_memory_range_tracking_descriptors: Option<NonZeroU16>,
    nvm_subsys_max_memory_range_tracking_descriptors: Option<NonZeroU16>,
    min_memory_range_tracking_granularity: Option<NonZeroU8>,
    max_memory_range_tracking_granularity: Option<NonZeroU8>,
    tracking_attributes: TrackingAttributes,
    _reserved1: u8,
    max_controller_user_data_migration_queues: Option<NonZeroU16>,
    max_nvm_subsystem_user_data_migration_queues: Option<NonZeroU16>,
    max_cdq_memory_ranges: Option<NonZeroU16>,
    nvm_subsys_cdq_memory_ranges: Option<NonZeroU16>,
    max_controller_data_queue_prp_count: Option<NonZeroU16>,
    _reserved2: [u8; 180],
    nvm_subsys_nqn: crate::NvmeQualifiedName,
    _reserved3: [u8; 768],
}

impl NvmCommandSetAttributes {
    const fn new(subsys_nqn: crate::NvmeQualifiedName) -> Self {
        Self {
            sq_ent_size: QueueEntSize::new(6, 6),
            cq_ent_size: QueueEntSize::new(4, 4),
            max_outstanding_commands: 64,
            number_of_namespaces: u32::MAX - 1, // This is set to one less than the broadcast value.
            optional_command_support: OptionalNvmCommandSupport::empty(),
            fused_operation_support: 0,
            format_nvm_attributes: FormatNvmAttributes::empty(),
            volatile_write_cache: None,

            // I dont think these values are correct, whatever
            // fixme
            atomic_write_unit_normal: 512,
            atomic_write_unit_power_fail: 512,

            // Use default vendor specific command format
            io_command_set_vendor_specific_command_config: true,
            namespace_write_protection_capabilities: NsWriteProtectionCap::empty(),
            atomic_compare_and_write_unit: 0,
            copy_descriptor_formats_supported: 0,
            sgl_support: SglSupport::from_bits_retain(
                SglSupport::SGL_WITHOUT_ALIGN.bits()
                    | SglSupport::TRANSPORT_DATA_BLOCK_DESCRIPTOR.bits(),
            )
            .set_descriptor_threshold(1),

            // This must be equal to or less than `number_of_namespaces`
            // Or 0 when ANA is disabled (indicates that MNAN = NN)
            max_number_of_allowed_namespaces: u32::MAX - 1,
            max_domain_namespace_attachments: Unaligned128::new(0),
            max_io_controller_namespace_attachments: 0,
            optimal_aggregated_queue_depth: 32,
            recommended_host_initiated_refresh_interval: 0,
            host_initiated_refresh_time: None,
            controller_max_memory_range_tracking_descriptors: None,
            nvm_subsys_max_memory_range_tracking_descriptors: None,
            min_memory_range_tracking_granularity: None,
            max_memory_range_tracking_granularity: None,
            tracking_attributes: TrackingAttributes::empty(),
            _reserved1: 0,
            max_controller_user_data_migration_queues: None,
            max_nvm_subsystem_user_data_migration_queues: None,
            max_cdq_memory_ranges: None,
            nvm_subsys_cdq_memory_ranges: None,
            max_controller_data_queue_prp_count: None,
            _reserved2: [0; _],
            nvm_subsys_nqn: subsys_nqn,
            _reserved3: [0; _],
        }
    }
}

#[derive(Clone, IntoBytes, Immutable)]
#[repr(C)]
// Note: Not "Fabric" specific
struct FabricsSpecific {
    /// The value of field is multiplied by `16 bytes`
    io_command_capsule_size: u32,
    /// The value of field is multiplied by `16 bytes`
    io_response_capsule_size: u32,
    /// The value of field is multiplied by `16 bytes`
    in_capsule_io_data_offset: u16,
    fabrics_ctl_attrs: FabricsControllerAttrs,
    max_sgl_data_block_descriptor_limit: Option<NonZeroU8>,
    optional_command_support: OptionalFabricCommandSupport,
    discovery_controller_type: DiscoveryControllerType,
    cross_controller_reset_limit: Option<NonZeroU8>,
    _reserved: [u8; 240],
}

impl FabricsSpecific {
    const fn new() -> Self {
        Self {
            io_command_capsule_size: 4,
            io_response_capsule_size: 1,
            in_capsule_io_data_offset: 0,
            fabrics_ctl_attrs: FabricsControllerAttrs::DYNAMIC_CONTROLLER_MODEL_SUPPORT,
            max_sgl_data_block_descriptor_limit: None,
            optional_command_support: OptionalFabricCommandSupport::empty(),
            discovery_controller_type: DiscoveryControllerType::DiscoveryTypeNotReported,
            cross_controller_reset_limit: None,
            _reserved: [0; _],
        }
    }
}

#[repr(C)]
#[derive(Clone, IntoBytes, Immutable)]
pub struct PciId(pub u16, pub u16);

impl std::fmt::Display for PciId {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> Result<(), std::fmt::Error> {
        write!(f, "{:x}:{:x}", self.0, self.1)
    }
}

#[repr(transparent)]
#[derive(Copy, Clone, Debug, IntoBytes, Immutable)]
struct MultiPathCapabilities(u8);

#[derive(Copy, Clone, Debug, IntoBytes, Immutable)]
#[repr(transparent)]
struct OptionalAsyncEvents(u32);

#[derive(Copy, Clone, Debug, IntoBytes, Immutable)]
#[repr(transparent)]
struct ControllerAttrs(u32);

#[derive(Copy, Clone, Debug, IntoBytes, Immutable)]
#[repr(transparent)]
struct ControllerReachability(u8);

#[derive(Copy, Clone, Debug, IntoBytes, Immutable)]
#[repr(transparent)]
struct NvmeSubsysReport(u8);

#[derive(Copy, Clone, Debug, IntoBytes, Immutable)]
#[repr(transparent)]
struct OptionalAdminCommands(u16);

#[derive(Copy, Clone, Debug, IntoBytes, Immutable)]
#[repr(transparent)]
struct FirmwareUpdates(u8);

impl FirmwareUpdates {
    /// Sets the number of firmware slots to `count`
    ///
    /// # Panics
    ///
    /// Only values in the range `1..=7` are allowed, any others will panic.
    #[expect(unused)]
    const fn set_firmware_slots(self, count: u8) -> Self {
        assert!(count > 0, "invalid firmware slots");
        assert!(count < 8, "invalid firmware slots");
        let t = self.0 & 0b1110;
        Self(t | (count << 1))
    }
}

#[derive(Copy, Clone, Debug, IntoBytes, Immutable)]
#[repr(transparent)]
struct LogPageAttrs(u8);

#[derive(Copy, Clone, Debug, IntoBytes, Immutable)]
#[repr(transparent)]
struct SelfTestOptions(u8);

#[derive(Copy, Clone, Debug, IntoBytes, Immutable)]
#[repr(transparent)]
struct SanitiseCapabilities(u32);

#[derive(Copy, Clone, Debug, IntoBytes, Immutable)]
#[repr(transparent)]
struct AsymmetricNsAccessCap(u8);

#[derive(Copy, Clone, Debug, IntoBytes, Immutable)]
#[repr(transparent)]
struct PerKeyIo(u8);

#[derive(Copy, Clone, Debug, IntoBytes, Immutable)]
#[repr(transparent)]
struct OptionalNvmCommandSupport(u16);

#[derive(Copy, Clone, Debug, IntoBytes, Immutable)]
#[repr(transparent)]
struct FormatNvmAttributes(u8);

#[derive(Copy, Clone, Debug, IntoBytes, Immutable)]
#[repr(transparent)]
struct NsWriteProtectionCap(u8);

#[derive(Copy, Clone, Debug, IntoBytes, Immutable)]
#[repr(transparent)]
struct SglSupport(u32);

impl SglSupport {
    const fn set_descriptor_threshold(mut self, threshold: u8) -> Self {
        self.0 &= !((u8::MAX as u32) << 8);
        Self(self.0 | (threshold as u32) << 8)
    }
}

#[derive(Copy, Clone, Debug, IntoBytes, Immutable)]
#[repr(transparent)]
struct TrackingAttributes(u8);

#[derive(Copy, Clone, Debug, IntoBytes, Immutable)]
#[repr(transparent)]
struct FabricsControllerAttrs(u8);

#[derive(Copy, Clone, Debug, IntoBytes, Immutable)]
#[repr(transparent)]
struct OptionalFabricCommandSupport(u16);

bitflags! {
    impl MultiPathCapabilities: u8 {
        const MULTI_PORT = 1 << 0;
        const MULTI_CONTROLLERS = 1 << 1;
        const SR_IOV = 1 << 2;
        const ASYNC_NS_ASS_REPORTING = 1 << 3;
    }

    impl OptionalAsyncEvents: u32 {
        const ATTACHED_NS_ATTR = 1 << 8;
        const FIRMWARE_ACTIVATION = 1 << 9;
        const ASYNC_LNS_ACCESS_CHANGE = 1 << 11;
        const PREDICTABLE_LATENCY_EVENT_AGG_LOG = 1 << 12;
        const LBA_STATUS_INFO_ALERT = 1 << 13;
        const ENDURANCE_GROUP_EVENT_AGG_LOG = 1 << 14;
        const NORMAL_NVM_SUBSYSTEM_SHUTDOWN = 1 << 15;
        const TEMP_THRESHOLD_HYSTERESIS_RECOVERY = 1 << 16;
        const REACHABILITY_GROUP_CHANGE = 1 << 17;
        const ALLOCATED_NS_ATTR = 1 << 19;
        const CROSS_CONTROLLER_RESET_COMPLETION = 1 << 20;
        const LOST_HOST_COMMUNICATION = 1 << 21;
        const ZONE_DESCRIPTOR_CHANGE = 1 << 27;
        const DICSOVERY_LOG_PAGE_CHANGE = 1 << 31;
    }

    impl ControllerAttrs: u32 {
        const HOST_ID_SUPPORT = 1 << 0;
        const NON_OPERATIONAL_POWER_PERMISSIVE = 1 << 1;
        const NVM_SETS = 1 << 2;
        const READ_RECOVERY_LEVELS = 1 << 3;
        const ENDURANCE_GROUPS = 1 << 4;
        const PREDICTABLE_LATENCY_MODE = 1 << 5;
        const TRAFFIC_BASED_KEEP_ALIVE = 1 << 6;
        const NS_GRANULARITY = 1 << 7;
        const SQ_ASSOCIATIONS = 1 << 8;
        const UUID_LIST = 1 << 9;
        const MULTI_DOMAIN_SUBSYSTEM = 1 << 10;
        const FIXED_CAPACITY_MANAGEMENT = 1 << 11;
        const VARIABLE_CAPACITY_MANAGEMENT = 1 << 12;
        const DELETE_ENDURANCE_GROUP = 1 << 13;
        const DELETE_NVM_SET = 1 << 14;
        const EXTENDED_LBA_FORMATS = 1 << 15;
        const MDTS_AND_SIZE_LIMITS_EXCLUDE_METADATA = 1 << 16;
        const HMB_RESTRICT_NON_OPERATIONAL_POWER_STATE_ACCESS = 1 << 17;
        const RESERVATIONS_AND_HOST_INTERACTION = 1 << 18;
        const FLEXABLE_DATA_PLACEMENT = 1 << 19;
        const POWER_LIMIT_SUPPORT = 1 << 20;
        const POWER_MEASUREMENT_SUPPORT = 1 << 21;
    }

    impl ControllerReachability: u8 {
        const REACHABILITY_REPORTING_SUPPORTED = 1 << 0;
        const REACHABILIY_GROUP_ID_CHANGABLE = 1 << 1;
    }

    impl NvmeSubsysReport: u8 {
        const NVME_STORAGE_DEVICE = 1 << 0;
        const NVME_ENCLOSURE = 1 << 1;
    }

    impl OptionalAdminCommands: u16 {
        const SECURITY_TXRX = 1 << 0;
        const FORMAT_NVM = 1 << 1;
        const FIMRAWRE_DOWNLOAD = 1 << 2;
        const NAMESPACE_MANAGEMENT = 1 << 3;
        const DEVICE_SELF_TEST = 1 << 4;
        const DIRECTIVES = 1 << 5;
        const NVME_MI_TXRX = 1 << 6;
        const VIRTUALISATION_MANAGEMENT = 1 << 7;
        const DOORBELL_BUFFER_CONFIG = 1 << 8;
        const GET_LBA_STATUS_SUPPORTED = 1 << 9;
        const COMMAND_AND_FEATURE_LOCKDOWN = 1 << 10;
        const HOST_MANAGED_LIVE_MIGRATION = 1 << 11;
    }

    impl FirmwareUpdates: u8 {
        const FIRST_FIRMWARE_SLOT_READ_ONLY = 1 << 0;
        const FIRMWARE_ACTIVATION_WITHOUT_RESET = 1 << 4;
        const SUPPORT_MULTIPLE_UPDATE_DETECTION = 1 << 5;
    }

    impl LogPageAttrs: u8 {
        const SMART = 1 << 0;
        const COMMANDS_SUPPORT_AND_EFFECTS = 1 << 1;
        const LOG_PAGE_EXTENDED_DATA_SUPPORT = 1 << 2;
        const TELEMENTRY_SUPPORT = 1 << 3;
        const PERSISTENT_EVENT_SUPPORT = 1 << 4;
        const MISC_LOG_PAGE_SUPPORT = 1 << 5;
        const DATA_AREA_4_SUPPORT = 1 << 6;
    }

    impl SelfTestOptions: u8 {
        const SINGLE_DEVICE_SELF_TEST_OPERATION = 1 << 0;
        const HOST_INITATED_REFRESH_SUPPORT = 1 << 1;
    }

    impl SanitiseCapabilities: u32 {
        const CRYPTO_ERASE = 1 << 0;
        const BLOCK_ERASE = 1 << 1;
        const OVERWRITE = 1 << 2;
        const VERIFICATION = 1 << 3;
        const NAMESPACE_VERIFICATION = 1 << 4;
        const NO_DEALLOC_INHIBITED = 1 << 29;
        const MEDIA_NO_MODIFY = 1 << 30;
        const MODIFY_MEDIA = 1 << 31;
    }

    impl AsymmetricNsAccessCap: u8 {
        const REPORT_OPTIMISED_STATE = 1 << 0;
        const REPORT_NON_OPTIMISED_STATE = 1 << 1;
        const REPORT_INACCESSABLE_STATE = 1 << 2;
        const REOIRT_PERISTANT_LOSS_STATE = 1 << 3;
        const REPORT_CHANGE_STATE = 1 << 4;
        const GROUP_ID_LOCKED_WHEN_ATTACHED_SUPPORT = 1 << 6;
        const GROUP_SUPPORT = 1 << 7;
    }

    impl PerKeyIo: u8 {
        const KEY_PER_IO_SUPPORTED = 1 << 0;
        const KEY_PER_IO_SCOPE = 1 << 1;
    }

    impl OptionalNvmCommandSupport: u16 {
        const COMPARE_COMMAND = 1 << 0;
        const WRITE_UNCORRECTABLE_VARIANTS = 1 << 1;
        const DATASET_MANAGEMENT_SUPPORT = 1 << 2;
        const WRITE_ZEROES_SUPPORT = 1 << 3;
        const SAVE_AND_SELECT_FEATURE = 1 << 4;
        const RESERVATIONS_SUPPORT = 1 << 5;
        const TIMESTAMP_SUPPORT = 1 << 6;
        const VERIFY_SUPPORT = 1 << 7;
        const COPY_SUPPORT = 1 << 8;
        const NVM_COPY_SINGLE_ATOMICY = 1 << 9;
        const NVM_FAST_COPY = 1 << 10;
        const MAXIMUM_WRITE_ZEROS_WITH_DEALLOC = 1 << 11;
        const NAMESPACE_ZEROES_SUPPORT = 1 << 12;
    }

    impl FormatNvmAttributes: u8 {
        const FORMAT_NAMESPACE_SCOPE = 1 << 0;
        const SECURE_ERASE_NAMESPACE_SCOPE = 1 << 1;
        const CRYPTO_ERASE_SUPPORTED = 1 << 2;
        const FORMAT_NVM_BROADCAST_SUPPORT = 1 << 3;
    }

    impl NsWriteProtectionCap: u8 {
        const NO_WRITE_PROTECT_AND_WRITE_PROTECT = 1 << 0;
        const WRITE_PROTECT_UNTIL_POWER_CYCLE = 1 << 1;
        const PERMANENT_WRITE_PROTECT = 1 << 2;
    }

    impl SglSupport: u32 {
        const SGL_WITHOUT_ALIGN = 1 << 0;
        const SGL_WITH_ALIGN = 1 << 1;
        const KEYED_DATA_BLOCK_DESCRIPTOR = 1 << 2;
        const BIT_BUCKET = 1 << 16;
        const METADATA_BUFFER_ALIGNMENT = 1 << 17;
        const LEN_LARGER_THAN_DATA_TRANSFER_SUPPORTED = 1 << 18;
        const MPTR_DESCRIPTOR = 1 << 19;
        const ADDRESS_OFFSET_SUPPORTED = 1 << 20;
        const TRANSPORT_DATA_BLOCK_DESCRIPTOR = 1 << 21;
    }

    impl TrackingAttributes: u8 {
        const TRACK_HOST_MEMORY_CHANGES_SUPPORT = 1 << 0;
        const TRACK_USER_DATA_CHANGES_SUPPORT = 1 << 1;
        const MEMORY_RANGE_TRACKING_LEN = 1 << 2;
    }

    impl FabricsControllerAttrs: u8 {
        const DYNAMIC_CONTROLLER_MODEL_SUPPORT = 1 << 0;
        const NON_ZERO_NVM_SET_ID_SUPPORT = 1 << 1;
    }

    impl OptionalFabricCommandSupport: u16 {
        const DISCONNECT = 1 << 0;
    }
}

#[repr(u8)]
#[expect(unused)]
#[derive(Copy, Clone, Debug, IntoBytes, Immutable)]
enum ControllerType {
    IoController = 1,
    Discovery = 2,
    Admin = 3,
}

#[derive(Copy, Clone, Debug, IntoBytes, Immutable)]
struct ReplayProtectedMemoryBuffer(u32);

impl ReplayProtectedMemoryBuffer {
    const fn not_supported() -> ReplayProtectedMemoryBuffer {
        ReplayProtectedMemoryBuffer(0)
    }
}

bitfield_bitrange! {struct ReplayProtectedMemoryBuffer(u32)}

impl ReplayProtectedMemoryBuffer {
    bitfield_fields! {
        u32;
        set_num_replay_units, _: 2,0;
        set_auth_method, _: 5,3;
        set_total_size, _: 23,16;
        set_access_size, _: 31,24;
    }
}

#[derive(Copy, Clone, Debug, IntoBytes, Immutable)]
#[repr(transparent)]
struct QueueEntSize(u8);

impl QueueEntSize {
    const fn new(min: u8, max: u8) -> Self {
        assert!(min < 0x10);
        assert!(max < 0x10);

        Self(min | (max << 4))
    }
}

#[repr(C, align(8))]
#[derive(Clone, Debug, IntoBytes, Immutable)]
struct Unaligned128([u8; 16]);

impl Unaligned128 {
    const fn new(bytes: u128) -> Self {
        Self(bytes.to_be_bytes())
    }
}

impl From<u128> for Unaligned128 {
    fn from(value: u128) -> Self {
        Self::new(value)
    }
}

impl From<Unaligned128> for u128 {
    fn from(value: Unaligned128) -> Self {
        u128::from_le_bytes(value.0)
    }
}

#[repr(u8)]
#[expect(unused)]
#[derive(Copy, Clone, Debug, IntoBytes, Immutable)]
enum DiscoveryControllerType {
    DiscoveryTypeNotReported = 0,
    DDC = 1,
    DCD = 2,
}

#[repr(u8)]
#[expect(unused)]
#[derive(Copy, Clone, Debug, IntoBytes, Immutable)]
enum UnlimitedPowerScale {
    NotSupported = 0,
    MicroWatt = 1,
    MilliWatt = 2,
}

#[repr(u8)]
#[expect(unused)]
#[derive(Copy, Clone, Debug)]
pub enum NsDescriptor {
    IeeeExtendedUniqueId(u64) = 1,
    NsGUID(u128) = 2,
    NsUUID(u128) = 3,
    CommandSetId(holo_common::command::CommandSet) = 4,
}

impl NsDescriptor {
    pub const fn len(&self) -> usize {
        let payload = match self {
            NsDescriptor::IeeeExtendedUniqueId(n) => size_of_val(n),
            NsDescriptor::NsGUID(n) => size_of_val(n),
            NsDescriptor::NsUUID(n) => size_of_val(n),
            NsDescriptor::CommandSetId(n) => size_of_val(n),
        };

        payload + 4
    }

    /// Writes `self` into `arr` as the NVMe native representation.
    ///
    /// If `self.len() < arr.len()` this will return `Err()` and not bytes will be written.
    pub fn write_into(&self, arr: &mut [u8]) -> Result<(), ()> {
        if arr.len() < self.len() {
            return Err(());
        }

        let disc: u8 = match self {
            NsDescriptor::IeeeExtendedUniqueId(_) => 1,
            NsDescriptor::NsGUID(_) => 2,
            NsDescriptor::NsUUID(_) => 3,
            NsDescriptor::CommandSetId(_) => 4,
        };

        arr[0] = disc;
        arr[1] = (self.len() - 4) as u8;
        arr[2..=3].fill(0);

        let payload = match self {
            NsDescriptor::IeeeExtendedUniqueId(n) => n.as_bytes(),
            NsDescriptor::NsGUID(n) => n.as_bytes(),
            NsDescriptor::NsUUID(n) => n.as_bytes(),
            NsDescriptor::CommandSetId(n) => n.as_bytes(),
        };

        let tail = 4 + payload.len();
        arr[4..tail].copy_from_slice(payload);

        Ok(())
    }

    pub fn push_vec(&self, vec: &mut Vec<u8>) {
        let v_len = vec.len();
        vec.resize(self.len() + v_len, 0);
        // branch is unreachable because we extend the vec so it always have space.
        let Ok(()) = self.write_into(&mut vec[v_len..]) else {
            unreachable!()
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use holo_common::command::CommandSet;

    #[test]
    fn id_ctl_size() {
        assert_eq!(4096, size_of::<IdentifyCtl>());
        assert_eq!(256, size_of::<AdminCommandSetAttrs>());
        assert_eq!(1280, size_of::<NvmCommandSetAttributes>());
    }

    #[test]
    fn descriptor_buff_write_one() {
        let mut v = Vec::new();
        NsDescriptor::CommandSetId(CommandSet::NvmIo).push_vec(&mut v);
        assert_eq!(v, [4, 1, 0, 0, 0]);

        let mut v = Vec::new();
        NsDescriptor::CommandSetId(CommandSet::KeyValue).push_vec(&mut v);
        assert_eq!(v, [4, 1, 0, 0, 1]);

        let mut v = Vec::new();
        NsDescriptor::IeeeExtendedUniqueId(0xffff_ffff_ffff_ffff).push_vec(&mut v);
        assert_eq!(
            v,
            [1, 8, 0, 0, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]
        );
    }

    #[test]
    fn descriptor_buff_write_many() {
        let mut v = Vec::new();
        NsDescriptor::CommandSetId(CommandSet::NvmIo).push_vec(&mut v);
        NsDescriptor::IeeeExtendedUniqueId(0xffff_ffff_ffff_ffff).push_vec(&mut v);
        NsDescriptor::CommandSetId(CommandSet::KeyValue).push_vec(&mut v);
        assert_eq!(
            v,
            [
                4, 1, 0, 0, 0, 1, 8, 0, 0, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 4, 1, 0,
                0, 1,
            ]
        )
    }
}

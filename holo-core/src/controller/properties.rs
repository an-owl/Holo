use bitfield::bitfield;
use bitflags::bitflags;
use constants::*;
use holo_common::command::NvmeGenericStatus;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use tracing::{Level, debug};
use tracing::{error, instrument};

pub(super) trait ControllerProperties: Sync + Send {
    /// Gets a property at the specified offset. All properties are returned as a `u64`,
    /// if the property is smaller than u64 then it must be zero extended.
    ///
    /// If `property` is set to an invalid field then this fn will return (todo: uuh what?)
    fn get_property(&self, property: u32) -> Result<u64, NvmeGenericStatus>;

    /// "Writes" a value into the specified property, to be interperated by the controller.
    /// `value` must be zero extended to a `u64` if the property is smaller than `u64`
    ///
    /// If `property` is not a valid field then this fn will return (todo)
    fn set_property(self: Arc<Self>, property: u32, value: u64) -> Result<(), NvmeGenericStatus>;
}

pub(super) trait GetBasicProperties {
    fn capabilities(&self) -> u64 {
        Capabilities::new().bits()
    }

    fn version(&self) -> u32 {
        NVME_VERSION
    }

    fn configuration(&self) -> u32;

    fn status(&self) -> u32;

    fn get_subsys_reset(&self) -> u32 {
        0
    }

    fn get_subsys_shutdown(&self) -> u32 {
        0
    }

    fn controller_ready_timeout(&self) -> u32;
}

pub(super) trait SetBasicProperties {
    fn set_configuration(self: Arc<Self>, flags: u32) -> Result<(), NvmeGenericStatus>;

    fn set_status(self: Arc<Self>, status: u32) -> Result<(), NvmeGenericStatus>;

    fn subsys_reset(self: Arc<Self>, _value: u32) -> Result<(), NvmeGenericStatus> {
        Err(NvmeGenericStatus::InvalidFieldInCommand)
    }

    fn subsys_shutdown(self: Arc<Self>, _value: u32) -> Result<(), NvmeGenericStatus> {
        Err(NvmeGenericStatus::InvalidFieldInCommand)
    }
}

impl<T: SetBasicProperties + GetBasicProperties + Sync + Send> ControllerProperties for T {
    #[instrument(skip(self))]
    fn get_property(&self, property: u32) -> Result<u64, NvmeGenericStatus> {
        debug!("Getting property");
        match property {
            NVME_REG_CAP => Ok(self.capabilities()),
            NVME_REG_VS => Ok(self.version() as u64),
            NVME_REG_CC => Ok(self.configuration() as u64),
            NVME_REG_CSTS => Ok(self.status() as u64),
            NVME_REG_NSSR => Ok(self.get_subsys_reset() as u64),
            NSSD => Ok(self.get_subsys_shutdown() as u64),
            CRTO => Ok(self.controller_ready_timeout() as u64),
            _ => {
                error!("Invalid property");
                Err(NvmeGenericStatus::InvalidFieldInCommand)
            }
        }
    }

    #[instrument(level = Level::DEBUG, skip_all)]
    fn set_property(self: Arc<Self>, property: u32, value: u64) -> Result<(), NvmeGenericStatus> {
        debug!("Setting property {property:#x} to {value:#x}");
        match property {
            NVME_REG_CC => self.set_configuration(value as u32),
            NVME_REG_CSTS => self.set_status(value as u32),
            NVME_REG_NSSR => self.subsys_reset(value as u32),
            NSSD => self.subsys_shutdown(value as u32),
            _ => {
                error!("Invalid property");
                Err(NvmeGenericStatus::InvalidFieldInCommand)
            }
        }
    }
}

pub(super) struct Capabilities(u64);

bitflags! {
    impl Capabilities: u64 {

        /// Indicates that Completion Queues must be contiguous with Submission Queues.
        /// This must be set for message based transports.
        const CONTIGOUS_QUEUES_REQUIRED = 1 << 16;

        /// Indicates that weighted round-robin is supported by the controller
        // no
        const WEIGHTED_ROUND_ROBIN = 1 << 17;

        /// Indicates a vendor specific arbitration method is available
        // Probably never
        const VENDOR_ARBITRATION = 1 << 18;

        /// Indicates that the controller supports the "NVM subsystem reset" feature.
        ///
        /// This must not be set on discovery controllers.
        const NVM_SUBSYS_RESET = 1 << 36;

        /// Indicates that the controller supports the NVM command set or is a discovery controller.
        const NVM_COMMAND_SET = 1 << 37;

        /// Indicates the controller supports one or more IO command set, and the identify IO
        /// command set structure.
        ///
        /// If this is set then [Self::NVM_COMMAND_SET] must also be set.
        ///
        /// This must be set if the controller supports IO command sets other than the NVM command set.
        const IO_CMD_SET = 1 << 43;

        /// Indicates only the controller does not support any IO command sets.
        /// (i.e. only the admin command set).
        /// This is mutually exclusive with [Self::IO_CMD_SET].
        const NO_IO_CMD_SET = 1 << 44;

        /// Indicates the controller supports boot partitions.
        const BOOT_PARTITION_SUPPORT = 1 << 45;

        /// Indicates support for the controller memory buffer.
        const PERSISTENT_MEMORY_REGION = 1 << 57;

        /// Indicates that the NVM subsystem shutdown feature is supported.
        const NVM_SUBSYSTEM_SHUTDOWN_SUPPORTED = 1 << 58;

        /// Indicates the controller supports controller ready with media mode.
        /// This must be set for controllers conforming to the NVMe base specification 2.0
        // This targets NVMe 2.3
        const CONTROLLER_READY_WITH_MEDIA = 1 << 59;

        /// Indicates the controller supports the controller ready of independent of media mode.
        const CONTROLLER_READY_INDEPENDANT_OF_MEDIA = 1 << 60;

        /// Indicates the controller supports enhancements to the NVM subsystem shutdown feature.
        /// If this is set then [Self::NVM_SUBSYSTEM_SHUTDOWN_SUPPORTED] must also be set.
        const SUBSYS_SHUTDOWN_ENHANCEMENTS = 1 << 61;
    }
}

impl Capabilities {
    pub(super) const fn new() -> Self {
        let mut this = Self(
            Self::CONTIGOUS_QUEUES_REQUIRED.bits()
                | Self::NVM_COMMAND_SET.bits()
                | Self::IO_CMD_SET.bits()
                | Self::CONTROLLER_READY_WITH_MEDIA.bits(),
        );
        this.maximum_queues(u16::MAX); // maximum 64k entries.
        this.timeout(CONTROLLER_TIMEOUT);
        this.doorbell_stride(0);
        this.power_scope(0);
        this.page_size_min(PAGE_SIZE_MIN);
        this.page_size_max(PAGE_SIZE_MAX);
        this
    }

    /// Sets the maximum queue size.
    ///
    /// This value is zero-based.
    /// The minimum decoded value of this field is `2`.
    ///
    /// This field is bits `0..16`
    const fn maximum_queues(&mut self, raw: u16) {
        self.0 &= !(u16::MAX as u64); // clear field
        self.0 |= raw as u64;
    }

    /// Indicates expected worst case time a host should wait for "CSTS.RDY" to change
    /// as a result of a change to "CC.EN".
    ///
    /// This value is a quantum of 500ms
    ///
    /// This field is bits `24..32`
    // todo Controller Ready Independent of Media Enable (CC.CRIME)
    const fn timeout(&mut self, raw: u8) {
        self.0 &= ((!(u8::MAX as u64)) << 24) - 1;
        self.0 |= (raw as u64) << 24;
    }

    /// Doorbell registers are 32-bits in size. This indicates the stride between doorbell properties.
    ///
    /// The decoded value is `2^(2+DSTRD)`.
    ///
    /// A raw value of `0` indicates a decoded value of `4`.
    ///
    /// This must be set to `0` for message based controllers.
    ///
    /// # Panics
    ///
    /// This fn will panic if `raw` is not `0`.
    const fn doorbell_stride(&mut self, raw: u8) {
        assert!(
            raw == 0,
            "doorbell stride must be 0 for message based transports"
        );
    }

    /// Indicates the scope for controlling the power for this device.
    ///
    /// <ol start=0>
    ///     <li> Not reported </li>
    ///     <li> Controller scope </li>
    ///     <li> Domain scope </li>
    ///     <li> Subsystem scope </li>
    /// </ol>
    ///
    /// This implementation cannot report or control power.
    ///
    /// This field is at `46..=47`
    ///
    /// # Panics
    ///
    /// This fn will panic if `raw` is not `0..=3`
    const fn power_scope(&mut self, raw: u8) {
        assert!(raw == 0, "Cannot report or control power state");
        self.0 &= !(3 << 46);
        self.0 |= (raw as u64) << 46;
    }

    /// Indicates the minimum page size that the controller supports.
    ///
    /// The raw value of this field is decoded as `2^(12 + raw)`.
    ///
    /// For discovery controllers this must be set to `0`
    ///
    /// # Panics
    ///
    /// This fn will panic if
    /// - `page_size` must be a power of two
    /// - `page_size` must be larger than 4096
    /// - `page_size` must be smaller than `0x8000000` (128MiB)
    const fn page_size_min(&mut self, page_size: u32) {
        assert!(
            page_size.is_power_of_two(),
            "Page size must not be power of two"
        );
        assert!(page_size.trailing_zeros() >= 12);
        let raw = page_size.trailing_zeros() - 12;
        if raw > (1 << 4) {
            panic!("Minimum page size to large")
        }

        self.0 |= (raw as u64) << 48;
    }

    /// Indicates the maximum page size that the controller supports.
    ///
    /// The raw value of this field is decoded as `2^(12 + raw)`.
    ///
    /// For discovery controllers this must be set to `0`
    ///
    /// # Panics
    ///
    /// This fn will panic if
    /// - `page_size` must be a power of two
    /// - `page_size` must be larger than 4096
    /// - `page_size` must be smaller than `0x8000000` (128MiB)
    const fn page_size_max(&mut self, page_size: u32) {
        assert!(
            page_size.is_power_of_two(),
            "Page size must not be power of two"
        );
        assert!(page_size.trailing_zeros() >= 12);
        let raw = page_size.trailing_zeros() - 12;
        if raw > (1 << 4) {
            panic!("Minimum page size to large")
        }

        self.0 |= (raw as u64) << 52;
    }
}

pub(super) struct ControllerState {
    /// CC.EN (0)
    ///
    /// Indicates the enabled state of the controller.
    /// When this is set the controller worker is started.
    pub(super) enabled: AtomicBool,

    /// CC.CSS (6:4)
    ///
    /// Sets which command sets are supported.
    ///
    /// This field is protected by `enabled`.
    pub(super) command_set_selected: AtomicU8,

    /// CC.MPS (10:7)
    ///
    /// This value is the memory page size used by the controller at runtime.
    /// This value is encoded as `1 << (12 + raw)`
    pub(super) page_size: AtomicU8, // Locked via self.enabled.

    /// CC.IOSQES (19:16)
    ///
    /// Controls the submission queue entry size.
    /// This field is decoded as `1 << raw` bytes.
    ///
    /// This exists to support proprietary command formats.
    ///
    /// TCP requires this to be set to `6`
    pub(super) sq_ent_size: AtomicU8,

    /// CC.IOCQES (23:20)
    ///
    /// Controls the completion queue entry size.
    /// This field is decoded as `1 << raw` bytes.
    ///
    /// TCP requires this to be set to `4`
    pub(super) cq_ent_size: AtomicU8,

    /// CSTS.CFS (1)
    ///
    /// Indicates the controller encountered a fatal status.
    /// i.e. the controller worker panicked.
    pub(super) crashed: AtomicBool,

    /// CSTS.RDY (0)
    ///
    /// When this is set the controller is currently running and executing commands.
    pub(super) ready: AtomicBool,

    /// Indicates support for the retry field in the submission queue & retry times.
    /// This also allowed returning the [NvmeGenericStatus::CommandInterrupted] status.
    pub(super) advanced_command_retry: AtomicBool,

    /// Arbitration (Feature ID: 0x1): Indicates the size of the arbitration count used
    /// by the controller of the scheduler.
    /// A value of 128 or greater indicates an infinite value.
    ///
    /// A value of `0` is not allowed.
    ///
    /// The value is given by the host as a power of two.
    /// This field stores the value as a 1-based value.
    pub(super) arbitration_size: AtomicU8,
}

impl ControllerState {
    pub(super) const fn new() -> Self {
        Self {
            enabled: AtomicBool::new(false),
            command_set_selected: AtomicU8::new(0),
            page_size: AtomicU8::new(0),
            sq_ent_size: AtomicU8::new(0),
            cq_ent_size: AtomicU8::new(0),
            crashed: AtomicBool::new(false),
            ready: AtomicBool::new(false),
            advanced_command_retry: AtomicBool::new(false),
            arbitration_size: AtomicU8::new(4),
        }
    }

    /// Returns the value of the configuration (CC) property as represented by `self`
    pub(super) fn get_config(&self) -> ControllerConfig {
        let mut cfg = ControllerConfig(0);
        cfg.set_enable(self.enabled.load(Ordering::Relaxed));
        cfg.set_command_set_selected(self.command_set_selected.load(Ordering::Relaxed));
        cfg.set_page_size(self.page_size.load(Ordering::Relaxed));
        cfg.set_sq_entsize(self.sq_ent_size.load(Ordering::Relaxed));
        cfg.set_cq_entsize(self.cq_ent_size.load(Ordering::Relaxed));
        cfg
    }

    pub(super) fn get_status(&self) -> ControllerStatus {
        let mut rc = ControllerStatus::empty();
        if self.ready.load(Ordering::Relaxed) {
            rc |= ControllerStatus::READY;
        }
        if self.crashed.load(Ordering::Relaxed) {
            rc |= ControllerStatus::FATAL_ERROR;
        }

        rc
    }
}

impl Drop for ControllerState {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.crashed.store(true, Ordering::Relaxed);
        }
    }
}

bitfield! {
    pub(super) struct ControllerConfig(u32);
    impl Debug;
    pub(super) is_enabled, set_enable: 0;
    pub(super) u8, get_command_set_selected, set_command_set_selected: 6,4;
    pub(super) u8, get_page_size, set_page_size: 10,7;
    pub(super) u8, get_sq_entsize, set_sq_entsize: 19,16;
    pub(super) u8, get_cq_entsize, set_cq_entsize: 23,20;
}

bitflags! {
    pub(super) struct ControllerStatus: u32 {
        const READY = 1 << 0;
        const FATAL_ERROR = 1 << 1;
    }
}

pub mod constants {
    // Many consts in here will never be used, due to this being a message based implementation.
    // However, I think all the capabilities should be included for completeness.
    #![allow(dead_code)]

    // Property offsets
    pub const NVME_REG_CAP: u32 = 0x0000;
    pub const NVME_REG_VS: u32 = 0x0008;
    pub const NVME_REG_INTMS: u32 = 0x000C;
    pub const NVME_REG_INTMC: u32 = 0x0010;
    pub const NVME_REG_CC: u32 = 0x0014;
    pub const NVME_REG_CSTS: u32 = 0x001C;
    pub const NVME_REG_NSSR: u32 = 0x0020;
    pub const NVME_REG_AQA: u32 = 0x0024;
    pub const NVME_REG_ASQ: u32 = 0x0028;
    pub const NVME_REG_ACQ: u32 = 0x0030;
    pub const NVME_REG_CMBLOC: u32 = 0x0038;
    pub const NVME_REG_CMBSZ: u32 = 0x003C;
    pub const NVME_REG_BPINFO: u32 = 0x0040;
    pub const NVME_REG_BPRSEL: u32 = 0x0044;
    pub const NVME_REG_BPMBL: u32 = 0x0048;
    pub const CMBMSC: u32 = 0x0050;
    pub const CMBSTS: u32 = 0x0058;
    pub const CMBEBS: u32 = 0x005C;
    pub const CMBSWTP: u32 = 0x0060;
    pub const NSSD: u32 = 0x0064;
    pub const CRTO: u32 = 0x0068;
    pub const PMRCAP: u32 = 0x0E00;
    pub const PMRCTL: u32 = 0x0F004;
    pub const PMRSTS: u32 = 0x0E08;
    pub const PMREBS: u32 = 0x0E0C;
    pub const PMRSWTP: u32 = 0x0E10;
    pub const PMRMSCL: u32 = 0x0E14;
    pub const PMRMSCU: u32 = 0x0E18;

    // Register values
    pub const CONTROLLER_TIMEOUT: u8 = u8::MAX;
    pub const PAGE_SIZE_MIN: u32 = 4096;
    pub const PAGE_SIZE_MAX: u32 = PAGE_SIZE_MIN;

    #[allow(clippy::unusual_byte_groupings)]
    pub const NVME_VERSION: u32 = 0x2_0003_00;

    // Command set supported values
    pub const COMMAND_SET_NCS: u8 = 0;
    pub const COMMAND_SET_ALL_IO: u8 = 0b110;
    pub const COMMAND_SET_ADMIN_ONLY: u8 = 0b111;
}

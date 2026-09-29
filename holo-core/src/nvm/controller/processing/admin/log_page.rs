use bitflags::bitflags;
use holo_common::command::{CompletionStatus, NvmeGenericStatus, SubmissionQueueEntry};
use tracing::{error, warn};
use zerocopy::{Immutable, IntoBytes, TryFromBytes, Unaligned};

pub(super) const SUPPORTED_PAGES: [LidSupported; 1024] = {
    let mut base = [LidSupported::not_supported(); 1024];
    base[LogPageId::SupportedLogPages as usize] = supported_log_page!(SupportedAttrs::SUPPORTED, 0);
    base[LogPageId::ErrorInformation as usize] = supported_log_page!(SupportedAttrs::SUPPORTED, 0);
    base[LogPageId::ControllerHealthInformation as usize] =
        supported_log_page!(SupportedAttrs::SUPPORTED, 0);
    base[LogPageId::FirmwareSlotInformation as usize] =
        supported_log_page!(SupportedAttrs::SUPPORTED, 0);
    base[LogPageId::CommandsSupportedEffects as usize] =
        supported_log_page!(SupportedAttrs::SUPPORTED, 0);

    base
};

#[repr(u8)]
#[expect(unused)]
#[derive(Copy, Clone, Eq, PartialEq, Debug, TryFromBytes)]
pub(super) enum LogPageId {
    SupportedLogPages = 0x0,
    ErrorInformation = 0x1,
    ControllerHealthInformation = 0x2,
    FirmwareSlotInformation = 0x3,
    CommandsSupportedEffects = 0x5,
    FeatureIdentifiersSupportedAndEffects = 0x12,
}

#[derive(Copy, Clone, Debug)]
#[expect(unused)]
pub(super) struct LogPageArgs {
    pub(super) log_page: LogPageId,
    pub(super) page_param: u8, // actually 7 bit
    /// Indicates whether an asynchronous event can be dropped by the controller.
    pub(super) retain_async_event: bool,
    pub(super) num_dwords: u32,
    pub(super) log_specific_id: u16,
    pub(super) log_page_offset: LogPageOffset,
    pub(super) uuid_index: u8,
    pub(super) command_set_id: u8,
}

impl LogPageArgs {
    pub(super) fn new(sqe: &SubmissionQueueEntry) -> Result<Self, u64> {
        let ot = (sqe.dword_10[4] & (1 << 23)) != 0;

        let offset_raw = sqe.dword_10[2] as u64 | ((sqe.dword_10[3] as u64) << 32);
        let log_page_offset = LogPageOffset::new(ot, offset_raw);

        let log_page_raw = sqe.dword_10[0].to_le_bytes()[0];
        let log_page = zerocopy::try_transmute!(log_page_raw).map_err(|_| 40u64)?;

        let rae = sqe.dword_10[0].to_le_bytes()[1] | (1 << 7) != 0;
        let num_dwords =
            u32::from_le_bytes(sqe.dword_10[0..2].as_bytes()[2..6].try_into().unwrap());
        let page_param = sqe.dword_10[0].to_le_bytes()[1] | 0x7f;
        let log_specific_id =
            u16::from_le_bytes(sqe.dword_10[1].to_le_bytes()[2..4].try_into().unwrap());
        let uuid_index = sqe.dword_10[4].to_le_bytes()[0] & 0x7f;
        let command_set_id = sqe.dword_10[4].to_le_bytes()[3];

        Ok(Self {
            log_page,
            page_param,
            retain_async_event: rae,
            num_dwords,
            log_specific_id,
            log_page_offset,
            uuid_index,
            command_set_id,
        })
    }

    /// Fetches the number of requested bytes.
    ///
    /// Note: this is limited to `0x4000`, because the `LogPageAttrs::LOG_PAGE_EXTENDED_DATA_SUPPORT` is not set.
    pub(super) const fn len_bytes(&self) -> usize {
        (((self.num_dwords) & ((1 << 12) - 1)) as usize * 4) + 4 // zero based value must be incremented by one
    }

    /// Returns the log page data range indicated by self.
    ///
    /// If self indicates an index then the range will always be `0..self.len_bytes()`
    pub(super) const fn range(&self) -> core::ops::Range<usize> {
        let start = match self.log_page_offset {
            LogPageOffset::Offset(n) => n as usize,
            LogPageOffset::Index(_) => 0,
        };

        start..start + self.len_bytes()
    }
}

#[derive(Copy, Clone, Debug)]
pub(super) enum LogPageOffset {
    Offset(u64),
    Index(u64),
}

impl LogPageOffset {
    fn new(ot: bool, value: u64) -> Self {
        if ot {
            Self::Offset(value)
        } else {
            Self::Index(value)
        }
    }
}

#[repr(C)]
#[derive(Copy, Clone, Debug, Default, IntoBytes, Immutable)]
pub(super) struct LidSupported {
    log_page_attrs: SupportedAttrs,
    specific_parameter: u16,
}

impl LidSupported {
    const fn new(log_page_attrs: SupportedAttrs, specific_parameter: u16) -> Self {
        Self {
            log_page_attrs,
            specific_parameter,
        }
    }

    const fn not_supported() -> Self {
        Self {
            log_page_attrs: SupportedAttrs::empty(),
            specific_parameter: 0,
        }
    }
}

/// Creates a new [LidSupported] where the LID is supported.
///
/// This is a helper to create a log page in a const context.
macro_rules! supported_log_page {
    ($($flags:path)|*, $param:expr) => {
        LidSupported::new(
            SupportedAttrs::from_bits_retain(SupportedAttrs::SUPPORTED.bits() | $($flags.bits())|*),
            $param
        )
    };
}

use supported_log_page;

#[derive(Copy, Clone, Debug, Default, IntoBytes, Immutable)]
struct SupportedAttrs(u16);

bitflags! {
    impl SupportedAttrs: u16 {
        const SUPPORTED = 1 << 0;
        const INDEX_OFFSET_SUPPPORTED = 1 << 1;
    }
}

const COMMAND_SET_LEN: usize = 256 * 4;

pub(super) fn get_supported_commands(
    log_page_args: LogPageArgs,
) -> Result<Box<[u8]>, CompletionStatus> {
    let LogPageOffset::Offset(offset) = log_page_args.log_page_offset else {
        error!("Invalid OT field");
        return Err(CompletionStatus::new_simple(
            NvmeGenericStatus::InvalidFieldInCommand,
        ));
    };

    if log_page_args.len_bytes() > 4096 {
        warn!(
            "Host requested more data than expected: {:#x}",
            log_page_args.len_bytes()
        );
    }
    // fixme: Clamp this?, Host can request waay too many bytes to fill up memory;
    let mut output = Vec::with_capacity(log_page_args.len_bytes().max(4096));
    let admin = crate::nvm::command::admin::ADMIN_COMMAND_MANIFEST.as_bytes();

    let start_offset = offset as usize;
    let end_offset = start_offset + log_page_args.len_bytes();
    let admin_range = start_offset..(end_offset.min(COMMAND_SET_LEN));
    let io_range = start_offset.max(COMMAND_SET_LEN)
        ..(end_offset.max(COMMAND_SET_LEN * 2).min(COMMAND_SET_LEN));

    output.extend_from_slice(&admin[admin_range]);
    output.extend_from_slice(&[0u8; COMMAND_SET_LEN][io_range]);

    // todo: This can be optimised away.
    output.resize(log_page_args.len_bytes(), 0);

    return Ok(output.into_boxed_slice());
}

#[repr(transparent)]
#[derive(Copy, Clone, Debug, Default, IntoBytes, Immutable)]
pub struct CommandsAndEffectsField(u32);

impl CommandsAndEffectsField {
    pub const fn new(
        bits: CommandsAndEffectsBits,
        cse: CommandSubmissionAndExecution,
        relaxed: CommandSubmissionAndExecutionRelaxations,
    ) -> Self {
        Self(bits.bits() | ((relaxed as u32) << 14) | ((cse as u32) << 16))
    }

    pub const fn empty() -> Self {
        Self(0)
    }
}

#[derive(Copy, Clone, Debug, Default)]
pub struct CommandsAndEffectsBits(pub u32);

bitflags! {
    impl CommandsAndEffectsBits: u32 {
        /// Command is supported.
        const SUPPORTED = 1 << 0;
        /// Indicates that this command can modify user data.
        // todo: Is this set when creating and destroying namespaces.
        const USER_DATA_CHANGE = 1 << 1;
        /// Indicates that this command can modify namespace properties, including a format change.
        const NAMESPACE_CAPABILITY_CHANGE = 1 << 2;
        /// Indicates that this command can modify the number of namespaces or capabilities of
        /// multiple namespaces.
        // todo: Multiple? Does it have to be multiple? Is it number of NSs *or* multiple NS's properties.
        const NAMESPACE_INVENTROY_CHANGE = 1 << 3;
        /// Indicates that this command can change controller properties.
        const CONTROLLER_CAPABILITY_CHANGE = 1 << 4;
        const UUID_SELECTION_SUPPORTED = 1 << 19;

        // Scopes
        const NAMESPACE_SCOPE = 1 << 20;
        const CONTROLLER_SCOPE = 1 << 21;
        const NVM_SET_SCOPE = 1 << 22;
        const ENDURANCE_GROUP_SCOPE = 1 << 23;
        const DOMAIN_SCOPE = 1 << 24;
        const NVM_SUBSYSTEM_SCOPE = 1 << 25;
    }
}

#[repr(C)]
pub enum CommandSubmissionAndExecution {
    NoRestriction = 0,
    /// Commands should only be submitted when there are no outstanding commands for this namespace.
    ThisNsRestriction = 1,
    /// Commands should only be submitted when there are no outstanding commands for any namespace.
    AllNsRestriction = 2,
}

#[repr(C)]
pub enum CommandSubmissionAndExecutionRelaxations {
    NoRecommendation = 0,
    AdminCommandForAnyNamespace = 1,
}

#[derive(Copy, Clone, Debug, IntoBytes, Immutable, Unaligned)]
#[repr(C, packed)]
pub(super) struct HealthStatus {
    pub(super) warning: CriticalWarning,
    pub(super) composite_temp: u16,
    pub(super) available_spare: u8,
    pub(super) available_spare_threshold: u8,
    pub(super) percentage_used: u8,
    pub(super) endurance_group_warning: EnduranceGroupWarning,
    pub(super) _reserved_0: [u8; 25],
    pub(super) data_units_read: u128,
    pub(super) data_units_written: u128,
    pub(super) host_read_commands: u128,
    pub(super) host_write_commands: u128,
    pub(super) controller_busy_time: u128,
    pub(super) power_cycles: u128,
    pub(super) power_on_hours: u128,
    pub(super) unexpected_power_losses: u128,
    pub(super) data_integrity_errors: u128,
    pub(super) error_log_page_entries: u128,
    pub(super) warning_temp_time: u32,
    pub(super) critical_temp_time: u32,
    pub(super) temp_sensor: [u16; 8],
    pub(super) therm_mgmt_temp_1_transition_count: u32,
    pub(super) therm_mgmt_temp_2_transition_count: u32,
    pub(super) total_therm_mgmt_temp_1_transition_time: u32,
    pub(super) total_therm_mgmt_temp_2_transition_time: u32,
    pub(super) operational_lifetime_energy_consumed: u64,
    pub(super) interval_power_measurement: u32,
    pub(super) _reserved_1: [u8; 268],
}

#[derive(Copy, Clone, Debug, IntoBytes, Immutable)]
pub(super) struct CriticalWarning(u8);

#[derive(Copy, Clone, Debug, IntoBytes, Immutable)]
pub(super) struct EnduranceGroupWarning(u8);

bitflags! {
    impl CriticalWarning: u8 {
        const AVAILABLE_SPARE_BELOW_THRESHOLD = 1 << 0;
        const TEMPERATURE_THRESHOLD = 1 << 1;
        const NVM_DEGRADED = 1 << 2;
        const ALL_MEDIA_READ_ONLY = 1 << 3;
        const VOLATILE_MEMORY_BACKUP_FAILED = 1 << 4;
        const PERSISTENT_MEMORY_REGION_READ_ONLY = 1 << 5;
        const INDETERMINATE_PERSONALITY_STATE = 1 << 6;
    }

    impl EnduranceGroupWarning: u8 {
        const AVAILABLE_SPARE_BELOW_THRESHOLD = 1 << 0;
        const DEGRADED_RELIABLITY = 1 << 2;
        const ENDURANCE_GROUP_READ_ONLY = 1 << 3;
    }
}

#[derive(Copy, Clone, IntoBytes, Immutable)]
#[expect(unused)]
pub(super) struct FirmwareSlotInfo {
    // Low nibble indicates current firmware
    // High nibble indicates firmware after reset.
    active_info: u8,
    firmware_slot: [holo_common::string::Pstr<8>; 8],
}

impl FirmwareSlotInfo {
    pub(super) fn new(current: u8, next: u8, versions: [holo_common::string::Pstr<8>; 8]) -> Self {
        assert_ne!(
            next & 0xf0,
            0,
            "Next firmware index invalid {next} must be <8"
        );
        assert_ne!(
            current & 0xf0,
            0,
            "Next firmware index invalid {next} must be <8"
        );
        Self {
            active_info: (next << 4) | current,
            firmware_slot: versions,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_page_macro() {
        let t = supported_log_page!(
            SupportedAttrs::SUPPORTED | SupportedAttrs::INDEX_OFFSET_SUPPPORTED,
            0
        );
        let LidSupported {
            log_page_attrs: SupportedAttrs(3),
            specific_parameter: 0,
        } = t
        else {
            panic!()
        };
    }

    #[test]
    fn cmd_supp_and_effects() {
        let args = LogPageArgs {
            log_page: LogPageId::CommandsSupportedEffects,
            page_param: 0,
            retain_async_event: false,
            num_dwords: (COMMAND_SET_LEN / 4) as u32,
            log_specific_id: 0,
            log_page_offset: LogPageOffset::Offset(0),
            uuid_index: 0,
            command_set_id: 0,
        };

        let t = get_supported_commands(args).unwrap();
        t.iter().find(|&&n| n != 0).unwrap();
        assert_eq!(
            crate::nvm::command::admin::ADMIN_COMMAND_MANIFEST.as_bytes(),
            &t[..COMMAND_SET_LEN]
        );
        assert_eq!(
            crate::nvm::command::admin::ADMIN_COMMAND_MANIFEST.as_bytes(),
            &t[..COMMAND_SET_LEN]
        )
    }

    #[test]
    fn cmd_supp_and_effects_range_ok() {
        let args = LogPageArgs {
            log_page: LogPageId::CommandsSupportedEffects,
            page_param: 0,
            retain_async_event: false,
            num_dwords: 0,
            log_specific_id: 0,
            log_page_offset: LogPageOffset::Offset(6 * 4),
            uuid_index: 0,
            command_set_id: 0,
        };

        let t = get_supported_commands(args).unwrap();
        t.iter().find(|&&n| n != 0).unwrap();
        assert_eq!(&[1, 0, 0, 0], &*t);
    }

    #[test]
    fn cmd_supp_and_effects_overflow() {
        let args = LogPageArgs {
            log_page: LogPageId::CommandsSupportedEffects,
            page_param: 0,
            retain_async_event: false,
            num_dwords: 0xfff,
            log_specific_id: 0,
            log_page_offset: LogPageOffset::Offset(4),
            uuid_index: 0,
            command_set_id: 0,
        };

        let t = get_supported_commands(args).unwrap();
        assert_eq!(t.len(), 0x4000);
        assert_eq!(
            &t[0..COMMAND_SET_LEN - 4],
            &crate::nvm::command::admin::ADMIN_COMMAND_MANIFEST.as_bytes()[4..]
        );
        assert!(
            t[(COMMAND_SET_LEN - 4)..]
                .iter()
                .find(|&&n| n != 0)
                .is_none()
        );
    }

    #[test]
    fn check_health_geom() {
        assert_eq!(std::mem::size_of::<HealthStatus>(), 512)
    }
}

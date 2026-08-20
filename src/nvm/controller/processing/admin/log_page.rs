use crate::nvm::command::SubmissionQueueEntry;
use bitflags::bitflags;
use zerocopy::{IntoBytes, TryFromBytes};

const SUPPORTED_PAGES: [LidSupported; 1024] = {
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
#[derive(Copy, Clone, Eq, PartialEq, Debug, TryFromBytes)]
pub(super) enum LogPageId {
    SupportedLogPages = 0x0,
    ErrorInformation = 0x1,
    ControllerHealthInformation = 0x2,
    FirmwareSlotInformation = 0x3,
    CommandsSupportedEffects = 0x5,
    FeatureIdentifiersSupportedAndEffects = 0x12,
}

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
}

enum LogPageOffset {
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
#[derive(Copy, Clone, Debug, Default, IntoBytes)]
struct LidSupported {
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

#[derive(Copy, Clone, Debug, Default, IntoBytes)]
struct SupportedAttrs(u16);

bitflags! {
    impl SupportedAttrs: u16 {
        const SUPPORTED = 1 << 0;
        const INDEX_OFFSET_SUPPPORTED = 1 << 1;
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
}

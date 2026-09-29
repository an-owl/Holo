pub use crate::nvm::controller::processing::admin::log_page::{
    CommandSubmissionAndExecution, CommandSubmissionAndExecutionRelaxations,
    CommandsAndEffectsBits, CommandsAndEffectsField,
};

pub(super) mod admin;
pub(super) mod fabrics;
pub(super) mod queue;

/// Indicates command data direction.
#[repr(C)]
#[derive(Copy, Clone, Ord, PartialOrd, Eq, PartialEq, Debug)]
pub enum CommandDataDirection {
    None = 0,
    Write = 1,
    Read = 2,
    Bidirectional = 3,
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

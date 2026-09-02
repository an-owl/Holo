use crate::fabric::Port;
use crate::nvm::command::{
    CommandId, CompletionQueueEntry, CompletionStatus, NoHeadPtr, TransferType,
};
use crate::nvm::controller::ControllerId;
use bitflags::bitflags;
use tracing::{debug, error, info, instrument, trace};
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, TryFromBytes};

#[derive(Debug)]
pub(crate) struct FabricsCommand {
    pub(crate) opcode: FabricOpcode,
    pub(crate) cid: CommandId,
    pub(crate) data_transfer: TransferType,
    pub(crate) sgl: super::sgl::SglDescriptorRaw,

    // bytes `40..`
    command_specific: [u8; 24],
}

impl FabricsCommand {
    #[instrument(level = "trace")]
    pub(crate) fn from_command(cmd: super::SubmissionQueueEntry) -> Option<Self> {
        if cmd.header.command_opcode != FabricHeaderOpcode::Fabrics as u8 {
            return None;
        }
        let Ok((opcode, _)): Result<(FabricOpcode, _), _> =
            TryFromBytes::try_read_from_prefix(&cmd.nsid.as_bytes())
        else {
            trace!("Not a fabrics command");
            return None;
        };

        let xfer_ty = match cmd.header.command_options.transfer_type() {
            Ok(r @ TransferType::FabricsNoData | r @ TransferType::FabricsYesData) => r,
            Ok(TransferType::Sgl) => {
                error!(
                    "Reserved transfer type for fabrics command: {:?} - Suppressing",
                    TransferType::Sgl
                );
                TransferType::FabricsNoData
            }
            _ => {
                error!("Reserved transfer type for fabrics command");
                return None;
            }
        };

        let Ok(bytes) = cmd.dword_10.as_bytes().try_into() else {
            unreachable!()
        };

        Some(Self {
            opcode,
            cid: cmd.header.command_id,
            data_transfer: xfer_ty,
            sgl: cmd.data_ptr,
            command_specific: bytes,
        })
    }
}

#[repr(u8)]
#[derive(Debug, Copy, Clone, Eq, PartialEq, TryFromBytes, KnownLayout, Immutable)]
pub(crate) enum FabricHeaderOpcode {
    Fabrics = 0x7f,
}

#[repr(u8)]
#[derive(Debug, Copy, Clone, Eq, PartialEq, TryFromBytes, KnownLayout, Immutable)]
pub enum FabricOpcode {
    PropertySet = 0x00,

    /// Attempts to connect to the controller.
    ///
    /// The host must pass [ConnectCommandArgs] and [ConnectData].
    ///
    /// If the requested controller is currently processing a reset command then
    /// this command shall.
    ///
    /// The subsystem shall not reallocate a new controller within 2 minutes of it being disconnected.
    /// This is to allow a host to reconnect to a controller.
    ///
    ///
    ///
    /// ## Errors
    ///
    /// - If this command is sent to a submission queue that is already connected then this command
    /// shall return [super::FabricsStatus::ControllerBusy]
    ///
    /// The controller shall return [super::FabricsStatus::ConnectInvalidParameters] if
    ///
    /// - Any of the identifiers passed to the controller don't match the existing ID's
    /// - The requested controller is within the range `0xfff0..0xfffe`
    /// - The host attempts to create an IO queue while the controller disabled.
    /// - There is a syntax error in the host or subsystem NQN.
    Connect = 0x01,
    PropertyGet = 0x04,
    AuthenticationSend = 0x5,
    AuthenticationReceive = 0x6,
    Disconnect = 0x8,
}

#[derive(Debug, Default)]
pub(crate) struct FabricsCommandEngine {
    state: FabricsCommandEngineState,
}

#[derive(Debug, Default)]
enum FabricsCommandEngineState {
    #[default]
    NotConnected,
    Connected,
}

impl FabricsCommandEngine {
    pub(crate) async fn process_command(
        &mut self,
        cmd: FabricsCommand,
        cmd_data: Box<[u8]>,
        port: &dyn Port,
    ) -> FabricsCommandResult {
        match cmd.opcode {
            FabricOpcode::Connect => self.connect(cmd, cmd_data, port).await,
            FabricOpcode::PropertySet | FabricOpcode::PropertyGet => self.property(cmd),
            FabricOpcode::AuthenticationSend => todo!(),
            FabricOpcode::AuthenticationReceive => todo!(),
            FabricOpcode::Disconnect => todo!(),
        }
    }

    /// Process a command like [Self::process_command] but only commands that can be handled
    /// synchronously.
    ///
    /// If the command is
    /// - [FabricOpcode::Connect]
    /// - [FabricOpcode::AuthenticationSend]
    /// - [FabricOpcode::AuthenticationReceive]
    /// - [FabricOpcode::Disconnect]
    ///
    /// This fn will return `None` and [Self::process_command] must be used instead
    pub(crate) fn process_cmd_sync(
        &mut self,
        cmd: FabricsCommand,
        _cmd_data: Box<[u8]>,
    ) -> Option<FabricsCommandResult> {
        match cmd.opcode {
            FabricOpcode::Connect
            | FabricOpcode::AuthenticationSend
            | FabricOpcode::AuthenticationReceive
            | FabricOpcode::Disconnect => None,
            FabricOpcode::PropertyGet | FabricOpcode::PropertySet => Some(self.property(cmd)),
        }
    }

    async fn connect(
        &mut self,
        cmd: FabricsCommand,
        mut cmd_data: Box<[u8]>,
        _port: &dyn Port,
    ) -> FabricsCommandResult {
        match self.state {
            FabricsCommandEngineState::NotConnected => {
                self.state = FabricsCommandEngineState::Connected;
                let Ok(args): Result<ConnectCommandArgs, _> =
                    TryFromBytes::try_read_from_bytes(&cmd.command_specific)
                else {
                    return FabricsCommandResult::Complete(CompletionQueueEntry::new_no_head(
                        cmd.cid,
                        CompletionStatus::new_simple(
                            super::FabricsStatus::ConnectInvalidParameters,
                        ),
                        0,
                    ));
                };

                let Ok(data): Result<&mut ConnectData, _> =
                    TryFromBytes::try_mut_from_bytes(&mut *cmd_data)
                else {
                    return FabricsCommandResult::Complete(CompletionQueueEntry::new_no_head(
                        cmd.cid,
                        CompletionStatus::new_simple(
                            super::FabricsStatus::ConnectInvalidParameters,
                        ),
                        0,
                    ));
                };

                let data_ptr = &raw mut *data;
                std::mem::forget(cmd_data);
                // SAFETY: This is effectively casting a Box<[u8]> to Box<ConnectData>.
                // `data` is cast from a reference, so pointer safety need not apply.
                // The original box is forgotten after preventing a double free.
                // However, this causes a mutable alias.
                let data = unsafe { Box::from_raw(data_ptr) };

                FabricsCommandResult::Connect(args, data, 1)
            }
            _ => FabricsCommandResult::Complete(CompletionQueueEntry::<NoHeadPtr>::new_no_head(
                cmd.cid,
                CompletionStatus::new_simple(super::FabricsStatus::ControllerBusy),
                0,
            )),
        }
    }

    /// Resolves a get/set property and returns the appropriate [FabricsCommandResult] variant.
    ///
    /// Note: that the return result size is ignored, because of the unnecessary added complexity.
    #[instrument(skip_all, level = "trace")]
    fn property(&mut self, cmd: FabricsCommand) -> FabricsCommandResult {
        match self.state {
            FabricsCommandEngineState::NotConnected => {
                return FabricsCommandResult::Complete(CompletionQueueEntry::new_no_head(
                    cmd.cid,
                    CompletionStatus::new_simple(super::NvmeGenericStatus::CommandSequenceError),
                    0u64,
                ));
            }
            FabricsCommandEngineState::Connected => {}
        }

        let offset = u32::from_le_bytes(cmd.command_specific[4..8].try_into().unwrap());
        debug!("Field size requested {}", cmd.command_specific[0]);
        match cmd.opcode {
            FabricOpcode::PropertySet => {
                info!(
                    "Setting property: {:?} @{:#x} to {:#x}",
                    cmd.opcode,
                    u32::from_le_bytes(cmd.command_specific[4..8].try_into().unwrap()),
                    u64::from_le_bytes(cmd.command_specific[8..16].try_into().unwrap())
                );

                let value = u64::from_le_bytes(cmd.command_specific[8..16].try_into().unwrap());
                FabricsCommandResult::SetProperty(offset, value)
            }
            FabricOpcode::PropertyGet => {
                info!(
                    "Getting property: {:?} @{:#x}",
                    cmd.opcode,
                    u32::from_le_bytes(cmd.command_specific[4..8].try_into().unwrap())
                );
                FabricsCommandResult::GetProperty(offset)
            }
            _ => panic!("Called `property()` with unexpected opcode"),
        }
    }
}

pub(crate) enum FabricsCommandResult {
    /// Indicates the engine received a connect command, and passed the parameters to the subsystem.
    /// * If the `1.cid` field is [ControllerId::DYN_ALLOC_CTL] or [ControllerId::STATIC_AUTO_CTL]
    /// then the subsystem must allocate a controller to the port.
    /// * Otherwise the subsystem must pass this enum to the controller indicated in `1.cid`.
    ///
    /// If the `0.qid` is `0` then the controller must store both host and subsys NQNs, HostID.
    /// When `0.qid` is non-zero then the controller must guarantee that the host & subsys NQNs and,
    /// HostID are identical to the ones used to create the admin queue.
    ///
    /// If authentication was enabled then the engine authenticated the host.
    ///
    /// This will also return a `usize` indicating the value the submission queue head pointer
    /// should be set to.
    Connect(ConnectCommandArgs, Box<ConnectData>, usize),

    /// Contains a property offset that the controller must return.
    ///
    /// If the property is not present then the command shall return
    /// [`super::NvmeGenericStatus::InvalidFieldInCommand`]\`(44)`
    GetProperty(u32),

    SetProperty(u32, u64),

    Complete(CompletionQueueEntry<NoHeadPtr>),
}

impl FabricsCommandResult {
    fn err_not_supported(cid: CommandId) -> Self {
        FabricsCommandResult::Complete(CompletionQueueEntry::<NoHeadPtr>::new_no_head(
            cid,
            CompletionStatus::new(super::NvmeGenericStatus::InvalidCommandOpcode, false, None),
            0,
        ))
    }
}

#[repr(C)]
#[derive(Debug, TryFromBytes, KnownLayout, Immutable)]
pub(crate) struct ConnectCommandArgs {
    pub record_format: u16,
    pub queue_id: u16,
    pub sq_size: u16,
    pub connect_attr: ConnectAttr,
    _reserved: u8,
    pub timeout: u32,
    pub nvm_set_id: u16,
    _reserved2: [u8; 10],
}

#[derive(Debug, FromBytes, Immutable, KnownLayout)]
pub struct ConnectAttr(u8);

bitflags! {
     impl ConnectAttr: u8{
        const DISABLE_SQ_FLOW_CONTROL = 1 << 2;
        const INDIVIDUAL_IO_QUEUE_DELETION = 1 << 3;
        const CONNECTING_ENTITY = 1 << 4;
    }
}

/// Weighted round-robin priority classes.
// todo: This should be moved.
pub enum PriorityClass {
    Urgent = 0,
    High = 1,
    Medium = 2,
    Low = 3,
}

impl ConnectAttr {
    pub(crate) fn get_priority_class(&self) -> PriorityClass {
        match self.bits() & 3 {
            0 => PriorityClass::Urgent,
            1 => PriorityClass::High,
            2 => PriorityClass::Medium,
            3 => PriorityClass::Low,
            _ => unreachable!(),
        }
    }
}

#[repr(C)]
#[derive(Debug, KnownLayout, Immutable, TryFromBytes, IntoBytes)]
pub struct ConnectData {
    pub(crate) host_id: [u8; 16],
    pub(crate) controller_id: ControllerId,
    _reserved: [u8; 238],
    pub(crate) subsys_nqn: [u8; 256],
    pub(crate) host_nqn: [u8; 256],
    _reserved2: [u8; 256],
}

#[repr(C)]
#[derive(Debug, Clone, Copy, KnownLayout, Immutable, IntoBytes)]
pub struct ConnectionCompletion {
    pub(crate) cid: ControllerId,
    pub(crate) authreq: [u8; 2],
    _reserved: u32,
}

impl ConnectionCompletion {
    pub fn new(ctl: ControllerId) -> Self {
        Self {
            cid: ctl,
            authreq: [0; _],
            _reserved: 0,
        }
    }
}

impl super::CompletionData for ConnectionCompletion {
    fn raw(&self) -> u64 {
        zerocopy::transmute!(*self)
    }
}

#[repr(transparent)]
#[derive(Debug, KnownLayout, Immutable, IntoBytes)]
pub(crate) struct AuthRequired(u16);

bitflags! {
    impl AuthRequired: u16 {
        /// This is obsolete, don't use it.
        /// It's here for the purpose of completion.
        ///
        /// IDK what this does.
        ///
        /// (read this I guess)[https://trustedcomputinggroup.org/wp-content/uploads/TCG_Storage_SIIS_v1p09_r1p19_pub.pdf]
        const USE_TCG = 1 << 0;

        /// Indicates that authentication is required.
        ///
        /// All commands that are not [FabricOpcode::AuthenticationSend] | [FabricOpcode::AuthenticationReceive]
        /// must return [super::FabricsStatus::AuthenticationRequired]
        const AUTH_REQUIRED = 1 << 1;

        /// Indicates that both authentication and secure channel is required.
        /// The host must first authenticate, then establish a secure channel.
        ///
        /// [Self::AUTH_REQUIRED] is both implied and for some reason mutually exclusive.
        // god knows why
        const AUT_SECURE_CHANNEL_REQUIRED = 1 << 2;
    }
}

#[repr(C)]
#[derive(Debug, KnownLayout, Immutable, IntoBytes)]
pub struct ConnectFail {
    field_offset: u16,
    attr: ConnectErrorLocation,
    _reserved: u8,
}

impl ConnectFail {
    pub(crate) const fn new(field_offset: u16, location: ConnectErrorLocation) -> Self {
        ConnectFail {
            field_offset,
            attr: location,
            _reserved: 0,
        }
    }
}

impl super::CompletionData for ConnectFail {
    fn raw(&self) -> u64 {
        let Ok(raw) = self.as_bytes().try_into() else {
            unreachable!()
        };
        u64::from_le_bytes(raw)
    }
}

#[repr(u8)]
#[derive(Debug, KnownLayout, Immutable, IntoBytes)]
pub(crate) enum ConnectErrorLocation {
    Args = 0,
    Data = 1,
}

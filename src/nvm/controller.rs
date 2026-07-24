use crate::NvmeQualifiedName;
use crate::fabric::{FabricError, Message, Response};
use crate::nvm::ControllerAlloc;
use crate::nvm::command::fabrics::{FabricsCommand, FabricsCommandResult};
use crate::nvm::command::queue::SubmissionQueue;
use crate::nvm::command::{
    CommandDataDirection, CommandId, Complete, CompletionQueueEntry, CompletionStatus,
    FabricsStatus, GeneralStatus, NvmeCommandStatus, NvmeGenericStatus, SubmissionQueueEntry,
};
use crate::nvm::controller::signalling::{ControllerMessage, QueueMessage};
use futures_util::poll;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::fmt::Formatter;
use std::marker::PhantomData;
use std::num::NonZeroU16;
use std::pin::pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, atomic};
use std::task::Poll;
use tokio::task::JoinHandle;
use tracing::{debug, error, info, instrument, trace, warn};
use zerocopy::{Immutable, IntoBytes, KnownLayout, TryFromBytes};

mod signalling;

pub(super) struct Controller {
    id: ControllerId,
    arbiter_running: atomic::AtomicBool,

    inner: tokio::sync::RwLock<ControllerInner>,
}

impl Controller {
    pub(crate) fn new(cid: ControllerId) -> Self {
        Self {
            id: cid,
            arbiter_running: atomic::AtomicBool::new(false),

            inner: tokio::sync::RwLock::new(ControllerInner {
                subsys_nqn: NvmeQualifiedName::empty(),
                host_nqn: NvmeQualifiedName::empty(),
                host_id: 0,
                admin_queue: signalling::QueueFifo::unbound(),
                io_queue: BTreeMap::new(),
            }),
        }
    }

    /// Starts the controller arbiter.
    /// This will manage internal controller work, one must be started for each controller.
    #[instrument(skip(self), fields(id = %self.id.0))]
    pub(super) async fn arbiter(self: Arc<Self>) {
        debug!("Controller arbiter has nothing to do");
        match self.arbiter_running.compare_exchange(
            false,
            true,
            Ordering::Acquire,
            Ordering::Relaxed,
        ) {
            Ok(_) => {}
            Err(_) => {
                panic!("Controller arbiter already running");
            }
        }

        debug!("Arbiter has nothing to do");
    }

    /// Configures the controller connection ID's.
    ///
    /// This fn will fail if an admin queue is already bound.
    #[instrument(skip(self, queue))]
    async fn configure_admin_queue(
        &self,
        host_nqn: NvmeQualifiedName,
        host_id: u128,
        subsys_nqn: NvmeQualifiedName,
        queue: signalling::QueueFifo,
    ) -> Result<(), ()> {
        let mut l = self.inner.write().await;
        if l.host_nqn.len() != 0 {
            error!("Controller is already bound to {}", l.host_nqn);
            return Err(());
        };

        l.host_nqn = host_nqn;
        l.host_id = host_id;
        l.subsys_nqn = subsys_nqn;
        l.admin_queue = queue;
        Ok(())
    }

    /// Attempts to bind an IO queue to the controller.
    ///
    /// # Errors
    ///
    /// - This fn will return [FabricsStatus::ConnectInvalidParameters] if the connect parameters
    /// do not match the ones given to the admin queue.
    /// - This fn will return [NvmeCommandStatus::InvalidQueueID] if the queue ID already exists.
    #[instrument(skip(self, queue))]
    async fn bind_io(
        &self,
        host_nqn: NvmeQualifiedName,
        host_id: u128,
        subsys_queue: NvmeQualifiedName,
        queue_id: NonZeroU16,
        queue: signalling::QueueFifo,
    ) -> Result<(), GeneralStatus> {
        let l = self.inner.read().await;
        if l.subsys_nqn == subsys_queue
            && l.host_nqn == host_nqn
            && (l.host_id == host_id || l.host_id == 0)
        {
            drop(l);
            let mut l = self.inner.write().await;
            let None = l.io_queue.insert(queue_id.get(), queue) else {
                error!("Queue ID already exists");
                return Err(GeneralStatus::Command(NvmeCommandStatus::InvalidQueueID));
            };
            Ok(())
        } else {
            Err(GeneralStatus::Fabrics(
                FabricsStatus::ConnectInvalidParameters,
            ))
        }
    }
}

struct ControllerInner {
    host_nqn: NvmeQualifiedName,
    subsys_nqn: NvmeQualifiedName,
    host_id: u128,

    admin_queue: signalling::QueueFifo,
    io_queue: BTreeMap<u16, signalling::QueueFifo>,
}

trait ControllerProperties {
    /// Gets a property at the specified offset. All properties are returned as a `u64`,
    /// if the property is smaller than u64 then it must be zero extended.
    ///
    /// If `property` is set to an invalid field then this fn will return (todo: uuh what?)
    fn get_property(&self, property: u32) -> Result<u64, ()>;

    /// "Writes" a value into the specified property, to be interperated by the controller.
    /// `value` must be zero extended to a `u64` if the property is smaller than `u64`
    ///
    /// If `property` is not a valid field then this fn will return (todo)
    fn set_property(&mut self, property: u32, value: u64) -> Result<(), ()>;
}

#[repr(transparent)]
#[derive(
    Debug,
    Clone,
    Copy,
    Ord,
    PartialOrd,
    Eq,
    PartialEq,
    Hash,
    TryFromBytes,
    KnownLayout,
    Immutable,
    IntoBytes,
)]
pub(crate) struct ControllerId(pub(crate) u16);

impl std::fmt::Display for ControllerId {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:#X}", self.0)
    }
}

impl ControllerId {
    pub(crate) const DYN_ALLOC_CTL: Self = Self(0xffff);
    pub(crate) const STATIC_AUTO_CTL: Self = Self(0xfffe);
    pub(crate) const INVALID_ID_RANGE: core::ops::Range<u16> = 0xfff0..0xffff;
}

pub(super) struct QueueWorker<Q> {
    port: Box<dyn crate::fabric::Port>,
    subsys: Arc<super::Subsystem>,
    queue: SubmissionQueue,
    data: BTreeMap<CommandId, Vec<Box<[u8]>>>,
    signal: signalling::ControllerFifo,
    /// Indicates the number of commands that this queue may start.
    /// The controller must allow queues to schedule a count of commands.
    available_commands: u16,
    cmd_running: Vec<JoinHandle<(CompletionQueueEntry<Complete>, Vec<Box<[u8]>>)>>,

    _phantom: PhantomData<Q>,
}

impl QueueWorker<Unbound> {
    pub(super) fn new(port: Box<dyn crate::fabric::Port>, subsys: Arc<super::Subsystem>) -> Self {
        Self {
            port,
            subsys,
            queue: SubmissionQueue::new(u16::MAX, 0),
            data: BTreeMap::new(),
            signal: signalling::ControllerFifo::unbound(),
            available_commands: 0,
            cmd_running: vec![],
            _phantom: PhantomData,
        }
    }

    #[instrument(skip(self))]
    pub(super) async fn connect(mut self) -> ConnectedQueue {
        let mut fce = super::command::fabrics::FabricsCommandEngine::default();
        loop {
            match self.ingest().await {
                Ok(true) => {
                    let Some((ptr, cmd, mut data)) = self.pull() else {
                        todo!()
                    };
                    let Some(fab_cmd) = FabricsCommand::from_command(cmd) else {
                        todo!()
                    };

                    let cid = fab_cmd.cid;
                    // Unwrap: This shouldn't ever have not one argument.
                    // todo: I should probably handle this properly
                    match fce
                        .process_command(fab_cmd, data.pop().unwrap(), &mut *self.port)
                        .await
                    {
                        FabricsCommandResult::Connect(args, data, _) => {
                            info!(
                                queue = args.queue_id,
                                len = args.sq_size,
                                controller = ?data.controller_id,
                                "Connecting",
                            );
                            match (
                                data.controller_id == ControllerId::DYN_ALLOC_CTL,
                                args.queue_id == 0,
                            ) {
                                (true, true) => {
                                    match self.subsys.controllers.allocate_controller().await {
                                        Ok(controller) => {
                                            let (ctl, que) = signalling::create_fifo();
                                            let mut this = QueueWorker::<Admin> {
                                                port: self.port,
                                                subsys: self.subsys,
                                                queue: self.queue,
                                                data: self.data,
                                                signal: ctl,
                                                available_commands: 0,
                                                cmd_running: Vec::new(),
                                                _phantom: PhantomData,
                                            };
                                            info!("Using controller {}", controller.id);
                                            let Some(subsys_nqn) =
                                                NvmeQualifiedName::new(&data.subsys_nqn)
                                            else {
                                                todo!("ConnectInvalidParamaters")
                                            };
                                            let Some(host_nqn) =
                                                NvmeQualifiedName::new(&data.host_nqn)
                                            else {
                                                todo!("ConnectInvalidParamaters")
                                            };
                                            let host_id = u128::from_le_bytes(data.host_id);
                                            debug!("Host: {host_nqn}:{host_id:?}");
                                            debug!("Subsys: {subsys_nqn}");
                                            let Ok(()) = controller
                                                .configure_admin_queue(
                                                    host_nqn, host_id, subsys_nqn, que,
                                                )
                                                .await
                                            else {
                                                todo!("InvalidQueueId")
                                            };
                                            this.send_cqe(
                                                CompletionQueueEntry::new(
                                                    cid,
                                                    CompletionStatus::success(),
                                                    ptr,
                                                    0u64,
                                                ),
                                                Vec::new(),
                                            )
                                            .await;
                                            return ConnectedQueue::Admin(this);
                                        }
                                        Err(err) => todo!(),
                                    }
                                }
                                (false, false) => {
                                    match self
                                        .subsys
                                        .controllers
                                        .get_controller_id(data.controller_id)
                                        .await
                                    {
                                        Ok(controller) => {
                                            let Some(host) = NvmeQualifiedName::new(&data.host_nqn)
                                            else {
                                                todo!()
                                            };
                                            let hid = u128::from_le_bytes(data.host_id);
                                            let Some(subsys) =
                                                NvmeQualifiedName::new(&data.subsys_nqn)
                                            else {
                                                todo!()
                                            };
                                            let (ctl, que) = signalling::create_fifo();
                                            let this = QueueWorker::<IoQueue> {
                                                port: self.port,
                                                subsys: self.subsys,
                                                queue: self.queue,
                                                data: self.data,
                                                signal: ctl,
                                                available_commands: 0,
                                                cmd_running: vec![],
                                                _phantom: PhantomData,
                                            };

                                            let Some(t) = NonZeroU16::new(args.queue_id) else {
                                                todo!()
                                            };

                                            match controller
                                                .bind_io(host, hid, subsys, t, que)
                                                .await
                                            {
                                                Ok(()) => {}
                                                Err(err) => {
                                                    todo!()
                                                }
                                            }
                                            return ConnectedQueue::IoQueue(this);
                                        }
                                        Err(e) => todo!(),
                                    }
                                }
                                (false, true) => {
                                    error!(
                                        "Host attempted to connect to admin queue but did not request {:?}",
                                        ControllerId::DYN_ALLOC_CTL
                                    );
                                    todo!()
                                }
                                (true, false) => {
                                    error!(
                                        "Host attempted to allocate new controller but requested IO queue"
                                    );
                                    todo!()
                                }
                            }
                        }
                        FabricsCommandResult::Complete(_) => {}
                        _ => todo!("Unexpected command"),
                    }
                }
                Ok(false) => continue,
                Err(e) => {
                    todo!()
                }
            }
        }
    }
}

// todo: These should probably all be `&self`
impl<Q> QueueWorker<Q> {
    #[instrument(skip(self))] // todo: Add queue ID and, controller ID fields.
    pub(super) async fn run(mut self) {
        loop {
            self.manage_ingest().await;
            self.handle_signal().await;
            for i in &mut self.cmd_running {
                match poll!(i) {
                    Poll::Ready(complete) => todo!("Submit completion, to controller and port"),
                    Poll::Pending => continue,
                }
            }
        }
    }

    async fn handle_signal(&mut self) {
        if let Some(msg) = self
            .signal
            .try_recv()
            .await
            .expect("Controller closed fifo unexpectedly")
        {
            match msg {
                // Controller must ensure that this never overflows.
                ControllerMessage::StartCommands(n) => {
                    self.available_commands = self.available_commands.strict_add(n)
                }
                ControllerMessage::Reset
                | ControllerMessage::PowerOffUrgent
                | ControllerMessage::PowerOff => {
                    todo!()
                }
                #[cfg(test)]
                ControllerMessage::Test | ControllerMessage::Test2 => unreachable!(),
            }
        }
    }

    /// Receives and sorts messages.
    ///
    /// If a command is ready to be executed then this returns `Ok(true)`.
    ///
    /// # Errors
    ///
    /// If an error condition is received then this will transform the condition into a
    /// [FabricError] to indicate thew action that must be taken.
    async fn ingest(&mut self) -> Result<bool, FabricError> {
        match self.port.receive().await {
            Ok(Message::Capsule {
                command,
                command_data,
            }) => {
                let Ok(sqe) = SubmissionQueueEntry::try_read_from_bytes(&command) else {
                    todo!()
                };
                let None = self.data.insert(sqe.header.command_id, vec![command_data]) else {
                    todo!()
                };
                // TODO: Check whether we need to fetch data
                // Also maybe add a marker to indicate that the data is not ready

                let Ok(()) = self.queue.push(sqe) else {
                    todo!("I'm not sure what error this is")
                };

                Ok(true)
            }
            Ok(Message::CommandData { command_id, data }) => {
                let cid = CommandId::new(command_id);
                self.data.insert(cid, data);
                Ok(false)
            }
            Ok(Message::FabricError(e)) => {
                error!("Got fabric error: {e:?}");
                Err(e)
            }
            Err(e) => {
                error!("Port returned {e}");
                return Err(FabricError::IsShutdown);
            }
        }
    }

    /// Polls [Self::ingest]. If the command state is changed (i.e. new commands/data present)
    /// then this will try to start commands.
    ///
    /// This fn will return immediately.
    async fn manage_ingest(&mut self) {
        // Getting some weird use after free errors, so bless this mess.
        let fut = self.ingest();
        let rc = futures_util::poll!(pin!(fut));

        let try_start;

        match rc {
            Poll::Ready(Ok(true)) => {
                try_start = true;
                // Command is added, so this has increased from `0` to `1`
                if self.queue.len() == 1 {
                    let Ok(()) = self.signal.send(QueueMessage::Idle(false)) else {
                        // Fixme?
                        panic!("What? Controller is gone?")
                    };
                }
            }
            Poll::Ready(Ok(false)) => {
                try_start = true;
                warn!("Received non-command, but this is not handled.")
            }
            Poll::Ready(Err(e)) => {
                todo!()
            }
            Poll::Pending => return,
        }
        if try_start {
            while let Some(j) = self.try_start_command() {
                self.cmd_running.push(j)
            }
        }
    }

    /// Searches the submission queue for commands that may be run.
    /// On success this returns a [JoinHandle] for the command and updates the
    /// available commands.
    ///
    /// When no commands can be executed then this fn will yield it's available commands.
    #[instrument(skip(self))]
    fn try_start_command(
        &mut self,
    ) -> Option<JoinHandle<(CompletionQueueEntry<Complete>, Vec<Box<[u8]>>)>> {
        let mut count = 0;
        while let Some(command) = self.queue.inspect(count) {
            if self.available_commands == 0 {
                break;
            }
            count += 1;

            debug!("Attempting to start command {command:?}");
            if CommandDataDirection::from_u8(command.header.command_opcode).inbound() {
                let data = match self.data.entry(command.header.command_id) {
                    Entry::Vacant(_) => continue,
                    Entry::Occupied(e) => e.remove(),
                };
                let Some((command, sqh)) = self.queue.pop() else {
                    unreachable!()
                };

                trace!("sq_ptr: {sqh:#x}");
                let rc = self.try_start_command_inner(sqh, command, data);
                if rc.is_some() {
                    self.available_commands -= 1
                };
                return rc;
            }
        }

        if self.available_commands != 0 {
            self.signal
                .send(QueueMessage::CommandComplete(core::mem::take(
                    &mut self.available_commands,
                )))
                .expect("Controller pipe closed early");
        }

        None
    }

    /// Attempts to start the given command. On success returns a [JoinHandle]
    /// that returns a [CompletionQueueEntry] and vectored return data.
    ///
    /// This will fail either if.
    ///  * The command data has not been delivered.
    ///  * Command execution is currently blocked.
    ///  * `cmd` is a fabrics command.
    #[instrument(skip(self))]
    fn try_start_command_inner(
        &mut self,
        head: u16,
        cmd: SubmissionQueueEntry,
        data: Vec<Box<[u8]>>,
    ) -> Option<JoinHandle<(CompletionQueueEntry<Complete>, Vec<Box<[u8]>>)>> {
        if cmd.header.command_opcode
            == crate::nvm::command::fabrics::FabricHeaderOpcode::Fabrics as u8
        {
            return None;
        }

        if (CommandDataDirection::from_u8(cmd.header.command_opcode) != CommandDataDirection::None)
            || data.len() > 0
        {
            warn!("Command data not ready");
            return None;
        }

        // Currently Just abort the command.
        Some(tokio::spawn(async move {
            (
                CompletionQueueEntry::new(
                    cmd.header.command_id,
                    CompletionStatus::new_simple(NvmeGenericStatus::InvalidCommandOpcode),
                    head,
                    0,
                ),
                Vec::new(),
            )
        }))
    }

    /// Fetches a submission queue entry from the queue that is ready for execution.
    /// Returns the queue head pointer and command data.
    /// If there is no command data then the data vector will be empty.
    fn pull(&mut self) -> Option<(u16, SubmissionQueueEntry, Vec<Box<[u8]>>)> {
        // Fixme: this needs to check that the data has actually been fetched.
        let (sqe, ptr) = self.queue.pop()?;
        let cid = sqe.header.command_id;

        let data = self.data.remove(&cid).unwrap_or_default();
        Some((ptr, sqe, data))
    }

    async fn send_cqe(&mut self, cqe: CompletionQueueEntry<Complete>, data: Vec<Box<[u8]>>) {
        let out_len = data.iter().map(|d| d.len()).sum::<usize>();
        info!("Completing: {cqe:?} with {} bytes", out_len);

        let Ok(cqe_raw) = cqe.as_bytes().try_into() else {
            unreachable!()
        };
        match self
            .port
            .send(Response::Capsule {
                completion: cqe_raw,
                data,
            })
            .await
        {
            Ok(()) => {}
            Err(e) => {
                todo!()
            }
        }
    }
}

pub enum Unbound {}
pub enum Admin {}
pub enum IoQueue {}
pub(super) enum ConnectedQueue {
    Admin(QueueWorker<Admin>),
    IoQueue(QueueWorker<IoQueue>),
}

mod proeprties {
    // Many consts in here will never be used, due to this being a message based implementation.
    // However, I think all the capabilities should be included for completeness.
    #![allow(dead_code)]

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
    pub const PMREBS: u32 = 0x0E0c;
    pub const PMRSWTP: u32 = 0x0E10;
    pub const PMRMSCL: u32 = 0x0E14;
    pub const PMRMSCU: u32 = 0x0E18;
}

#[cfg(test)]
mod tests {
    use super::super::tests::TestPort;
    use crate::nvm::controller::QueueWorker;
    use crate::nvm::{ControllerDynamic, Subsystem};
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::select;

    #[tokio::test]
    async fn ctl_connect() {
        let sys = Arc::new(Subsystem {
            controllers: ControllerDynamic::new(),
            fabric: vec![],
        });

        let q = QueueWorker::new(Box::new(TestPort), sys.clone());
        select! {
            _ = q.connect() => {}
            _ = tokio::time::sleep(Duration::from_secs(1)) => panic!("should've connected by now")
        }
    }
}

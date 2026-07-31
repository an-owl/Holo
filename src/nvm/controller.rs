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
use futures_util::stream::FuturesUnordered;
use futures_util::{FutureExt, StreamExt, poll};
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, VecDeque};
use std::fmt::Formatter;
use std::marker::PhantomData;
use std::num::NonZeroU16;
use std::pin::{Pin, pin};
use std::sync::atomic::Ordering;
use std::sync::{Arc, atomic};
use std::task::{Context, Poll};
use tokio::task::JoinHandle;
use tracing::{debug, error, info, instrument, trace, warn};
use zerocopy::{Immutable, IntoBytes, KnownLayout, TryFromBytes};

mod properties;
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
    queue: tokio::sync::Mutex<SubmissionQueue>,
    data: tokio::sync::Mutex<BTreeMap<CommandId, Vec<Box<[u8]>>>>,
    signal: tokio::sync::Mutex<signalling::ControllerFifo>,
    /// Indicates the number of commands that this queue may start.
    /// The controller must allow queues to schedule a count of commands.
    available_commands: atomic::AtomicU16,
    cmd_running: TaskManager,
    outbound_manager: OutboundManager,

    _phantom: PhantomData<Q>,
}

impl QueueWorker<Unbound> {
    pub(super) fn new(port: Box<dyn crate::fabric::Port>, subsys: Arc<super::Subsystem>) -> Self {
        Self {
            port,
            subsys,
            queue: tokio::sync::Mutex::new(SubmissionQueue::new(u16::MAX, 0)),
            data: tokio::sync::Mutex::new(BTreeMap::new()),
            signal: tokio::sync::Mutex::new(signalling::ControllerFifo::unbound()),
            available_commands: atomic::AtomicU16::new(0),
            cmd_running: TaskManager::new(),
            outbound_manager: OutboundManager::new(),
            _phantom: PhantomData,
        }
    }

    #[instrument(skip(self))]
    pub(super) async fn connect(mut self) -> ConnectedQueue {
        let mut fce = super::command::fabrics::FabricsCommandEngine::default();
        loop {
            match self.ingest().await {
                Ok(true) => {
                    let Some((ptr, cmd, mut data)) = self.pull().await else {
                        todo!()
                    };
                    let Some(fab_cmd) = FabricsCommand::from_command(cmd) else {
                        todo!()
                    };

                    let cid = fab_cmd.cid;
                    // Unwrap: This shouldn't ever have not one argument.
                    // todo: I should probably handle this properly
                    match fce
                        .process_command(fab_cmd, data.pop().unwrap(), &*self.port)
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
                                            let this = QueueWorker::<Admin> {
                                                port: self.port,
                                                subsys: self.subsys,
                                                queue: self.queue,
                                                data: self.data,
                                                signal: tokio::sync::Mutex::new(ctl),
                                                available_commands: self.available_commands,
                                                cmd_running: self.cmd_running,
                                                outbound_manager: self.outbound_manager,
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
                                            this.outbound_manager.run(&*this.port).await;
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
                                                signal: tokio::sync::Mutex::new(ctl),
                                                available_commands: self.available_commands,
                                                cmd_running: self.cmd_running,
                                                outbound_manager: OutboundManager::new(),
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
                                            this.outbound_manager.run(&*this.port).await;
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
            futures_util::select! {
                _ = async {
                    loop {
                        self.manage_ingest().await;
                    }
                }.fuse() => {}
                _ = async {
                    loop {
                        self.handle_signal().await;
                    }
                }.fuse() => {}
                _ = async {
                    loop {
                        self.cmd_running.next().await;
                    }
                }.fuse() => {}
                _ = async {
                    loop {
                        self.outbound_manager.run(&*self.port).await
                    }
                }.fuse() => {}
            }
        }
    }

    async fn handle_signal(&self) {
        if let Some(msg) = self
            .signal
            .lock()
            .await
            .try_recv()
            .await
            .expect("Controller closed fifo unexpectedly")
        {
            match msg {
                // Controller must ensure that this never overflows.
                ControllerMessage::StartCommands(n) => {
                    let old = self.available_commands.fetch_add(n, Ordering::Relaxed);
                    if old.checked_add(n).is_none() {
                        panic!("Controller command permit overflow");
                    }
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
    async fn ingest(&self) -> Result<bool, FabricError> {
        match self.port.receive().await {
            Ok(Message::Capsule {
                command,
                command_data,
            }) => {
                let Ok(sqe) = SubmissionQueueEntry::try_read_from_bytes(&command) else {
                    todo!()
                };
                let None = self
                    .data
                    .lock()
                    .await
                    .insert(sqe.header.command_id, vec![command_data])
                else {
                    todo!()
                };
                // TODO: Check whether we need to fetch data
                // Also maybe add a marker to indicate that the data is not ready

                let Ok(()) = self.queue.lock().await.push(sqe) else {
                    todo!("I'm not sure what error this is")
                };

                Ok(true)
            }
            Ok(Message::CommandData { command_id, data }) => {
                let cid = CommandId::new(command_id);
                self.data.lock().await.insert(cid, data);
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
    async fn manage_ingest(&self) {
        let rc = self.ingest().await;
        let try_start;

        match rc {
            Ok(true) => {
                try_start = true;
                // Command is added, so this has increased from `0` to `1`
                if self.queue.lock().await.len() == 1 {
                    let Ok(()) = self.signal.lock().await.send(QueueMessage::Idle(false)) else {
                        // Fixme?
                        panic!("What? Controller is gone?")
                    };
                }
            }
            Ok(false) => {
                try_start = true;
                warn!("Received non-command, but this is not handled.")
            }
            Err(e) => {
                todo!()
            }
        }
        if try_start {
            while let Some(j) = self.try_start_command().await {
                self.cmd_running.push(j).await
            }
        }
    }

    /// Searches the submission queue for commands that may be run.
    /// On success this returns a [JoinHandle] for the command and updates the
    /// available commands.
    ///
    /// When no commands can be executed then this fn will yield it's available commands.
    #[instrument(skip(self))]
    async fn try_start_command(
        &self,
    ) -> Option<JoinHandle<(CompletionQueueEntry<Complete>, Vec<Box<[u8]>>)>> {
        let mut count = 0;
        let mut queue = self.queue.lock().await;
        while let Some(command) = queue.inspect(count) {
            if self.available_commands.load(Ordering::Relaxed) == 0 {
                break;
            }
            count += 1;

            debug!("Attempting to start command {command:?}");
            if CommandDataDirection::from_u8(command.header.command_opcode).inbound() {
                let data = match self.data.lock().await.entry(command.header.command_id) {
                    Entry::Vacant(_) => continue,
                    Entry::Occupied(e) => e.remove(),
                };
                let Some((command, sqh)) = queue.pop() else {
                    unreachable!()
                };

                trace!("sq_ptr: {sqh:#x}");
                let rc = self.try_start_command_inner(sqh, command, data);
                if rc.is_some() {
                    self.available_commands.fetch_sub(1, Ordering::Release);
                };
                return rc;
            }
        }

        if self.available_commands.load(Ordering::Relaxed) != 0 {
            self.signal
                .lock()
                .await
                .send(QueueMessage::CommandComplete(core::mem::take(
                    &mut self.available_commands.swap(0, Ordering::Relaxed),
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
        &self,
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
    async fn pull(&mut self) -> Option<(u16, SubmissionQueueEntry, Vec<Box<[u8]>>)> {
        // Fixme: this needs to check that the data has actually been fetched.
        let (sqe, ptr) = self.queue.lock().await.pop()?;
        let cid = sqe.header.command_id;

        let data = self.data.lock().await.remove(&cid).unwrap_or_default();
        Some((ptr, sqe, data))
    }

    async fn send_cqe(&self, cqe: CompletionQueueEntry<Complete>, data: Vec<Box<[u8]>>) {
        let out_len = data.iter().map(|d| d.len()).sum::<usize>();
        info!("Completing: {cqe:?} with {} bytes", out_len);

        let Ok(cqe_raw) = cqe.as_bytes().try_into() else {
            unreachable!()
        };
        self.outbound_manager
            .push(Response::Capsule {
                completion: cqe_raw,
                data,
            })
            .await
    }
}

struct TaskManager {
    tasks: tokio::sync::Mutex<
        FuturesUnordered<JoinHandle<(CompletionQueueEntry<Complete>, Vec<Box<[u8]>>)>>,
    >,
    dirty_wake: futures_util::task::AtomicWaker,
}

impl TaskManager {
    fn new() -> Self {
        Self {
            tasks: tokio::sync::Mutex::new(FuturesUnordered::new()),
            dirty_wake: futures_util::task::AtomicWaker::new(),
        }
    }

    async fn push(&self, task: JoinHandle<(CompletionQueueEntry<Complete>, Vec<Box<[u8]>>)>) {
        self.tasks.lock().await.push(task);
        self.dirty_wake.wake();
    }

    async fn next(
        &self,
    ) -> Option<Result<(CompletionQueueEntry<Complete>, Vec<Box<[u8]>>), tokio::task::JoinError>>
    {
        let t = TaskManagerFuture(self);
        t.await
    }
}

struct OutboundManager {
    futures: tokio::sync::Mutex<VecDeque<Response>>,
    waker: futures_util::task::AtomicWaker,
}

impl OutboundManager {
    fn new() -> Self {
        Self {
            futures: tokio::sync::Mutex::new(VecDeque::new()),
            waker: futures_util::task::AtomicWaker::new(),
        }
    }

    /// Submits a single completion to the port.
    ///
    /// This fn will return `false` when the queue is empty.
    async fn run_one(&self, port: &dyn crate::fabric::Port) -> bool {
        // todo: Ideally I'd like to eliminate the performance overhead of locking the mutex
        match self.futures.lock().await.pop_front() {
            Some(r) => {
                trace!("Submitting completion");
                port.send(r).await;
                true
            }
            None => false,
        }
    }

    /// Submits all completions in the queue to the port.
    async fn run(&self, port: &dyn crate::fabric::Port) {
        while self.run_one(port).await {}
    }

    /// Pushes a single response to onto the queue.
    /// This does not wait for the response to be sent.
    ///
    /// [Self::run] must be called in order to submit completions.
    async fn push(&self, complete: Response) {
        self.futures.lock().await.push_back(complete);
        self.waker.wake();
    }
}

struct TaskManagerFuture<'a>(&'a TaskManager);

impl<'a> Future for TaskManagerFuture<'a> {
    type Output =
        Option<Result<(CompletionQueueEntry<Complete>, Vec<Box<[u8]>>), tokio::task::JoinError>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut t = std::task::ready!(pin!(self.0.tasks.lock()).poll(cx));
        self.0.dirty_wake.register(cx.waker());
        t.poll_next_unpin(cx)
    }
}

pub enum Unbound {}
pub enum Admin {}
pub enum IoQueue {}
pub(super) enum ConnectedQueue {
    Admin(QueueWorker<Admin>),
    IoQueue(QueueWorker<IoQueue>),
}

#[cfg(test)]
mod tests {
    use super::super::tests::{MessageOnlyPort, TestPort};
    use super::*;
    use crate::fabric::{Message, Response};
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

    #[tokio::test]
    async fn check_outbound_manager() {
        let (port, mut host) = MessageOnlyPort::new();

        let outbound = OutboundManager::new();

        tokio::time::timeout(Duration::from_millis(50), async {
            for i in 0..10 {
                let mut c = [0; 16];
                c[0] = i;
                outbound
                    .push(Response::Capsule {
                        completion: c,
                        data: vec![],
                    })
                    .await;
            }
        })
        .await
        .unwrap();

        outbound.run(&port).await;

        tokio::time::timeout(Duration::from_millis(50), async {
            for i in 0..10 {
                let Response::Capsule {
                    completion: [t, ..],
                    ..
                } = host.receive().await;
                assert_eq!(i, t);
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn outbound_manager_unordered() {
        let (port, mut host) = MessageOnlyPort::new();
        let outbound = Arc::new(OutboundManager::new());

        let out_c = outbound.clone();
        tokio::spawn(async move {
            loop {
                out_c.run(&port).await;
            }
        });

        tokio::spawn(async move {
            let start = std::time::Instant::now();
            for i in 0..1000 {
                println!("Receiving {i}");
                let _ = host.receive().await;
            }
            let end = std::time::Instant::now();
            println!("Done in {:?}", end - start);
        });

        for i in 0..1000 {
            outbound
                .push(Response::Capsule {
                    completion: [0; 16],
                    data: vec![],
                })
                .await;
            println!("Sent {i}");
        }
    }
}

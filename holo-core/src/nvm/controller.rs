use crate::fabric::{FabricError, Message, Response};
use crate::nvm::ControllerAlloc;
use crate::nvm::command::CommandDataDirection;
use crate::nvm::command::fabrics::{FabricsCommand, FabricsCommandEngine, FabricsCommandResult};
use crate::nvm::command::queue::SubmissionQueue;
use crate::nvm::controller::processing::CommandProcessor;
use crate::nvm::controller::properties::ControllerProperties;
use crate::nvm::controller::signalling::{ControllerMessage, QueueMessage};
use futures_util::stream::FuturesUnordered;
use futures_util::{FutureExt, StreamExt};
use holo_common::command::{
    CommandId, Complete, CompletionQueueEntry, CompletionStatus, FabricsStatus, GeneralStatus,
    NvmeCommandStatus, NvmeGenericStatus, RetryDelay, SglDescriptorRaw, SubmissionQueueEntry,
};
use holo_common::nqn::NvmeQualifiedName;
use std::collections::{BTreeMap, VecDeque};
use std::fmt::Formatter;
use std::future::poll_fn;
use std::marker::PhantomData;
use std::mem::offset_of;
use std::num::{NonZeroU16, NonZeroU32};
use std::pin::{Pin, pin};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak, atomic};
use std::task::{Context, Poll};
use tokio::task::JoinHandle;
use tracing::{debug, error, info, instrument, trace, warn};
use zerocopy::{Immutable, IntoBytes, KnownLayout, TryFromBytes};

pub(crate) mod processing;
mod properties;
mod signalling;

const PARALLEL_COMMANDS: u16 = 64;

pub(super) struct Controller {
    id: ControllerId,
    arbiter_running: atomic::AtomicBool,
    state: properties::ControllerState,

    inner: tokio::sync::RwLock<ControllerInner>,
    io_sets: Arc<tokio::sync::RwLock<super::NamespaceContainer>>,
    io_queue: QueueCollection,
}

impl Controller {
    pub(crate) fn new(
        cid: ControllerId,
        io_sets: Arc<tokio::sync::RwLock<super::NamespaceContainer>>,
    ) -> Self {
        Self {
            id: cid,
            arbiter_running: atomic::AtomicBool::new(false),

            state: properties::ControllerState::new(),
            inner: tokio::sync::RwLock::new(ControllerInner {
                subsys_nqn: NvmeQualifiedName::empty(),
                host_nqn: NvmeQualifiedName::empty(),
                host_id: 0,
                admin_queue: signalling::QueueFifo::unbound(),
                submission_queues: None,
                completion_queues: None,
            }),
            io_sets,
            io_queue: QueueCollection::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn new_test() -> Arc<Self> {
        Arc::new(Self {
            id: ControllerId(0),
            arbiter_running: atomic::AtomicBool::new(false),

            state: properties::ControllerState::new(),
            inner: tokio::sync::RwLock::new(ControllerInner {
                subsys_nqn: NvmeQualifiedName::empty(),
                host_nqn: NvmeQualifiedName::empty(),
                host_id: 0,
                admin_queue: signalling::QueueFifo::unbound(),
                submission_queues: None,
                completion_queues: None,
            }),
            io_sets: Arc::new(tokio::sync::RwLock::new(super::NamespaceContainer::new())),
            io_queue: QueueCollection::new(),
        })
    }

    /// Starts the controller arbiter.
    /// This will manage internal controller work, one must be started for each controller.
    #[instrument(skip(self), fields(id = %self.id.0))]
    async fn arbiter(self: Arc<Self>) {
        self.state.ready.store(true, Ordering::Relaxed);
        debug!("Controller arbiter has nothing to do");
        match self.arbiter_running.compare_exchange(
            false,
            true,
            Ordering::Acquire,
            Ordering::Relaxed,
        ) {
            Ok(_) => self.arbiter_inner().await,
            Err(_) => {
                panic!("Controller arbiter already running");
            }
        }

        debug!("Arbiter has nothing to do");
    }

    async fn arbiter_inner(&self) {
        let a_size = self.state.arbitration_size.load(Ordering::Relaxed);
        let mut arb = Arbiter::new(a_size as u16);

        loop {
            let mut l = self.io_queue.get_for_arbiter().await;
            arb.run(&mut l).await;
        }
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
            match self.io_queue.insert_queue(queue_id.get(), queue).await {
                Ok(()) => {}
                Err(()) => return Err(GeneralStatus::Command(NvmeCommandStatus::InvalidQueueID)),
            }
            Ok(())
        } else {
            Err(GeneralStatus::Fabrics(
                FabricsStatus::ConnectInvalidParameters,
            ))
        }
    }
}

#[derive(Debug, Copy, Clone)]
struct Arbiter {
    /// Total number of commands that we can permit
    outstanding: u16,
    /// Remining to permit to this queue
    arbiter_remain: u8,
    burst_size: u8,
    current_qid: u16,
}

impl Arbiter {
    const fn new(burst_size: u16) -> Self {
        Self {
            outstanding: PARALLEL_COMMANDS,
            arbiter_remain: 0,
            burst_size: burst_size as u8,
            current_qid: 0,
        }
    }

    #[instrument(skip(signal))]
    async fn run(&mut self, signal: &mut BTreeMap<u16, (signalling::QueueFifo, QueueState)>) {
        ArbiterWait {
            a: self,
            signals: signalling::SignalManager::new(signal),
        }
        .await
    }

    fn this_permits(&mut self) -> u16 {
        // If no permits remain, then we've moved to the next queue.
        // So we need to reset the count.
        if self.arbiter_remain == 0 {
            self.arbiter_remain = self.burst_size;
        }

        // Get the number of commands that can be sent to the next queue.
        let t = (self.arbiter_remain as u16).min(self.outstanding);
        self.arbiter_remain -= t as u8;
        self.outstanding -= t;
        t
    }
}

struct ArbiterWait<'a, 'b> {
    a: &'a mut Arbiter,
    signals: signalling::SignalManager<'b>,
}

impl ArbiterWait<'_, '_> {
    /// Returns a range indicating
    fn submit_queue_range(&self) -> std::ops::Range<u16> {
        let top = self
            .signals
            .map
            .last_key_value()
            .map(|(&k, _)| k)
            .unwrap_or(1);
        if self.a.current_qid >= top {
            // last QID is greater than the last QID, Reset the position to the first
            // 0 is a disallowed key
            1..u16::MAX
        } else {
            self.a.current_qid..u16::MAX
        }
    }
}

impl<'a, 'b> Future for ArbiterWait<'a, 'b> {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        while let Poll::Ready(msg) = self.signals.poll_next_unpin(cx) {
            match msg {
                None => {
                    warn!("No queues for arbiter");
                    break;
                }
                Some((n, None)) => {
                    self.signals.map.remove(&n);
                }
                #[cfg(test)]
                Some((_, Some(QueueMessage::Test))) => unreachable!(),

                Some((q, Some(QueueMessage::CommandComplete(freed)))) => {
                    trace!("Queue {q:#x} freed {freed} permits");
                    self.a.outstanding += freed;
                }
                Some((q, Some(QueueMessage::Idle(idle)))) => {
                    trace!("Queue {q:#x} set to idle {idle}");
                    let Some((_, s)) = self.signals.map.get_mut(&q) else {
                        unreachable!();
                    };
                    // todo: Should this be atomic?
                    s.run = !idle;
                }
            }
        }
        if self.a.outstanding == 0 {
            trace!("No permits arbitrate");
            return Poll::Pending;
        }

        trace!(arbiter_state = ?self.a, "Arbitrating");

        // This is required because we need to be able to tell whether one of the `for` loops processed **all** queues.
        let Some(first_q) = self.signals.map.first_key_value().map(|(&k, _)| k) else {
            return Poll::Ready(());
        };

        while self.a.outstanding != 0 {
            let range = self.submit_queue_range();
            // If we don't do the first queue then we cant assert that all NSes are idle.
            // So action is set to *pretend* we did something before `range.start`
            let mut action = !range.contains(&first_q);
            let Self { a, signals } = &mut *self;

            'inner: for (qid, (q, state)) in signals.map.range_mut(range) {
                if a.outstanding == 0 {
                    trace!("No permits remain - next queue: {qid:#x}");
                    a.current_qid = *qid;
                    break;
                }

                if state.run {
                    a.current_qid = *qid;
                    action = true;
                    let p = a.this_permits();
                    trace!("Passing {p} permits to {qid:#x}");
                    match q.send(ControllerMessage::StartCommands(p)) {
                        Ok(()) => {}
                        Err(e) => {
                            error!("Got {e:?} when passing permits to {qid:#x}");
                            a.outstanding += p;
                        }
                    };
                    if a.arbiter_remain != 0 {
                        trace!(
                            "No permits remain - next queue: {qid:#x} with {} permits pending",
                            a.arbiter_remain
                        );
                        debug_assert!(a.outstanding == 0);
                        break 'inner;
                    }
                } else {
                    trace!("Queue {qid:#x} is idle");
                }
            }

            // This is to detect a condition where all queues are idle.
            // Without checking, we may loop infinitely unable to send permits to anyone.
            if !action {
                trace!("No action, returning early");
                return Poll::Ready(());
            }
        }

        Poll::Ready(())
    }
}

impl properties::GetBasicProperties for Controller {
    fn configuration(&self) -> u32 {
        self.state.get_config().0
    }

    fn status(&self) -> u32 {
        self.state.get_status().bits()
    }

    fn controller_ready_timeout(&self) -> u32 {
        (1) | (1 << 16)
    }
}

impl properties::SetBasicProperties for Controller {
    fn set_configuration(self: Arc<Self>, flags: u32) -> Result<(), NvmeGenericStatus> {
        let new_cc = properties::ControllerConfig(flags);
        info!("Setting CC register to {new_cc:?}");

        let enabled = self.state.enabled.load(Ordering::Relaxed);
        info!("Debug CC.EN {enabled}");

        self.state
            .command_set_selected
            .store(new_cc.get_command_set_selected(), Ordering::Relaxed);

        if enabled {
            self.state
                .page_size
                .store(new_cc.get_page_size(), Ordering::Relaxed);
        }

        self.state
            .sq_ent_size
            .store(new_cc.get_sq_entsize(), Ordering::Relaxed);
        self.state
            .cq_ent_size
            .store(new_cc.get_cq_entsize(), Ordering::Relaxed);

        if new_cc.is_enabled() && !self.state.enabled.load(Ordering::Relaxed) {
            match self.state.enabled.compare_exchange(
                false,
                true,
                Ordering::Acquire,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    // todo: The controller should probably own its own join-handle
                    // So it can be properly reset.
                    tokio::spawn(self.arbiter());
                }
                Err(_) => {
                    // Do nothing. Someone else has already started it.
                    warn!("CC.EN was clear but now isnt? Who changed it? - ignoring");
                }
            }
        };

        Ok(())
    }

    fn set_status(self: Arc<Self>, status: u32) -> Result<(), NvmeGenericStatus> {
        warn!("Attempted to write {status:#x} to CSTS, but CSTS is read-only: Ignoring");
        Ok(())
    }
}

struct ControllerInner {
    host_nqn: NvmeQualifiedName,
    subsys_nqn: NvmeQualifiedName,
    host_id: u128,

    admin_queue: signalling::QueueFifo,

    submission_queues: Option<NonZeroU32>,
    completion_queues: Option<NonZeroU32>,
}

struct QueueState {
    /// Indicates whether the queue is running or idle.
    /// If false, then the queue should not be given any arbitration permits
    run: bool,
}

impl QueueState {
    fn new() -> Self {
        Self { run: true }
    }
}

struct QueueCollection {
    inner: tokio::sync::RwLock<BTreeMap<u16, (signalling::QueueFifo, QueueState)>>,

    opened: atomic::AtomicBool,
    wake: futures_util::task::AtomicWaker,
}

impl QueueCollection {
    fn new() -> Self {
        Self {
            inner: tokio::sync::RwLock::new(BTreeMap::new()),
            opened: atomic::AtomicBool::new(false),
            wake: futures_util::task::AtomicWaker::new(),
        }
    }

    /// Waits until at least one queue is present.
    async fn wait_for_queues(&self) {
        let wait_for_set_queue = |cx: &mut Context| -> Poll<()> {
            if self.opened.load(Ordering::Relaxed) {
                Poll::Ready(())
            } else {
                self.wake.register(cx.waker());
                Poll::Pending
            }
        };

        loop {
            if !self.inner.read().await.is_empty() {
                return;
            } else {
                self.opened.store(false, Ordering::Release);
                poll_fn(wait_for_set_queue).await;
            }
        }
    }

    async fn get_for_arbiter(
        &self,
    ) -> tokio::sync::RwLockWriteGuard<'_, BTreeMap<u16, (signalling::QueueFifo, QueueState)>> {
        self.wait_for_queues().await;
        self.inner.write().await
    }

    async fn insert_queue(&self, key: u16, fifo: signalling::QueueFifo) -> Result<(), ()> {
        match self
            .inner
            .write()
            .await
            .insert(key, (fifo, QueueState::new()))
        {
            None => {
                self.opened.store(true, Ordering::Release);
                self.wake.wake();
                Ok(())
            }
            Some(_) => Err(()),
        }
    }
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
    port: PortReceiver,
    queue_id: u16,
    controller_id: ControllerId,
    subsys: Arc<super::Subsystem>,
    controller: Weak<Controller>,
    fabric_state: tokio::sync::Mutex<FabricsCommandEngine>,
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
            port: PortReceiver::new(port),
            queue_id: 0,
            controller_id: ControllerId::STATIC_AUTO_CTL,
            subsys,
            controller: Weak::<Controller>::new(),
            fabric_state: tokio::sync::Mutex::new(FabricsCommandEngine::default()),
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
        use super::command::fabrics::{ConnectErrorLocation, ConnectFail, ConnectionCompletion};
        loop {
            match self.ingest_connect().await {
                Ok(()) => {}
                Err(()) => return ConnectedQueue::Aborted,
            }

            let Some((ptr, cmd, mut data)) = self.pull().await else {
                trace!("Connect ingested something that was not a command");
                continue;
            };

            let cid = cmd.header.command_id;
            let opcode = cmd.header.command_opcode;
            let Some(fab_cmd) = FabricsCommand::from_command(cmd) else {
                error!("Received invalid command opcode {:x}h", opcode);
                let Ok(_) = self
                    .port
                    .send(Response::Capsule {
                        completion: zerocopy::transmute!(CompletionQueueEntry::new(
                            cid,
                            CompletionStatus::new_simple(NvmeGenericStatus::CommandSequenceError),
                            ptr,
                            0u64,
                        )),
                        data: vec![],
                    })
                    .await
                else {
                    return ConnectedQueue::Aborted;
                };
                continue;
            };

            let mut l = self.fabric_state.lock().await;

            let connect_data = {
                if data.len() != 1 {
                    error!(
                        "Invalid command data, expected one buffer found {}",
                        data.len()
                    );
                    let Ok(_) = self
                        .port
                        .send(Response::Capsule {
                            completion: zerocopy::transmute!(CompletionQueueEntry::new(
                                cid,
                                CompletionStatus::new_simple(
                                    NvmeGenericStatus::InvalidFieldInCommand
                                ),
                                ptr,
                                offset_of!(SubmissionQueueEntry, data_ptr) as u64,
                            )),
                            data: vec![],
                        })
                        .await
                    else {
                        return ConnectedQueue::Aborted;
                    };
                    continue;
                } else {
                    let Some(data) = data.pop() else {
                        unreachable!()
                    };
                    data
                }
            };

            let res = l.process_command(fab_cmd, connect_data).await;

            drop(l);
            match res {
                FabricsCommandResult::Connect(args, data) => {
                    info!(
                        queue = args.queue_id,
                        len = args.sq_size,
                        controller = ?data.controller_id,
                        "Connecting",
                    );

                    let Some(subsys_nqn) = NvmeQualifiedName::new(&data.subsys_nqn) else {
                        let Ok(_) = self
                            .port
                            .send(Response::Capsule {
                                completion: zerocopy::transmute!(CompletionQueueEntry::new(
                                    cid,
                                    CompletionStatus::new_simple(
                                        FabricsStatus::ConnectInvalidParameters
                                    ),
                                    ptr,
                                    ConnectFail::new(
                                        offset_of!(
                                            crate::nvm::command::fabrics::ConnectData,
                                            subsys_nqn
                                        ) as u16,
                                        ConnectErrorLocation::Data
                                    )
                                )),
                                data: vec![],
                            })
                            .await
                        else {
                            return ConnectedQueue::Aborted;
                        };
                        continue;
                    };
                    let Some(host_nqn) = NvmeQualifiedName::new(&data.host_nqn) else {
                        let Ok(_) = self
                            .port
                            .send(Response::Capsule {
                                completion: zerocopy::transmute!(CompletionQueueEntry::new(
                                    cid,
                                    CompletionStatus::new_simple(
                                        FabricsStatus::ConnectInvalidParameters
                                    ),
                                    ptr,
                                    ConnectFail::new(
                                        offset_of!(
                                            crate::nvm::command::fabrics::ConnectData,
                                            host_nqn
                                        ) as u16,
                                        ConnectErrorLocation::Data
                                    )
                                )),
                                data: vec![],
                            })
                            .await
                        else {
                            return ConnectedQueue::Aborted;
                        };
                        continue;
                    };
                    let host_id = u128::from_le_bytes(data.host_id);

                    match (
                        data.controller_id == ControllerId::DYN_ALLOC_CTL,
                        args.queue_id == 0,
                    ) {
                        (true, true) => match self.subsys.controllers.allocate_controller().await {
                            Ok(controller) => {
                                info!("Using controller {}", controller.id);

                                let (ctl, que) = signalling::create_fifo();
                                let host_id = u128::from_le_bytes(data.host_id);
                                debug!("Host: {host_nqn}:{host_id:?}");
                                debug!("Subsys: {subsys_nqn}");
                                let Ok(()) = controller
                                    .configure_admin_queue(host_nqn, host_id, subsys_nqn, que)
                                    .await
                                else {
                                    let Ok(_) = self
                                        .port
                                        .send(Response::Capsule {
                                            completion: zerocopy::transmute!(
                                                CompletionQueueEntry::new(
                                                    cid,
                                                    CompletionStatus::new_simple(
                                                        FabricsStatus::InvalidQueueType
                                                    ),
                                                    ptr,
                                                    0u64,
                                                )
                                            ),
                                            data: vec![],
                                        })
                                        .await
                                    else {
                                        return ConnectedQueue::Aborted;
                                    };
                                    continue;
                                };

                                let this = QueueWorker::<Admin> {
                                    port: self.port,
                                    queue_id: 0,
                                    controller_id: controller.id,
                                    subsys: self.subsys,
                                    controller: Arc::downgrade(&controller),
                                    fabric_state: self.fabric_state,
                                    queue: self.queue,
                                    data: self.data,
                                    signal: tokio::sync::Mutex::new(ctl),
                                    available_commands: self.available_commands,
                                    cmd_running: self.cmd_running,
                                    outbound_manager: self.outbound_manager,
                                    _phantom: PhantomData,
                                };

                                this.send_cqe(
                                    CompletionQueueEntry::new(
                                        cid,
                                        CompletionStatus::success(),
                                        ptr,
                                        ConnectionCompletion::new(controller.id),
                                    ),
                                    Vec::new(),
                                )
                                .await;
                                this.outbound_manager.run(&this.port).await;
                                return ConnectedQueue::Admin(this);
                            }
                            Err(err) => {
                                let Ok(_) = self
                                    .port
                                    .send(Response::Capsule {
                                        completion: zerocopy::transmute!(
                                            CompletionQueueEntry::new(
                                                cid,
                                                CompletionStatus::new_from_general(err),
                                                ptr,
                                                0u64
                                            )
                                        ),
                                        data: vec![],
                                    })
                                    .await
                                else {
                                    return ConnectedQueue::Aborted;
                                };
                            }
                        },
                        (false, false) => {
                            match self
                                .subsys
                                .controllers
                                .get_controller_id(data.controller_id)
                                .await
                            {
                                Ok(controller) => {
                                    let (ctl, que) = signalling::create_fifo();
                                    let Some(t) = NonZeroU16::new(args.queue_id) else {
                                        // This is checked by the match statement
                                        unreachable!()
                                    };
                                    match controller
                                        .bind_io(host_nqn, host_id, subsys_nqn, t, que)
                                        .await
                                    {
                                        Ok(()) => {}
                                        Err(err) => {
                                            let Ok(_) = self
                                                .port
                                                .send(Response::Capsule {
                                                    completion: zerocopy::transmute!(
                                                        CompletionQueueEntry::new(
                                                            cid,
                                                            CompletionStatus::new_from_general(err),
                                                            ptr,
                                                            0u64,
                                                        )
                                                    ),
                                                    data: vec![],
                                                })
                                                .await
                                            else {
                                                return ConnectedQueue::Aborted;
                                            };
                                        }
                                    }

                                    let this = QueueWorker::<IoQueue> {
                                        port: self.port,
                                        queue_id: args.queue_id,
                                        controller_id: controller.id,
                                        subsys: self.subsys,
                                        controller: Arc::downgrade(&controller),
                                        fabric_state: self.fabric_state,
                                        queue: self.queue,
                                        data: self.data,
                                        signal: tokio::sync::Mutex::new(ctl),
                                        available_commands: self.available_commands,
                                        cmd_running: self.cmd_running,
                                        outbound_manager: OutboundManager::new(),
                                        _phantom: PhantomData,
                                    };

                                    this.send_cqe(
                                        CompletionQueueEntry::new(
                                            cid,
                                            CompletionStatus::success(),
                                            ptr,
                                            ConnectionCompletion::new(controller.id),
                                        ),
                                        Vec::new(),
                                    )
                                    .await;
                                    this.outbound_manager.run(&this.port).await;
                                    return ConnectedQueue::IoQueue(this);
                                }
                                Err(e) => {
                                    let Ok(_) = self
                                        .port
                                        .send(Response::Capsule {
                                            completion: zerocopy::transmute!(
                                                CompletionQueueEntry::new(
                                                    cid,
                                                    CompletionStatus::new_from_general(e),
                                                    ptr,
                                                    0u64,
                                                )
                                            ),
                                            data: vec![],
                                        })
                                        .await
                                    else {
                                        return ConnectedQueue::Aborted;
                                    };
                                }
                            }
                        }
                        (..) => {
                            error!("Host requested invalid controller for the requested queue");
                            let Ok(_) = self
                                .port
                                .send(Response::Capsule {
                                    completion: zerocopy::transmute!(CompletionQueueEntry::new(
                                        cid,
                                        CompletionStatus::new_simple(
                                            FabricsStatus::ConnectInvalidParameters
                                        ),
                                        ptr,
                                        ConnectFail::new(
                                            (offset_of!(
                                                crate::nvm::command::fabrics::ConnectCommandArgs,
                                                queue_id
                                            ) + 40)
                                                as u16,
                                            ConnectErrorLocation::Args
                                        )
                                    )),
                                    data: vec![],
                                })
                                .await
                            else {
                                return ConnectedQueue::Aborted;
                            };
                        }
                    }
                }
                FabricsCommandResult::Complete(c) => {
                    let Ok(_) = self
                        .port
                        .send(Response::Capsule {
                            completion: zerocopy::transmute!(c.set_head_ptr(ptr)),
                            data: vec![],
                        })
                        .await
                    else {
                        return ConnectedQueue::Aborted;
                    };
                }
                _ => unreachable!(
                    "Fabrics command engine returned result that is not allowed while connecting"
                ),
            }
        }
    }

    /// Ingests a single capsule, expecting that the capsule describes a connect command.
    /// This will always return the SQE and associated data.
    async fn ingest_connect(&self) -> Result<(), ()> {
        match self.port.receive().await {
            Ok(Message::Capsule {
                command,
                command_data,
            }) => {
                let sqe: SubmissionQueueEntry = zerocopy::transmute!(command);
                // Unwrap: The queue should only contain **this** SQE
                if command_data.is_empty() {
                    self.data.lock().await.insert(sqe.header.command_id, vec![]);
                } else {
                    self.data
                        .lock()
                        .await
                        .insert(sqe.header.command_id, vec![command_data]);
                }

                let Ok(()) = self.queue.lock().await.push(sqe) else {
                    panic!("Submission queue overflowed")
                };
                Ok(())
            }

            Ok(Message::FabricError(e)) => match e {
                FabricError::IsShutdown => Err(()),
                FabricError::HostShutdown => {
                    error!("Host shutdown fabric, cleaning up.");
                    self.port.disconnect(Box::new(())).await;
                    Err(())
                }
                FabricError::Shutdown(p) => {
                    error!("Port reported an error and must be shutdown");
                    self.port.disconnect(p).await;
                    Err(())
                }
                FabricError::DataError(cid) => {
                    // fixme: I cant be bothered fixing this right now
                    // At this point SQEs have in capsule data, and dont submit their SQEs first.
                    self.data_error(CommandId::new(cid)).await;
                    // Just keep going, pretend everything's fine.
                    Ok(())
                }
            },

            Ok(_) => unreachable!("Unexpected message - The port should've thrown an error"),
            Err(_) => unreachable!("Unexpected error, should've been given as `Message`"),
        }
    }
}

impl<Q> QueueWorker<Q> {
    /// Constructs a new test port with the queue ID `qid`.
    /// Sanity requirements for [Admin] queues ID are relaxed.
    /// [IoQueue] must be non-zero for arbitration reasons.
    #[cfg(test)]
    fn new_test(
        port: impl crate::fabric::Port + 'static,
        sys: &Arc<super::Subsystem>,
        ctl: &Arc<Controller>,
        qid: impl TryInto<NonZeroU16>,
    ) -> Self {
        let qid = qid
            .try_into()
            .map_err(|_| ())
            .expect("Queue ID must not be `0`");

        let (ctl_f, que) = signalling::create_fifo();
        let mut f = Box::pin(ctl.io_queue.insert_queue(qid.get(), que));
        let mut cx = Context::from_waker(std::task::Waker::noop());
        while let Poll::Pending = f.as_mut().poll(&mut cx) {}

        Self {
            port: PortReceiver::new(Box::new(port)),
            queue_id: qid.get(),
            controller_id: ControllerId(0),
            subsys: sys.clone(),
            controller: Arc::downgrade(ctl),
            fabric_state: Default::default(),
            queue: tokio::sync::Mutex::new(SubmissionQueue::new(64, 0)),
            data: tokio::sync::Mutex::new(BTreeMap::new()),
            signal: tokio::sync::Mutex::new(ctl_f),
            available_commands: Default::default(),
            cmd_running: TaskManager::new(),
            outbound_manager: OutboundManager::new(),
            _phantom: Default::default(),
        }
    }

    /// Fetches a submission queue entry from the queue that is ready for execution.
    /// Returns the queue head pointer and command data.
    /// If there is no command data then the data vector will be empty.
    async fn pull(&mut self) -> Option<(u16, SubmissionQueueEntry, Vec<Box<[u8]>>)> {
        let (sqe, ptr) = self.queue.lock().await.pop()?;
        let cid = sqe.header.command_id;

        let data = self.data.lock().await.remove(&cid).unwrap_or_default();
        Some((ptr, sqe, data))
    }

    /// Drops the requested command and submits a completion queue entry for `cid` with [NvmeGenericStatus::TransientTransportError]
    async fn data_error(&self, cid: CommandId) {
        self.data.lock().await.remove(&cid);
        let Some((_, ptr)) = self.queue.lock().await.remove(cid) else {
            panic!("Attempted to throw data error for command that does not exist");
        };

        self.outbound_manager
            .push(Response::Capsule {
                completion: zerocopy::transmute!(CompletionQueueEntry::new(
                    cid,
                    CompletionStatus::new(
                        NvmeGenericStatus::TransientTransportError,
                        false,
                        Some(RetryDelay::Now)
                    ),
                    ptr,
                    0u64,
                )),
                data: vec![],
            })
            .await;
    }
}

impl<Q: Bound + 'static> QueueWorker<Q> {
    #[instrument(skip(self), fields(queue = %self.queue_id, ctl = %self.controller_id))]
    pub(super) async fn run(self) {
        let this = Arc::new(self);

        loop {
            futures_util::select! {
                _ = async {
                    loop {
                        this.manage_ingest().await;
                    }
                }.fuse() => {}
                _ = async {
                    loop {
                        this.handle_signal().await;
                    }
                }.fuse() => {}
                _ = async {
                    loop {
                        let Some(completion) = this.cmd_running.next().await else {
                            continue;
                        };
                        let completion = completion.unwrap();

                        trace!("Signalling completion to arbiter");
                        this.signal.lock().await.send(QueueMessage::CommandComplete(1)).expect("Controller queue closed");
                        let cid = completion.0.cid;
                        trace!("Completed {:?}, queueing completion", cid);
                        this.outbound_manager.push(
                            Response::Capsule {
                                completion: (*completion.0.as_bytes()).try_into().unwrap(),
                                data: completion.1,
                            }
                        ).await;
                    }
                }.fuse() => {}
                _ = async {
                    loop {
                        this.outbound_manager.run(&this.port).await
                    }
                }.fuse() => {}
            }
        }
    }

    async fn handle_signal(self: &Arc<Self>) {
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

                    if old == 0 {
                        debug!("Attempting to start commands from signal");
                        let mut pos = 0;
                        while let Some((j, p)) = self.try_start_command(pos).await {
                            pos = p;
                            self.cmd_running.push(j).await
                        }
                    }
                }
                ControllerMessage::Reset => todo!(),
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
    async fn ingest(self: &Arc<Self>) -> Result<IngestState, FabricError> {
        match self.port.receive().await {
            Ok(Message::Capsule {
                command,
                command_data,
            }) => {
                let sqe: SubmissionQueueEntry = zerocopy::transmute!(command);

                trace!("Received SQE with CID: {}", sqe.header.command_id);
                if Q::immediate(&sqe) {
                    let head = self.queue.lock().await.skip_cmd();
                    // The command data isn't fetched here.
                    // TCP is the only fabric that is supported currently and,
                    // TCP fabrics commands always deliver data in capsule.
                    // fixme for RDMA
                    match sqe.header.command_opcode {
                        // fabrics
                        0x7f => {
                            self.try_start_fabrics_command(sqe, command_data, head)
                                .await
                        }
                        0x18 => {
                            debug!("Keep alive");
                            self.outbound_manager
                                .push(Response::Capsule {
                                    completion: zerocopy::transmute!(CompletionQueueEntry::new(
                                        sqe.header.command_id,
                                        CompletionStatus::success(),
                                        head,
                                        0u64
                                    )),
                                    data: Vec::new(),
                                })
                                .await
                        }

                        _ => unreachable!("Unexpected immediate command"),
                    };
                    return Ok(IngestState::Immediate);
                }

                // Only add data entry if the command actually requires command data.
                if CommandDataDirection::from_u8(sqe.header.command_opcode).inbound() {
                    let cmd_data = if command_data.is_empty() {
                        if sqe.data_ptr.len() == 0 {
                            // Indicates that the data is *actually* received.
                            // todo: Definitely need a better way to manage vectored data.
                            // This allocates memory unnecessarily.
                            vec![Box::from([])]
                        } else {
                            vec![]
                        }
                    } else {
                        vec![command_data]
                    };
                    let None = self
                        .data
                        .lock()
                        .await
                        .insert(sqe.header.command_id, cmd_data)
                    else {
                        error!("Host submitted duplicate command ID to queue, returning error");
                        let ptr = self.queue.lock().await.skip_cmd();
                        self.outbound_manager
                            .push(Response::Capsule {
                                completion: zerocopy::transmute!(CompletionQueueEntry::new(
                                    sqe.header.command_id,
                                    CompletionStatus::new_simple(
                                        NvmeGenericStatus::CommandIdConflict
                                    ),
                                    ptr,
                                    0u64,
                                )),
                                data: vec![],
                            })
                            .await;
                        return Ok(IngestState::None);
                    };
                }

                let mut q = self.queue.lock().await;
                let Ok(()) = q.push(sqe.clone()) else {
                    error!("Queue overflow, returning \"internal error\"");

                    self.outbound_manager
                        .push(Response::Capsule {
                            completion: zerocopy::transmute!(CompletionQueueEntry::new(
                                sqe.header.command_id,
                                CompletionStatus::new_simple(NvmeGenericStatus::CommandIdConflict),
                                q.skip_cmd(),
                                0u64
                            )),
                            data: vec![],
                        })
                        .await;
                    return Ok(IngestState::None);
                };

                Ok(IngestState::TryStart)
            }
            Ok(Message::CommandData { command_id, data }) => {
                trace!("Got command data");
                let cid = CommandId::new(command_id);
                use std::collections::btree_map::Entry;
                match self.data.lock().await.entry(cid) {
                    Entry::Occupied(mut entry) => *entry.get_mut() = data,
                    Entry::Vacant(entry) => {
                        warn!("Command data entry was not setup");
                        entry.insert(data);
                    }
                }
                Ok(IngestState::None)
            }
            Ok(Message::FabricError(e)) => {
                match e {
                    FabricError::IsShutdown => {
                        error!("Port is shutdown");
                    }
                    FabricError::HostShutdown => {
                        error!("Host shutdown fabric, cleaning up.");
                        self.port.disconnect(Box::new(())).await;
                    }
                    FabricError::Shutdown(p) => {
                        error!("Port reported an error and must be shutdown");
                        self.port.disconnect(p).await;
                    }
                    FabricError::DataError(cid) => {
                        // fixme: I cant be bothered fixing this right now
                        // At this point SQEs have in capsule data, and dont submit their SQEs first.
                        self.data_error(CommandId::new(cid)).await;
                        // Just keep going, pretend everything's fine.
                    }
                }
                Ok(IngestState::None)
            }
            Err(e) => {
                error!("Port returned {e}");
                Err(FabricError::IsShutdown)
            }
        }
    }

    /// Polls [Self::ingest]. If the command state is changed (i.e. new commands/data present)
    /// then this will try to start commands.
    ///
    /// This fn can return `Some` when an immediate command is processed.
    /// If this occurs the controller must send the response to the port.
    async fn manage_ingest(self: &Arc<Self>) {
        let rc = self.ingest().await;
        let try_start;

        match rc {
            Ok(IngestState::TryStart) => {
                try_start = true;
                // Command is added, so this has increased from `0` to `1`
                if self.queue.lock().await.len() == 1 {
                    let Ok(()) = self.signal.lock().await.send(QueueMessage::Idle(false)) else {
                        // Fixme?
                        panic!("What? Controller is gone?")
                    };
                }
            }
            Ok(IngestState::None) => {
                try_start = true;
                warn!("Received non-command, but this is not handled.")
            }
            Ok(IngestState::Immediate) => {
                try_start = false;
            }
            Err(_) => {
                todo!()
            }
        }
        trace!("Ingested");
        if try_start {
            debug!("Attempting to start commands");
            let mut pos = 0;
            while let Some((j, p)) = self.try_start_command(pos).await {
                pos = p;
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
        self: &Arc<Self>,
        at: usize,
    ) -> Option<(
        JoinHandle<(CompletionQueueEntry<Complete>, Vec<Box<[u8]>>)>,
        usize,
    )> {
        // todo: Change this to a memory quota
        // Otherwise this will absolutely run out of memory on request.
        const FETCH_DATA_POS: usize = 64;

        // We can only start commands if we have a ticket.
        if self.has_ticket() {
            let mut count = at;
            let mut queue = self.queue.lock().await;

            while let Some(sqe) = queue.inspect(count) {
                match self.inspect_cmd(sqe).await {
                    Inspected::Ready => {
                        if self.claim_ticket() {
                            let Some((sqe, head)) = queue.get(count) else {
                                unreachable!()
                            };

                            trace!(
                                "Preparing CID: {}, SQ_head {head:#x}",
                                sqe.header.command_id
                            );

                            // If inbound data is required then fetch it from the data manager.
                            // If not then just construct empty data.
                            let data = if CommandDataDirection::from_u8(sqe.header.command_opcode)
                                .inbound()
                            {
                                let Some(data) =
                                    self.data.lock().await.remove(&sqe.header.command_id)
                                else {
                                    unreachable!()
                                };
                                data
                            } else {
                                vec![]
                            };

                            return self
                                .try_start_command_inner(head, sqe, data)
                                .await
                                .map(|j| (j, count));
                        }
                    }

                    Inspected::WaitingForData => {
                        if count < FETCH_DATA_POS
                            && !sqe
                                .state()
                                .contains(super::command::queue::EntryState::FETCHED_DATA)
                        {
                            debug!(cid = ?sqe.header.command_id, "Fetching data");
                            if sqe.data_ptr.len() > 0 {
                                let Ok(()) = self
                                    .port
                                    .receive_data(sqe.header.command_id, sqe.data_ptr)
                                    .await
                                else {
                                    let Some((sqe, head)) = queue.get(count) else {
                                        unreachable!()
                                    };
                                    self.outbound_manager
                                        .push(Response::Capsule {
                                            completion: zerocopy::transmute!(
                                                CompletionQueueEntry::new(
                                                    sqe.header.command_id,
                                                    CompletionStatus::new_simple(
                                                        NvmeGenericStatus::TransientTransportError
                                                    ),
                                                    head,
                                                    0u64,
                                                )
                                            ),
                                            data: vec![],
                                        })
                                        .await;
                                    // Skip incrementing the count.
                                    // We need to fetch the same index on the next loop.
                                    continue;
                                };
                            }
                            sqe.fetched_data();
                        } else {
                            trace!(cid = %sqe.header.command_id, "Not fetching data")
                        }
                    }
                }
                count += 1;
            }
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
    async fn try_start_command_inner(
        self: &Arc<Self>,
        head: u16,
        cmd: SubmissionQueueEntry,
        data: Vec<Box<[u8]>>,
    ) -> Option<JoinHandle<(CompletionQueueEntry<Complete>, Vec<Box<[u8]>>)>> {
        let t = Q::get_cmd_processor(self);
        Some(tokio::spawn(async move {
            t.run(cmd, data)
                .await
                .map(|(c, d)| (c.set_head_ptr(head), d))
                .await
        }))
    }

    async fn inspect_cmd(&self, sqe: &SubmissionQueueEntry) -> Inspected {
        // todo: Check prerequisites
        if CommandDataDirection::from_u8(sqe.header.command_opcode).inbound() {
            let l = self.data.lock().await;
            match l.get(&sqe.header.command_id) {
                None => panic!("Inbound command does not have associated data entry"),
                Some(v) => {
                    if v.is_empty() {
                        Inspected::WaitingForData
                    } else {
                        Inspected::Ready
                    }
                }
            }
        } else {
            Inspected::Ready
        }
    }

    /// Attempts to run the fabrics command.
    ///
    /// Note: On error, this will fail silently and pass the error directly to the host.
    #[instrument(skip_all, name = "do_fabrics_command")]
    async fn try_start_fabrics_command(
        &self,
        cmd: SubmissionQueueEntry,
        data: Box<[u8]>,
        head: u16,
    ) {
        let Some(cmd) = FabricsCommand::from_command(cmd.clone()) else {
            error!("Invalid fabrics command");
            self.outbound_manager
                .push(Response::Capsule {
                    completion: zerocopy::transmute!(CompletionQueueEntry::new(
                        cmd.header.command_id,
                        CompletionStatus::new_simple(NvmeGenericStatus::InvalidFieldInCommand),
                        head,
                        0u64,
                    )),
                    data: vec![],
                })
                .await;
            return;
        };

        self.do_fabrics_command(cmd, data, head).await;
    }

    async fn do_fabrics_command(&self, cmd: FabricsCommand, data: Box<[u8]>, head: u16) {
        let cid = cmd.cid;
        let rc = self
            .fabric_state
            .lock()
            .await
            .process_command(cmd, data)
            .await;
        match rc {
            FabricsCommandResult::Connect(_, _) => unreachable!(),
            FabricsCommandResult::GetProperty(offset) => {
                let Some(ctl) = self.controller.upgrade() else {
                    panic!("Controller is gone?")
                };
                match ctl.get_property(offset) {
                    Ok(v) => {
                        let c =
                            CompletionQueueEntry::new(cid, CompletionStatus::success(), head, v);
                        self.send_cqe(c, vec![]).await;
                    }
                    Err(NvmeGenericStatus::InvalidFieldInCommand) => {
                        CompletionQueueEntry::new(cid, CompletionStatus::success(), head, 0);
                        self.send_cqe(
                            CompletionQueueEntry::new(
                                cid,
                                CompletionStatus::new_simple(
                                    NvmeGenericStatus::InvalidFieldInCommand,
                                ),
                                head,
                                offset_of!(SubmissionQueueEntry, dword_10) as u64,
                            ),
                            vec![],
                        )
                        .await;
                    }
                    Err(e) => {
                        self.send_cqe(
                            CompletionQueueEntry::new(
                                cid,
                                CompletionStatus::new_simple(e),
                                head,
                                0,
                            ),
                            vec![],
                        )
                        .await;
                    }
                }
            }
            FabricsCommandResult::SetProperty(offset, value) => {
                let Some(ctl) = self.controller.upgrade() else {
                    panic!("Controller is gone?")
                };

                match ctl.set_property(offset, value) {
                    Ok(()) => {
                        let c =
                            CompletionQueueEntry::new(cid, CompletionStatus::success(), head, 0);
                        self.send_cqe(c, vec![]).await;
                    }
                    Err(NvmeGenericStatus::InvalidFieldInCommand) => {
                        CompletionQueueEntry::new(cid, CompletionStatus::success(), head, 0);
                        self.send_cqe(
                            CompletionQueueEntry::new(
                                cid,
                                CompletionStatus::new_simple(
                                    NvmeGenericStatus::InvalidFieldInCommand,
                                ),
                                head,
                                offset_of!(SubmissionQueueEntry, dword_10) as u64,
                            ),
                            vec![],
                        )
                        .await;
                    }
                    Err(e) => {
                        self.send_cqe(
                            CompletionQueueEntry::new(
                                cid,
                                CompletionStatus::new_simple(e),
                                head,
                                0,
                            ),
                            vec![],
                        )
                        .await;
                    }
                }
            }
            FabricsCommandResult::Complete(_) => {}
        }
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

    fn has_ticket(&self) -> bool {
        if std::any::TypeId::of::<Q>() == std::any::TypeId::of::<Admin>() {
            return true;
        }
        self.available_commands.load(Ordering::Relaxed) > 0
    }

    fn claim_ticket(&self) -> bool {
        if std::any::TypeId::of::<Q>() == std::any::TypeId::of::<Admin>() {
            return true;
        }

        // Performs a checked synchronized sub on `self.avaliable_commands`
        // At the time of writing this shouldn't ever fail, because only one command will be started at a time.
        loop {
            let value = self.available_commands.load(Ordering::Acquire);
            if value == 0 {
                return false;
            }
            if self
                .available_commands
                .compare_exchange_weak(value, value - 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return true;
            } else {
                warn!("Ticket contended")
            }
        }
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
    /// This fn will return `false` when the queue is empty or a response is unable to be sent due
    /// to a transport error.
    async fn run_one(&self, port: &dyn crate::fabric::Port) -> bool {
        // todo: Ideally I'd like to eliminate the performance overhead of locking the mutex
        let mut l = self.futures.lock().await;
        match l.pop_front() {
            Some(r) => {
                drop(l);
                trace!("Submitting completion");
                match port.send(r).await {
                    Ok(()) => true,
                    Err(e) => {
                        warn!("Failed to send CQE");
                        let mut l = self.futures.lock().await;
                        l.push_front(e);
                        drop(l);
                        false
                    }
                }
            }
            None => false,
        }
    }

    /// Submits all completions in the queue to the port.
    async fn run(&self, port: &PortReceiver) {
        let p = port.port.read().await;
        while self.run_one(&**p).await {}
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

enum IngestState {
    /// No change to state.
    /// Do nothing.
    None,

    /// A command may be ready to start.
    /// Check the queue for commands to start.
    TryStart,

    /// An immediate command has been processed,
    /// and the result has been submitted to the completion queue.
    Immediate,
}

pub enum Unbound {}
pub enum Admin {}

impl Bound for Admin {
    type CommandProcessor = processing::admin::AdminCommandProcessor;
    fn immediate(sqe: &SubmissionQueueEntry) -> bool {
        is_immediate(sqe)
    }

    fn get_cmd_processor(q: &Arc<QueueWorker<Self>>) -> Self::CommandProcessor {
        processing::admin::AdminCommandProcessor::new(q)
    }
}

pub enum IoQueue {}

impl Bound for IoQueue {
    //fixme: Temporarily set to admin, I'll get to it
    type CommandProcessor = processing::io::IoCommandProcessor;

    fn immediate(sqe: &SubmissionQueueEntry) -> bool {
        is_fabric_immediate(sqe)
    }

    fn get_cmd_processor(q: &Arc<QueueWorker<Self>>) -> Self::CommandProcessor {
        let Some(ctl) = q.controller.upgrade() else {
            panic!("Controller was dropped too early")
        };

        processing::io::IoCommandProcessor { controller: ctl }
    }
}
pub(super) enum ConnectedQueue {
    Admin(QueueWorker<Admin>),
    IoQueue(QueueWorker<IoQueue>),
    Aborted,
}

pub(super) trait Bound: Sized + Sync + Send + 'static {
    type CommandProcessor: CommandProcessor;

    fn immediate(sqe: &SubmissionQueueEntry) -> bool;
    fn get_cmd_processor(q: &Arc<QueueWorker<Self>>) -> Self::CommandProcessor;
}

enum Inspected {
    Ready,
    WaitingForData,
}

struct PortReceiver {
    port: tokio::sync::RwLock<Box<dyn crate::fabric::Port>>,
}

impl PortReceiver {
    fn new(port: Box<dyn crate::fabric::Port>) -> Self {
        Self {
            port: tokio::sync::RwLock::new(port),
        }
    }

    async fn receive(&self) -> anyhow::Result<Message> {
        self.port.read().await.receive().await
    }

    async fn send(&self, message: Response) -> Result<(), Response> {
        self.port.write().await.send(message).await
    }

    async fn receive_data(&self, command: CommandId, sgl: SglDescriptorRaw) -> anyhow::Result<()> {
        self.port.read().await.receive_data(command.raw(), sgl)
    }

    async fn disconnect(&self, err: Box<holo_nvme::fabric::PortError>) {
        self.port.write().await.disconnect(err).await
    }
}

/// Assumes the SQE was submitted to the admin queue and determines if the command can skip the queue.
const fn is_immediate(sqe: &SubmissionQueueEntry) -> bool {
    use crate::nvm::command::admin;

    if is_fabric_immediate(sqe) {
        return true;
    }

    let opcode = sqe.header.command_opcode;
    opcode == admin::AdminCommand::KeepAlive as u8 || opcode == admin::AdminCommand::Abort as u8
}

pub const fn is_fabric_immediate(sqe: &SubmissionQueueEntry) -> bool {
    use crate::nvm::command::fabrics;
    sqe.header.command_opcode == fabrics::FabricHeaderOpcode::Fabrics as u8
        && (sqe.nsid.0 as u8 == fabrics::FabricOpcode::Disconnect as u8
            || sqe.nsid.0 as u8 == fabrics::FabricOpcode::PropertyGet as u8
            || sqe.nsid.0 as u8 == fabrics::FabricOpcode::PropertySet as u8)
}

#[cfg(test)]
mod tests {
    use super::super::tests::{MessageOnlyPort, TestPort};
    use super::*;
    use crate::fabric::{Message, PortInformation, Response};
    use crate::nvm::{ControllerDynamic, Subsystem};
    use futures_util::future::BoxFuture;
    use holo_common::command::{NamespaceId, SglDescriptorRaw};
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::select;
    use tokio::time::timeout;

    #[tokio::test]
    async fn ctl_connect() {
        let sys = Arc::new(Subsystem {
            controllers: ControllerDynamic::new_test(),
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
        let port = PortReceiver::new(Box::new(port));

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
        let port = PortReceiver::new(Box::new(port));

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

    #[tokio::test]
    async fn ctl_get_properties() {
        let sys = Arc::new(Subsystem::new_test());

        let (port, mut host) = MessageOnlyPort::new();
        let q = QueueWorker::new(Box::new(port), sys.clone());

        host.send(Message::Capsule {
            command: *include_bytes!("../../../tests/packets/connect-args"),
            command_data: Box::new(*include_bytes!(
                "../../../tests/packets/connect-data-ctl-ffff"
            )),
        })
        .await;

        let ConnectedQueue::Admin(q) = q.connect().await else {
            panic!()
        };
        let _rt = tokio::spawn(q.run());
        let connect_resp = timeout(Duration::from_millis(50), host.receive())
            .await
            .unwrap();

        let Response::Capsule { completion, .. } = connect_resp;
        assert_eq!(
            u16::from_le_bytes((&completion[2..4]).try_into().unwrap()),
            0
        );

        host.send(Message::Capsule {
            command: *include_bytes!("../../../tests/packets/get-property-cap"),
            command_data: Box::from([]),
        })
        .await;

        let Response::Capsule { completion, .. } =
            timeout(Duration::from_millis(50), host.receive())
                .await
                .unwrap();

        let properties = u64::from_le_bytes(completion[0..8].try_into().unwrap());
        assert_eq!(0x8000820ff01ffff, properties);

        let Response::Capsule { completion, .. } = connect_resp;
        assert_eq!(
            u16::from_le_bytes((&completion[14..16]).try_into().unwrap()),
            0
        );
    }

    #[tokio::test]
    async fn handle_multiple_commands() {
        let sys = Arc::new(Subsystem::new_test());

        let (port, mut host) = MessageOnlyPort::new();

        host.send(Message::Capsule {
            command: *include_bytes!("../../../tests/packets/connect-args"),
            command_data: Box::from(*include_bytes!(
                "../../../tests/packets/connect-data-ctl-ffff"
            )),
        })
        .await;

        let q = QueueWorker::new(Box::new(port), sys.clone());
        let ConnectedQueue::Admin(q) = q.connect().await else {
            panic!()
        };

        let Response::Capsule { completion, .. } =
            timeout(Duration::from_millis(50), host.receive())
                .await
                .unwrap();
        assert_eq!(
            u16::from_le_bytes(completion[14..16].try_into().unwrap()),
            0
        );

        let task = tokio::spawn(q.run());

        host.send(Message::Capsule {
            command: *include_bytes!("../../../tests/packets/get-property-cap"),
            command_data: Box::from([]),
        })
        .await;
        host.send(Message::Capsule {
            command: *include_bytes!("../../../tests/packets/get-property-cap"),
            command_data: Box::from([]),
        })
        .await;

        assert!(!task.is_finished());
        let Response::Capsule { completion, .. } =
            timeout(Duration::from_millis(50), host.receive())
                .await
                .unwrap();
        assert_eq!(
            u16::from_le_bytes(completion[14..16].try_into().unwrap()),
            0
        );

        let Response::Capsule { completion, .. } =
            timeout(Duration::from_millis(50), host.receive())
                .await
                .unwrap();
        assert_eq!(
            u16::from_le_bytes(completion[14..16].try_into().unwrap()),
            0
        );
    }

    #[tokio::test]
    async fn controller_ready() {
        let sys = Arc::new(Subsystem::new_test());

        let (port, mut host) = MessageOnlyPort::new();

        host.send(Message::Capsule {
            command: *include_bytes!("../../../tests/packets/connect-args"),
            command_data: Box::from(*include_bytes!(
                "../../../tests/packets/connect-data-ctl-ffff"
            )),
        })
        .await;

        let q = QueueWorker::new(Box::new(port), sys.clone());
        let ConnectedQueue::Admin(q) = q.connect().await else {
            panic!()
        };

        let _rc = tokio::spawn(q.run());

        let Response::Capsule { completion, .. } =
            timeout(Duration::from_millis(50), host.receive())
                .await
                .unwrap();
        assert_eq!(
            u16::from_le_bytes(completion[14..16].try_into().unwrap()),
            0
        );

        host.send(Message::Capsule {
            command: *include_bytes!("../../../tests/packets/property-set-cc-en"),
            command_data: Box::from([]),
        })
        .await;

        let Response::Capsule { completion, .. } =
            timeout(Duration::from_millis(50), host.receive())
                .await
                .unwrap();
        assert_eq!(completion[14..16], [0, 0]);

        tokio::time::sleep(Duration::from_millis(50)).await;

        host.send(Message::Capsule {
            command: *include_bytes!("../../../tests/packets/get-property-csts"),
            command_data: Box::from([]),
        })
        .await;

        let Response::Capsule { completion, .. } =
            timeout(Duration::from_millis(50), host.receive())
                .await
                .unwrap();
        assert_eq!(
            u64::from_le_bytes(completion[0..8].try_into().unwrap()) & 1,
            1
        );
    }

    #[tokio::test]
    async fn identify_controller() {
        let sys = Arc::new(Subsystem::new_test());
        let ctl = Controller::new_test();

        let (port, mut host) = MessageOnlyPort::new();
        let queue = QueueWorker::<Admin>::new_test(port, &sys, &ctl, 1);

        tokio::spawn(ctl.clone().arbiter());
        tokio::spawn(queue.run());

        host.send(Message::Capsule {
            command: *include_bytes!("../../../tests/packets/identify-ctl"),
            command_data: Box::from([]),
        })
        .await;

        let t = host.receive().await;
        match t {
            Response::Capsule { completion, data } => {
                assert_eq!(completion[14..16], [0, 0]);
                assert_eq!(data.len(), 1);
            }
        }
    }

    struct FailPort;

    impl holo_nvme::fabric::Port for FailPort {
        fn receive(&self) -> BoxFuture<'_, anyhow::Result<Message>> {
            async { Ok(Message::FabricError(FabricError::IsShutdown)) }.boxed()
        }

        fn send(&self, message: Response) -> BoxFuture<'_, Result<(), Response>> {
            async { Err(message) }.boxed()
        }

        fn receive_data(&self, _command: u16, _count: SglDescriptorRaw) -> anyhow::Result<()> {
            unimplemented!()
        }

        fn disconnect(
            &mut self,
            _err: Box<holo_nvme::fabric::PortError>,
        ) -> BoxFuture<'static, ()> {
            unimplemented!()
        }

        fn port_info(&self) -> PortInformation {
            unimplemented!()
        }
    }

    #[tokio::test]
    async fn send_fail() {
        let obm = OutboundManager::new();
        obm.push(Response::Capsule {
            completion: [0; _],
            data: vec![],
        })
        .await;

        let port = FailPort;
        let port = PortReceiver::new(Box::new(port));
        obm.run(&port).await;

        let t = obm.futures.lock().await;
        assert_eq!(t.len(), 1);
        return;
    }

    #[tokio::test]
    async fn arbiter_idle() {
        let mut ctl = BTreeMap::new();
        let mut queues = BTreeMap::new();

        for i in 1..33 {
            let (ctl_f, que) = signalling::create_fifo();
            queues.insert(i, (que, QueueState::new()));
            ctl.insert(i, ctl_f);
        }

        for (_, f) in ctl.iter_mut() {
            f.send(QueueMessage::Idle(true)).unwrap();
        }

        let mut a = Arbiter::new(4);
        a.run(&mut queues).await;

        assert_eq!(a.outstanding, PARALLEL_COMMANDS)
    }

    #[tokio::test]
    async fn arbiter_run_simple() {
        let mut a = Arbiter::new(4);

        let mut ctl = BTreeMap::new();
        let mut queues = BTreeMap::new();

        for i in 1..33 {
            let (ctl_f, que) = signalling::create_fifo();
            queues.insert(i, (que, QueueState::new()));
            ctl.insert(i, ctl_f);
        }

        tokio::spawn(async move {
            loop {
                a.run(&mut queues).await;
            }
        });

        for _ in 0..3 {
            tokio::time::sleep(Duration::from_millis(10)).await;

            let mut permit_count = 0;
            for (_, f) in ctl.range_mut(1..17) {
                match f.try_recv().await.unwrap() {
                    Some(ControllerMessage::StartCommands(c @ 4)) => permit_count += c,
                    err => panic!("unexpected {err:?}"),
                };
            }
            for (_, f) in ctl.range_mut(1..33) {
                match f.try_recv().await {
                    Ok(None) => {}
                    e => panic!("unexpected {e:?}"),
                }
            }
            assert_eq!(permit_count, 64);

            for (_, f) in ctl.range_mut(1..17) {
                f.send(QueueMessage::CommandComplete(4)).unwrap();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;

            let mut permit_count = 0;
            for (_, f) in ctl.range_mut(17..33) {
                match f.try_recv().await.unwrap() {
                    Some(ControllerMessage::StartCommands(c @ 4)) => permit_count += c,
                    err => panic!("unexpected {err:?}"),
                };
            }

            for (_, f) in ctl.range_mut(17..33) {
                f.send(QueueMessage::CommandComplete(4)).unwrap();
            }
            for (_, f) in ctl.range_mut(1..33) {
                match f.try_recv().await {
                    Ok(None) => {}
                    e => panic!("unexpected {e:?}"),
                }
            }
            assert_eq!(permit_count, 64);
        }
    }

    #[tokio::test]
    async fn io_runs_commands() {
        let sys = Arc::new(Subsystem::new_test());
        let ctl = Controller::new_test();
        let mut io_sets = ctl.io_sets.write().await;

        io_sets.container.insert(
            NamespaceId(1),
            Arc::new(
                processing::io::BogusProcessor::new(
                    "\
block_size = 4096
indicated_capacity = 1
indicated_len = 1
        ",
                )
                .unwrap(),
            ),
        );
        drop(io_sets);

        let (port, mut host) = MessageOnlyPort::new();
        let queue = QueueWorker::<IoQueue>::new_test(port, &sys, &ctl, 1);

        tokio::spawn(ctl.clone().arbiter());
        tokio::time::sleep(Duration::from_millis(10)).await;
        tokio::spawn(queue.run());

        for i in 0..0x1000 {
            info!("Iteration: {i}");
            host.send(Message::Capsule {
                command: *include_bytes!("../../../tests/packets/command_read_lba_zero"),
                command_data: Box::new([]),
            })
            .await;

            let Response::Capsule { completion, .. } =
                tokio::time::timeout(Duration::from_millis(1000), host.receive())
                    .await
                    .unwrap();
            assert_eq!(completion[14..16], [0, 0]);
        }
    }
}

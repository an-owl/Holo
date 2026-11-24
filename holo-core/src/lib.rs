extern crate self as holo_nvme;

use crate::command::io::NvmIoNamespace;
use crate::controller::{ConnectedQueue, Controller, ControllerId, processing};
use anyhow::bail;
use holo_common::command::IoCommandEngine;
use holo_common::command::{FabricsStatus, GeneralStatus, NamespaceId, NvmeGenericStatus};
use holo_fabric::{FabricInit, FabricManagement, Port, locate_fabrics_config};
use std::collections::BTreeMap;
use std::sync::Arc;
use tracing::{debug, error, info, instrument, trace, warn};

pub mod command;
mod controller;

pub type MessageSubsystem = Subsystem;

pub struct Subsystem {
    controllers: ControllerDynamic,
    fabric: Vec<Box<dyn FabricManagement>>,
}

impl Subsystem {
    /// Crates a new subsystem using the provided configuration.
    ///
    /// The configuration mass be passed in the TOML format.

    #[instrument(skip_all)]
    pub async fn new<Fab: FabricManagement + FabricInit>(
        config: &str,
    ) -> anyhow::Result<Arc<Self>> {
        let fabrics = locate_fabrics_config(config)?;
        let io_sets = Arc::new(tokio::sync::RwLock::new(Self::load_drivers(config).await?));
        let subsys = Arc::new(Self {
            controllers: ControllerDynamic::new(io_sets.clone()),
            fabric: Vec::from([Box::new(Fab::init(&fabrics)?) as Box<dyn FabricManagement>]),
        });

        Ok(subsys)
    }

    #[cfg(test)]
    pub(crate) fn new_test() -> Self {
        Self {
            controllers: ControllerDynamic::new_test(),
            fabric: vec![],
        }
    }

    pub async fn run(self: Arc<Self>) {
        self.connect_management().await;
    }

    /// Waits for a port to connect, and spawns a new task to manage the "connect" command.
    async fn connect_management(self: Arc<Self>) {
        loop {
            // Yield, but that is reserved
            let mut yeid = true;
            for i in self.fabric.iter() {
                if let std::task::Poll::Ready(state) = futures_util::poll!(i.connect()) {
                    yeid = false;
                    if let Ok(port) = state {
                        tokio::spawn(self.clone().run_queue(port));
                    }
                }
            }
            if yeid {
                futures_util::pending!();
            }
        }
    }

    #[instrument(skip_all)]
    async fn run_queue(self: Arc<Self>, port: Box<dyn Port>) {
        let unbound = controller::QueueWorker::new(port, self);
        let connect = unbound.connect().await;
        info!("Queue connected");
        match connect {
            ConnectedQueue::Admin(bound) => bound.run().await,
            ConnectedQueue::IoQueue(bound) => bound.run().await,
            ConnectedQueue::Aborted => return,
        }
    }

    async fn load_drivers(toml: &str) -> anyhow::Result<NamespaceContainer> {
        // todo: This is fine for now, but this is wholly inadequate for the future.
        // This must be changed to a driver->processor model, where a driver can output multiple processors.

        let toml: toml::Table = toml::from_str(toml)?;
        let drivers_tab = match toml.get("driver") {
            Some(toml::Value::Table(p)) => p,
            Some(_) => bail!("Expected \"driver\" to be a table"),
            None => return Ok(NamespaceContainer::new()),
        };

        let mut proc = NamespaceContainer::new();

        for (name, value) in drivers_tab.iter() {
            let toml::Value::Table(table) = value else {
                warn!("Detected invalid field in configuration: {}", name);
                continue;
            };

            // todo: Replace with a proper manifest.
            let ns = match &**name {
                processing::io::BogusProcessor::NAME => {
                    processing::io::BogusProcessor::new(&table.to_string())
                        .map(|e| Arc::new(e) as Arc<dyn IoCommandEngine>)
                }
                processing::io::FileIo::NAME => processing::io::FileIo::new(&table.to_string())
                    .await
                    .map(|e| Arc::new(e) as Arc<dyn IoCommandEngine>),
                #[cfg(feature = "compute")]
                command::io::subsys_memory::NAME => {
                    let ns =
                        command::io::subsys_memory::ArcSlm::new(&table.to_string()).map(Arc::new);
                    if let Ok(ref ns) = ns {
                        let any = ns.clone() as Arc<dyn std::any::Any + Send + Sync + 'static>;
                        proc.add_special(any)
                    };
                    ns.map(|e| e as Arc<dyn IoCommandEngine>)
                }
                #[cfg(feature = "compute")]
                "compute" => {
                    let cs = command::io::compute::ComputeNamespace::new(&table.to_string())
                        .map(Arc::new);
                    if let Ok(ref ns) = cs {
                        let any = ns.clone() as Arc<dyn std::any::Any + Send + Sync + 'static>;
                        proc.add_special(any)
                    };
                    cs.map(|e| e as Arc<dyn IoCommandEngine>)
                }
                e => {
                    warn!("Unknown driver {e}");
                    continue;
                }
            };

            match ns {
                Ok(p) => {
                    proc.insert(p);
                }
                Err(e) => {
                    warn!("Error loading {name}: {e}");
                }
            }
        }

        Ok(proc)
    }
}

trait ControllerAlloc {
    async fn get_controller_id(&self, cid: ControllerId) -> Result<Arc<Controller>, GeneralStatus>;

    /// Allocates a new controller for a connect command with [ControllerId::DYN_ALLOC_CTL]
    ///
    /// Returns [command::FabricsStatus::ControllerBusy] when no controllers are available.
    async fn allocate_controller(&self) -> Result<Arc<Controller>, GeneralStatus>;
}

pub struct ControllerDynamic {
    allocated: tokio::sync::RwLock<BTreeMap<ControllerId, Arc<Controller>>>,
    io_sets: Arc<tokio::sync::RwLock<NamespaceContainer>>,
}

impl ControllerDynamic {
    fn new(io_sets: Arc<tokio::sync::RwLock<NamespaceContainer>>) -> Self {
        ControllerDynamic {
            allocated: tokio::sync::RwLock::new(BTreeMap::new()),
            io_sets,
        }
    }

    #[cfg(test)]
    pub(crate) fn new_test() -> Self {
        Self {
            allocated: tokio::sync::RwLock::new(BTreeMap::new()),
            io_sets: Arc::new(tokio::sync::RwLock::new(NamespaceContainer::new())),
        }
    }
}

impl ControllerAlloc for ControllerDynamic {
    #[instrument(skip(self))]
    async fn get_controller_id(&self, cid: ControllerId) -> Result<Arc<Controller>, GeneralStatus> {
        match cid {
            ControllerId::STATIC_AUTO_CTL | ControllerId(0xfff0..=0xffff) => {
                error!("Invalid controller ID");
                Err(NvmeGenericStatus::InvalidFieldInCommand.into())
            }

            id => {
                trace!("Requested existing controller");
                let l = self.allocated.read().await;
                l.get(&id)
                    .cloned()
                    .ok_or(NvmeGenericStatus::InvalidFieldInCommand.into())
            }
        }
    }

    #[instrument(skip_all)]
    async fn allocate_controller(&self) -> Result<Arc<Controller>, GeneralStatus> {
        let l = self.allocated.read().await;

        let mut tgt_id = None;
        for (i, cid) in l.keys().enumerate() {
            if i > ControllerId::INVALID_ID_RANGE.start as usize {
                break;
            }

            if cid.0 as usize != i {
                tgt_id = Some(ControllerId(i as u16));
            }
        }

        // Controllers are contiguous, append one.
        if tgt_id.is_none() && ControllerId::INVALID_ID_RANGE.start > l.len() as u16 {
            tgt_id = Some(ControllerId(l.len() as u16))
        }

        drop(l);
        let tgt_id = tgt_id
            .ok_or(GeneralStatus::Fabrics(FabricsStatus::ControllerBusy))
            .inspect_err(|_| error!("Failed to allocate controller"))?;

        debug!("Allocating controller {:?}", tgt_id);
        let ctl = Arc::new(Controller::new(tgt_id, self.io_sets.clone()));
        self.allocated.write().await.insert(tgt_id, ctl.clone());
        Ok(ctl)
    }
}

struct NamespaceContainer {
    container: BTreeMap<NamespaceId, Arc<dyn IoCommandEngine>>,
    special: BTreeMap<NamespaceId, Arc<dyn std::any::Any + Send + Sync + 'static>>,
}

impl NamespaceContainer {
    fn new() -> Self {
        Self {
            container: BTreeMap::new(),
            special: BTreeMap::new(),
        }
    }

    /// Inserts a namespace into the namespace list allocating it an ID.
    fn insert(&mut self, proc: Arc<dyn IoCommandEngine>) {
        let mut expected = 1;
        // todo: This is O=N, but I can get this down.
        // I could use an array with a linked free list, this would be O=1
        // This will be necessary for larger implementations
        for i in self.container.keys() {
            if i.0 != expected {
                expected += 1;
                break;
            }
            expected += 1;
        }
        let new_nsid = NamespaceId(expected);
        self.container.insert(new_nsid, proc);
    }

    /// Inserts a namespace into the namespace list using a file descriptor.
    ///
    /// This is intended for use with the subsystem memory command set.
    #[expect(unused)]
    fn insert_with_file(
        &mut self,
        proc: Arc<dyn IoCommandEngine>,
        fd: std::os::fd::RawFd,
    ) -> Result<(), Arc<dyn IoCommandEngine>> {
        if self.container.contains_key(&NamespaceId(fd as u32)) {
            return Err(proc);
        }

        let None = self.container.insert(NamespaceId(fd as u32), proc) else {
            unreachable!()
        };
        Ok(())
    }

    /// Removes the namespace from the namespace list.
    #[expect(unused)]
    fn remove(&mut self, nsid: NamespaceId) {
        self.container.remove(&nsid);
    }

    fn get(&self, nsid: NamespaceId) -> Option<Arc<dyn IoCommandEngine>> {
        self.container.get(&nsid).cloned()
    }

    /// Returns in iterator yielding [NamespaceId]'s beginning at `start`.
    ///
    /// This is intended for use with [command::admin::AdminCommand::Identify]
    /// command to retrieve the "Active Namespace ID list".
    fn keys(&self, start: NamespaceId) -> impl Iterator<Item = NamespaceId> + '_ {
        self.container.range(start..).map(|(&nsid, _)| nsid)
    }

    pub(crate) fn add_special(&mut self, cmd: Arc<dyn std::any::Any + Send + Sync + 'static>) {
        let mut expected = 1;
        // todo: This is O=N, but I can get this down.
        // I could use an array with a linked free list, this would be O=1
        // This will be necessary for larger implementations
        for i in self.container.keys() {
            if i.0 != expected {
                expected += 1;
                break;
            }
            expected += 1;
        }
        let new_nsid = NamespaceId(expected);
        self.special.insert(new_nsid, cmd);
    }

    pub(crate) fn get_special(
        &self,
        nsid: NamespaceId,
    ) -> Option<Arc<dyn std::any::Any + Send + Sync + 'static>> {
        self.special.get(&nsid).cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::FutureExt;
    use futures_util::future::BoxFuture;
    use holo_common::command::identify::IdentifyArgs;
    use holo_common::command::{
        CompletionQueueEntry, CompletionStatus, NoHeadPtr, SglDescriptorRaw, SubmissionQueueEntry,
    };
    use holo_fabric::{Message, Port, PortError, PortInformation, Response};

    pub struct TestPort;

    impl Port for TestPort {
        fn receive(&self) -> BoxFuture<'_, anyhow::Result<Message>> {
            async {
                // note: Captured from Wireshark
                Ok(Message::Capsule {
                    command: *include_bytes!("../../tests/packets/connect-args"),
                    command_data: Box::from(*include_bytes!(
                        "../../tests/packets/connect-data-ctl-ffff"
                    )),
                })
            }
            .boxed()
        }

        fn send(&self, _message: Response) -> BoxFuture<'_, Result<(), Response>> {
            async { Ok(()) }.boxed()
        }

        fn receive_data(&self, _command: u16, _sgl: SglDescriptorRaw) -> anyhow::Result<()> {
            Ok(())
        }

        fn disconnect(&mut self, _err: Box<PortError>) -> BoxFuture<'static, ()> {
            unimplemented!()
        }

        fn port_info(&self) -> PortInformation {
            unimplemented!()
        }
    }

    pub struct MessageOnlyPort {
        queue: tokio::sync::Mutex<tokio::sync::mpsc::Receiver<Message>>,
        r_queue: tokio::sync::mpsc::Sender<Response>,
    }

    pub struct HostSidePort {
        tx: tokio::sync::mpsc::Sender<Message>,
        rx: tokio::sync::mpsc::Receiver<Response>,
    }

    impl MessageOnlyPort {
        pub fn new() -> (MessageOnlyPort, HostSidePort) {
            let (message_tx, message_rx) = tokio::sync::mpsc::channel(128);
            let (response_tx, response_rx) = tokio::sync::mpsc::channel(128);
            (
                MessageOnlyPort {
                    queue: tokio::sync::Mutex::new(message_rx),
                    r_queue: response_tx,
                },
                HostSidePort {
                    tx: message_tx,
                    rx: response_rx,
                },
            )
        }
    }

    impl HostSidePort {
        pub async fn send(&self, message: Message) {
            self.tx
                .send(message)
                .await
                .expect("Channel closed unexpectedly");
        }

        pub async fn receive(&mut self) -> Response {
            assert!(!self.rx.is_closed());
            self.rx.recv().await.expect("Channel closed unexpectedly")
        }
    }

    impl Port for MessageOnlyPort {
        fn receive(&self) -> BoxFuture<'_, anyhow::Result<Message>> {
            async move {
                self.queue
                    .lock()
                    .await
                    .recv()
                    .await
                    .ok_or(anyhow::format_err!("Port closed"))
            }
            .boxed()
        }

        fn send(&self, message: Response) -> BoxFuture<'_, Result<(), Response>> {
            async {
                self.r_queue.send(message).await.ok().unwrap();
                Ok(())
            }
            .boxed()
        }

        fn receive_data(&self, _: u16, _: SglDescriptorRaw) -> anyhow::Result<()> {
            Ok(())
        }

        fn disconnect(&mut self, _err: Box<PortError>) -> BoxFuture<'static, ()> {
            async {}.boxed()
        }

        fn port_info(&self) -> PortInformation {
            unimplemented!()
        }
    }

    struct Rock;

    impl IoCommandEngine for Rock {
        fn run_cmd<'a>(
            &'a self,
            _sqe: SubmissionQueueEntry,
            _data: Vec<Box<[u8]>>,
        ) -> BoxFuture<'a, BoxFuture<'static, (CompletionQueueEntry<NoHeadPtr>, Vec<Box<[u8]>>)>>
        {
            unimplemented!()
        }

        fn identify_ns(&self, _args: IdentifyArgs) -> BoxFuture<'_, (CompletionStatus, Box<[u8]>)> {
            unimplemented!()
        }
    }

    #[test]
    fn ns_container_alloc() {
        let mut nsc = NamespaceContainer::new();
        for _ in 0..32 {
            nsc.insert(Arc::new(Rock));
        }

        for (i, n) in nsc.container.keys().enumerate() {
            assert_eq!((i + 1) as u32, n.0);
        }

        if let Some(_) = nsc.get(NamespaceId(0)) {
            panic!("NSID 0 is not allowed")
        }

        assert_eq!(
            nsc.container.keys().last().unwrap().clone(),
            NamespaceId(32)
        );
    }

    #[test]
    fn ns_container_alloc_with_fid() {
        let mut nsc = NamespaceContainer::new();
        for _ in 0..32 {
            nsc.insert(Arc::new(Rock));
        }

        assert!(nsc.insert_with_file(Arc::new(Rock), 16).is_err());
        assert!(nsc.insert_with_file(Arc::new(Rock), 33).is_ok());
        assert!(nsc.insert_with_file(Arc::new(Rock), 4096).is_ok());

        for i in 1..=33 {
            assert!(nsc.get(NamespaceId(i)).is_some());
        }

        for i in 34..4096 {
            assert!(nsc.get(NamespaceId(i)).is_none());
        }

        assert_eq!(
            nsc.container.keys().last().unwrap().clone(),
            NamespaceId(4096)
        );
    }
}

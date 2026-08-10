use crate::fabric::{FabricManagement, Port, locate_fabrics_config};
use crate::nvm::controller::{ConnectedQueue, Controller, ControllerId};
use std::collections::BTreeMap;
use std::sync::Arc;
use tracing::{Level, debug, error, info, instrument, span, trace};

mod command;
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
    pub fn new<Fab: FabricManagement + crate::fabric::FabricInit>(
        config: &str,
    ) -> anyhow::Result<Arc<Self>> {
        let fabrics = locate_fabrics_config(config)?;
        Ok(Arc::new(Self {
            controllers: ControllerDynamic::new(),
            fabric: Vec::from([Box::new(Fab::init(&fabrics)?) as Box<dyn FabricManagement>]),
        }))
    }

    pub async fn run(self: Arc<Self>) {
        self.connect_management().await;
    }

    /// Waits for a port to connect, and spawns a new task to manage the "connect" command.
    async fn connect_management(self: Arc<Self>) {
        span!(Level::TRACE, "Connect-mgmt");
        loop {
            for i in self.fabric.iter() {
                if let std::task::Poll::Ready(state) = futures_util::poll!(i.connect()) {
                    match state {
                        Ok(port) => {
                            tokio::spawn(self.clone().run_queue(port));
                        }
                        Err(_) => {}
                    }
                }
            }
            futures_util::pending!();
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
        }
    }
}

trait ControllerAlloc {
    async fn get_controller_id(
        &self,
        cid: ControllerId,
    ) -> Result<Arc<Controller>, command::GeneralStatus>;

    /// Allocates a new controller for a connect command with [ControllerId::DYN_ALLOC_CTL]
    ///
    /// Returns [command::FabricsStatus::ControllerBusy] when no controllers are available.
    async fn allocate_controller(&self) -> Result<Arc<Controller>, command::GeneralStatus>;
}

pub struct ControllerDynamic {
    allocated: tokio::sync::RwLock<BTreeMap<ControllerId, Arc<Controller>>>,
}

impl ControllerDynamic {
    pub fn new() -> Self {
        ControllerDynamic {
            allocated: tokio::sync::RwLock::new(BTreeMap::new()),
        }
    }
}

impl ControllerAlloc for ControllerDynamic {
    #[instrument(skip(self))]
    async fn get_controller_id(
        &self,
        cid: ControllerId,
    ) -> Result<Arc<Controller>, command::GeneralStatus> {
        match cid {
            ControllerId::STATIC_AUTO_CTL | ControllerId(0xfff0..=0xffff) => {
                error!("Invalid controller ID");
                Err(command::NvmeGenericStatus::InvalidFieldInCommand.into())
            }

            id => {
                trace!("Requested existing controller");
                let l = self.allocated.read().await;
                l.get(&id)
                    .cloned()
                    .ok_or(command::NvmeGenericStatus::InvalidFieldInCommand.into())
            }
        }
    }

    #[instrument(skip_all)]
    async fn allocate_controller(&self) -> Result<Arc<Controller>, command::GeneralStatus> {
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
            .ok_or(command::GeneralStatus::Fabrics(
                command::FabricsStatus::ControllerBusy,
            ))
            .inspect_err(|_| error!("Failed to allocate controller"))?;

        debug!("Allocating controller {:?}", tgt_id);
        let ctl = Arc::new(Controller::new(tgt_id));
        self.allocated.write().await.insert(tgt_id, ctl.clone());
        Ok(ctl)
    }
}

trait ControllerQueue {
    fn connect(&mut self, controller_id: Box<dyn FabricManagement>);
}

#[cfg(test)]
mod tests {
    use crate::fabric::{Message, PortInformation, Response};
    use crate::nvm::{ControllerDynamic, Subsystem};
    use crate::sgl::SglDescriptorRaw;
    use futures_util::FutureExt;
    use futures_util::future::BoxFuture;
    use std::sync::Arc;

    pub struct TestPort;

    impl crate::fabric::Port for TestPort {
        fn receive(&self) -> BoxFuture<'_, anyhow::Result<Message>> {
            async {
                // note: Captured from Wireshark
                Ok(Message::Capsule {
                    command: *include_bytes!("../tests/packets/connect-args"),
                    command_data: Box::from(*include_bytes!(
                        "../tests/packets/connect-data-ctl-ffff"
                    )),
                })
            }
            .boxed()
        }

        fn send(&self, _message: Response) -> BoxFuture<'_, ()> {
            async { () }.boxed()
        }

        fn receive_data(&self, _command: u16, _sgl: SglDescriptorRaw) -> anyhow::Result<()> {
            Ok(())
        }

        fn disconnect(self) -> BoxFuture<'static, anyhow::Result<()>> {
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

    impl crate::fabric::Port for MessageOnlyPort {
        fn receive(&self) -> BoxFuture<'_, anyhow::Result<Message>> {
            async move {
                Ok(self
                    .queue
                    .lock()
                    .await
                    .recv()
                    .await
                    .ok_or(anyhow::format_err!("Port closed"))?)
            }
            .boxed()
        }

        fn send(&self, message: Response) -> BoxFuture<'_, ()> {
            async {
                self.r_queue.send(message).await.ok().unwrap();
            }
            .boxed()
        }

        fn receive_data(&self, _: u16, _: SglDescriptorRaw) -> anyhow::Result<()> {
            Ok(())
        }

        fn disconnect(self) -> BoxFuture<'static, anyhow::Result<()>> {
            async { Ok(()) }.boxed()
        }

        fn port_info(&self) -> PortInformation {
            unimplemented!()
        }
    }

    #[test]
    fn connect() {
        let rt = tokio::runtime::LocalRuntime::new().unwrap();

        let t = async {
            let sys: Subsystem = Subsystem {
                controllers: ControllerDynamic::new(),
                fabric: vec![],
            };
            let sys = Arc::new(sys);
            sys.run_queue(Box::new(TestPort)).await;
        };
        rt.block_on(t);
    }
}

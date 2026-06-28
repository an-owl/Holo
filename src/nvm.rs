use crate::fabric::{FabricManagement, Message, Port, locate_fabrics_config};
use std::sync::Arc;
use tracing::{Level, error, instrument, span};

mod command;
mod controller;

pub type MessageSubsystem<Fab> = Subsystem<ControllerDynamic, Fab>;

pub struct Subsystem<Ctl, Fab: FabricManagement> {
    controllers: Ctl,
    fabric: Vec<Fab>,
}

impl<Fab: FabricManagement + crate::fabric::FabricInit> Subsystem<ControllerDynamic, Fab> {
    /// Crates a new subsystem using the provided configuration.
    ///
    /// The configuration mass be passed in the TOML format.

    #[instrument(skip_all)]
    pub fn new(config: &str) -> anyhow::Result<Arc<Self>> {
        let fabrics = locate_fabrics_config(config)?;
        Ok(Arc::new(Self {
            controllers: ControllerDynamic,
            fabric: Vec::from([Fab::init(&fabrics)?]),
        }))
    }
}

impl<Fab: FabricManagement + crate::fabric::FabricInit> Subsystem<ControllerDynamic, Fab> {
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
                            tokio::spawn(self.clone().wait_for_connect_command(port));
                        }
                        Err(_) => {}
                    }
                }
            }
            futures_util::pending!();
        }
    }

    async fn wait_for_connect_command(self: Arc<Self>, mut port: Box<dyn Port>) {
        span!(Level::TRACE, "Connect-pending");
        // todo: Timeout
        match port.receive().await {
            Ok(Message::Capsule { .. }) => {
                todo!()
            }
            e => {
                error!("Expected connect command got {e:?}");
                return;
            }
        }
    }
}

pub struct ControllerDynamic;

trait Controllers {
    // todo: Change to controller widgets
    fn get_controller(&self, id: u16) -> Option<u16>;

    fn free_controller(&self, id: u16);
}

trait ControllerQueue {
    fn connect(&mut self, controller_id: Box<dyn FabricManagement>);
}

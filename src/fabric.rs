use anyhow::bail;
use futures_util::future::BoxFuture;
use std::fmt::{Display, Formatter};
use tracing::error;

pub mod tcp;

/// Represents a fabric management layer that manages ports.
pub trait FabricManagement: Send + Sync {
    /// Waits until a connection is open, returns immediately if it already is.
    fn connect(&self) -> BoxFuture<'_, anyhow::Result<Box<dyn Port>>>;

    /*
    /// Allocates a new port with `tsvcid`. Returns
    fn allocate_port(&self, tsvcid: &str) -> Result<(), PortManagementError>;

    /// Disables an unbound port.
    ///
    /// Bound ports should be disabled by dropping them.
    fn disable_port(&self, tsvcid: &str) -> Result<(), PortManagementError>;

     */
}

// todo: Document a "transport service ID"
enum PortManagementError {
    /// The indicated transport service ID was invalid for the fabric.
    BadId,

    /// The indicated transport service ID was already allocated by the fabric
    AlreadyAllocated,

    /// Binding to the indicated transport ServiceID was disallowed by another fabric.
    ///
    /// For example TCP and iWARP cannot share a TCP port.
    DisallowedByOtherFabric,

    /// The indicated port was connected, and cannot be disconnected until disabled by the controller.
    Busy,

    Unknown(anyhow::Error),
}

pub trait Port: Send {
    /// Receive a message from the host.
    fn receive(&mut self) -> BoxFuture<'_, anyhow::Result<Message>>;

    /// Send a message to the host.
    fn send(&mut self, message: &[u8]) -> BoxFuture<'_, anyhow::Result<()>>;

    /// Indicates to the port that it should get ready to receive out-of-capsule command data.
    ///
    /// This data shall be received via the [Self::receive] function.
    fn receive_data(&mut self, command: u16, count: u64) -> anyhow::Result<()>;
    /// Disconnect the port.
    fn disconnect(self) -> BoxFuture<'static, anyhow::Result<()>>;

    /// Returns information about the port
    fn port_info(&self) -> PortInformation;
}

#[derive(Debug)]
pub enum Message {
    Capsule {
        /// Contains a command SQE
        command: [u8; 64], // Change to command SQE maybe?
        /// Contains the associated command data.
        command_data: Box<[u8]>,
    },
    FabricError(FabricError),
}

#[derive(Debug)]
pub enum FabricError {
    /// Due to a fatal error the fabric has been shut down.
    IsShutdown,
    /// Due to a fatal error the controller must shut down the fabric.
    Shutdown,
    /// Due to a fatal error the *host* will shut down this fabric.
    HostShutdown,
}

impl Display for FabricError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            FabricError::IsShutdown => {
                write!(
                    f,
                    "Fabric encountered an error and has already been shutdown"
                )
            }
            FabricError::Shutdown => {
                write!(f, "The fabric encountered an error and must be shut down")
            }
            FabricError::HostShutdown => {
                write!(
                    f,
                    "A fabric error occurred and the host must shutdown the fabric"
                )
            }
        }
    }
}

impl std::error::Error for FabricError {}

pub trait FabricInit: Sized + 'static {
    /// Initializes the fabric using the "fabrics" table in the configuration file.
    ///
    /// `config` should contain the "fabrics" table and implementations should locate their
    /// own fabric configuration.
    fn init(config: &toml::Table) -> anyhow::Result<Self>;
}

/// Fetches the fabrics configuration from `toml`.
pub fn locate_fabrics_config(toml: &str) -> anyhow::Result<toml::Table> {
    let toml: toml::Table = toml::from_str(toml)?;
    let Some(fabrics) = toml.get("fabrics") else {
        error!("keys: {:?}", toml.keys().collect::<Vec<_>>());
        bail!("No fabric config");
    };
    if let toml::Value::Table(table) = fabrics {
        Ok(table.clone())
    } else {
        bail!("Invalid \"fabrics\" configuration");
    }
}

pub struct PortInformation {
    pub transport: &'static str,
    pub traddr: String,
    pub trsvcid: String,
}

macro_rules! iovec {
    ($($entry:expr),*) => {
        [$(::std::io::IoSlice::new($entry),)*]
    };
    (mut: $($entry:expr),*) => {
        [$(::std::io::IoSliceMut::new($entry),)*]
    }
}

pub(crate) use iovec;

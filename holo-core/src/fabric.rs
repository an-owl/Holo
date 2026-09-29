use anyhow::bail;
use futures_util::future::BoxFuture;
use std::fmt::{Display, Formatter};
use tracing::error;

pub mod tcp;

/// Represents a fabric management layer that manages ports.
pub trait FabricManagement: Send + Sync {
    /// Waits until a connection is open, returns immediately if it already is.
    fn connect(&self) -> BoxFuture<'_, anyhow::Result<Box<dyn Port>>>;
}

pub trait Port: Send + Sync {
    /// Receive a message from the host.
    fn receive(&self) -> BoxFuture<'_, anyhow::Result<Message>>;

    /// Send a message to the host.
    ///
    /// If an error occurs while sending a capsule the capsule that causes the capsule to be unable
    /// to be sent completely, then the response must be returned to the caller and a [FabricError]
    /// should be queued to be passed to [Port::receive].
    fn send(&self, message: Response) -> BoxFuture<'_, Result<(), Response>>;

    /// Indicates to the port that it should get ready to receive out-of-capsule command data.
    ///
    /// This data shall be received via the [Self::receive] function.
    ///
    /// # Errors
    ///
    ///This should return an error when
    /// - The given [crate::sgl::SglDescriptorRaw] has unsupported tags.
    /// - The given [crate::sgl::SglDescriptorRaw] indicated a zero length.
    /// - There is already outstanding data for the requested command.
    fn receive_data(
        &self,
        command: u16,
        count: holo_common::command::SglDescriptorRaw,
    ) -> anyhow::Result<()>;

    /// Disconnect the port.
    ///
    /// `error` is an implementation specific error type implementing [core::any::Any] allowing it to be downcast.
    /// The error given is used to correctly pass error information back to the port in order to
    /// correctly shut down the fabric. The [FabricError] variant indicates whether this function should be called.
    ///
    /// - [FabricError::HostShutdown]\: `disconnect()` should be called with `Box::new(())` as `error`
    /// - [FabricError::IsShutdown]\: `disconnect()` should not be called.
    /// This indicates that the fabric has already been shutdown and no further action should be taken.
    /// - [FabricError::Shutdown]\: `disconnect()` should be called with the provided [PortError].
    /// - [FabricError::DataError]\: `disconnect()` should not be called, this indicates a "transient data error".
    ///
    /// After this is called the port must remain in a shutdown state.
    /// It may not send or receive any data.
    fn disconnect(&'_ mut self, error: Box<PortError>) -> BoxFuture<'_, ()>;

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

    CommandData {
        command_id: u16,
        data: Vec<Box<[u8]>>,
    },

    FabricError(FabricError),
}

#[derive(Debug)]
pub enum FabricError {
    /// Due to a fatal error the fabric has been shut down.
    IsShutdown,
    /// Due to a fatal error the controller must shut down the fabric.
    Shutdown(Box<PortError>),
    /// Due to a fatal error the *host* will shut down this fabric.
    HostShutdown,
    /// Indicates the fabric encountered an error which caused the data transfer to be aborted.
    /// The controller should complete the command with a "Transient Transport Error"
    DataError(u16),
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
            FabricError::Shutdown(_) => {
                write!(f, "The fabric encountered an error and must be shut down")
            }
            FabricError::HostShutdown => {
                write!(
                    f,
                    "A fabric error occurred and the host must shutdown the fabric"
                )
            }
            FabricError::DataError(cid) => {
                write!(
                    f,
                    "The fabric encountered an error and cannot complete the data transfer for CID:{cid:#x}"
                )
            }
        }
    }
}

impl std::error::Error for FabricError {}

/// A message sent from the controller to the fabric.
#[derive(Debug)]
pub enum Response {
    /// A completion queue entry with associated data.
    ///
    /// If the command does not return data then `completion_data` shall be empty.
    Capsule {
        completion: [u8; 16],
        data: Vec<Box<[u8]>>,
    },
}

/// Marker trait for passing error information to [Port::disconnect]
pub type PortError = dyn std::any::Any + Send + Sync + 'static;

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

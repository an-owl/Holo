use crate::command::admin::identify::NsDescriptor;
use crate::controller::processing::io::{IoCmdIdentifyNsDataStruct, NvmIdentifyNs, NvmIoArgs};
use anyhow::bail;
use holo_common::command::{CommandSet, CompletionStatus};
use serde::Deserialize;
use tracing::{info, instrument};

#[derive(Copy, Clone, Debug)]
pub struct BogusProcessor {
    block_size: u64,
    format_index: u8,

    indicated_capacity: u64,
    indicated_len: u64,
}

const fn cfg_max_int() -> u64 {
    u64::MAX
}
const fn default_bs() -> u64 {
    4096
}

#[derive(Deserialize)]
struct BogusProcessorConfig {
    #[serde(default = "default_bs")]
    block_size: u64,
    #[serde(default = "cfg_max_int")]
    indicated_capacity: u64,
    #[serde(default = "cfg_max_int")]
    indicated_len: u64,
}

impl BogusProcessor {
    pub fn new(config: &str) -> anyhow::Result<Self> {
        let cfg: BogusProcessorConfig = toml::from_str(config)?;

        let format_index = match cfg.block_size {
            512 => 0,
            4096 => 1,
            _ => bail!("invalid block size: {}", cfg.block_size),
        };

        Ok(Self {
            block_size: cfg.block_size,
            format_index,
            indicated_capacity: cfg.indicated_capacity,
            indicated_len: cfg.indicated_len,
        })
    }

    #[allow(clippy::needless_lifetimes)]
    // These are load bearing
    async fn write_inner<'a, 'b>(&'a self) -> impl Future<Output = CompletionStatus> + 'b {
        async { CompletionStatus::success() }
    }

    #[allow(clippy::needless_lifetimes)]
    async fn read_inner<'a, 'b>(
        &'a self,
        len: u32,
    ) -> impl Future<Output = (CompletionStatus, Vec<Box<[u8]>>)> + 'b {
        let bs = self.block_size;
        async move {
            (
                CompletionStatus::success(),
                vec![vec![0u8; bs as usize * len as usize].into_boxed_slice()],
            )
        }
    }
}

crate::impl_io_cmd_engine!(BogusProcessor as NvmIoNamespace);

impl super::NvmIoNamespace for BogusProcessor {
    const NAME: &str = "nvm_zero";

    #[instrument(skip(self))]
    fn flush(
        &self,
    ) -> impl Future<Output = impl Future<Output = CompletionStatus> + Send + 'static> + Send {
        info!("Flush");
        self.write_inner()
    }

    #[instrument(skip(self))]
    fn read(
        &self,
        _offset: u64,
        len: u32,
        _profile: NvmIoArgs,
    ) -> impl Future<
        Output = impl Future<Output = (CompletionStatus, Vec<Box<[u8]>>)> + Send + 'static,
    > + Send {
        info!("Read");
        self.read_inner(len)
    }

    #[instrument(skip(self, _data))]
    fn write(
        &self,
        _offset: u64,
        _len: u32,
        _data: Vec<Box<[u8]>>,
        _profile: NvmIoArgs,
    ) -> impl Future<Output = impl Future<Output = CompletionStatus> + Send + 'static> + Send {
        info!("Write");
        self.write_inner()
    }

    async fn identify(&self) -> NvmIdentifyNs {
        let cap = if self.indicated_len != self.indicated_capacity {
            super::NsFeatures::THIN_PROVISIONING
        } else {
            super::NsFeatures::empty()
        };
        NvmIdentifyNs::new(
            self.indicated_len,
            self.indicated_capacity,
            self.indicated_capacity,
            cap,
            self.format_index,
        )
    }

    fn cmd_set_ns_struct(&self) -> IoCmdIdentifyNsDataStruct {
        IoCmdIdentifyNsDataStruct::new(true, super::IoImpacted::Fine)
    }

    async fn get_descriptors(&self) -> Vec<NsDescriptor> {
        Vec::from([NsDescriptor::CommandSetId(CommandSet::NvmIo)])
    }
}

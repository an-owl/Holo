use crate::nvm::command::CompletionStatus;
use crate::nvm::controller::processing::io::NvmIoArgs;
use serde::Deserialize;

#[derive(Copy, Clone)]
pub struct BogusProcessor {
    block_size: usize,
}

#[derive(Deserialize)]
struct BogusProcessorConfig {
    block_size: usize,
}

impl BogusProcessor {
    pub fn new(config: &str) -> anyhow::Result<Self> {
        let cfg: BogusProcessorConfig = toml::from_str(config)?;
        Ok(Self {
            block_size: cfg.block_size,
        })
    }

    async fn write_inner<'a, 'b>(&'a self) -> impl Future<Output = CompletionStatus> + 'b {
        async { CompletionStatus::success() }
    }

    async fn read_inner<'a, 'b>(
        &'a self,
        len: u16,
    ) -> impl Future<Output = (CompletionStatus, Vec<Box<[u8]>>)> + 'b {
        let bs = self.block_size;
        async move {
            (
                CompletionStatus::success(),
                vec![vec![0u8; bs * len as usize].into_boxed_slice()],
            )
        }
    }
}

impl super::NvmIoNamespace for BogusProcessor {
    const NAME: &str = "nvm_zero";

    fn flush(
        &self,
    ) -> impl Future<Output = impl Future<Output = CompletionStatus> + Send + 'static> + Send {
        self.write_inner()
    }

    fn read(
        &self,
        _offset: u64,
        len: u16,
        _profile: NvmIoArgs,
    ) -> impl Future<
        Output = impl Future<Output = (CompletionStatus, Vec<Box<[u8]>>)> + Send + 'static,
    > + Send {
        self.read_inner(len)
    }

    fn write(
        &self,
        _offset: u64,
        _len: u16,
        _data: Vec<Box<[u8]>>,
        _profile: NvmIoArgs,
    ) -> impl Future<Output = impl Future<Output = CompletionStatus> + Send + 'static> + Send {
        self.write_inner()
    }
}

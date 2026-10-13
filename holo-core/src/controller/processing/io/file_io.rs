use crate::command::admin::identify::NsDescriptor;
use crate::controller::processing::io::{
    IoCmdIdentifyNsDataStruct, IoImpacted, NsFeatures, NvmIdentifyNs, NvmIoArgs,
};
use anyhow::bail;
use holo_common::command::{CommandSet, CompletionStatus, NvmeGenericStatus, RetryDelay};
use std::io::{ErrorKind, SeekFrom};
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tracing::{Instrument, debug, error, instrument, span, trace, warn};

pub struct FileIo {
    file: Arc<fast_async_mutex::rwlock_ordered::OrderedRwLock<tokio::fs::File>>,
    path: PathBuf,

    lba_index: u8,
    bs: u64,
    len_lba: u64,
}

impl FileIo {
    pub async fn new(cfg: &str) -> anyhow::Result<FileIo> {
        let table = toml::from_str::<toml::Table>(cfg)?;

        let path = match table.get("path") {
            Some(toml::Value::String(path)) => PathBuf::from_str(path)?,
            Some(_) => bail!("path must be a string"),
            None => bail!("'file' expects a 'path' field"),
        };

        let file = tokio::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(false)
            .append(false)
            .truncate(false)
            .open(&path)
            .await?;

        #[cfg(not(feature = "file-no-lock"))]
        let file = {
            // Tokio doesn't support file locking, so we cast to std File
            let std_file = file.into_std().await;
            // This doesnt block
            std_file.try_lock()?;
            tokio::fs::File::from_std(std_file)
        };

        let meta = file.metadata().await?;
        let len = meta.len();

        debug!(file = %path.display(), "len: {:#x}", len);

        // We cannot get the block size on Windows, so just assume its 4096
        // Todo: Consider adding block size overrides.
        #[cfg(target_family = "unix")]
        let bs = std::os::unix::fs::MetadataExt::blksize(&meta);
        #[cfg(not(target_family = "unix"))]
        let bs = 4096u64;

        debug!(file = %path.display(), "block size: {bs:#x}");

        let format_index = match bs {
            512 => 0,
            4096 => 1,
            _ => bail!("Unsupported block size: {}", path.display()),
        };

        if len % bs != 0 {
            bail!(
                "File size must be aligned to block size: {}",
                path.display()
            );
        }
        let lba_count = len / bs;
        debug!(file = %path.display(), "LBA's {lba_count:#x}");

        Ok(Self {
            file: Arc::new(fast_async_mutex::rwlock_ordered::OrderedRwLock::new(file)),
            path,
            bs,
            lba_index: format_index,
            len_lba: lba_count,
        })
    }

    async fn seek_file(l: &mut tokio::fs::File, pos: u64) -> Result<(), CompletionStatus> {
        trace!("Seeking to {:#x}", pos);
        match l.seek(SeekFrom::Start(pos)).await {
            Ok(_) => Ok(()),
            Err(e) => match e.kind() {
                ErrorKind::InvalidInput => {
                    warn!("Host passed invalid pos");
                    Err(CompletionStatus::new_simple(
                        NvmeGenericStatus::LbaOutOfRange,
                    ))
                }
                e => {
                    error!("Unknown error while seeking: {e:?}");
                    Err(CompletionStatus::new_simple(
                        NvmeGenericStatus::InternalDeviceError,
                    ))
                }
            },
        }
    }

    async fn flush_inner(file: &mut tokio::fs::File) -> Result<(), CompletionStatus> {
        match file.flush().await {
            Ok(_) => Ok(()),
            Err(e) => {
                error!("Error: {e:?}");
                Err(CompletionStatus::new_simple(
                    NvmeGenericStatus::InternalDeviceError,
                ))
            }
        }
    }
}

crate::impl_io_cmd_engine!(FileIo as NvmIoNamespace);

impl super::NvmIoNamespace for FileIo {
    const NAME: &'static str = "file";

    #[instrument(level = "debug", skip(self))]
    fn flush(
        &self,
    ) -> impl Future<Output = impl Future<Output = CompletionStatus> + Send + 'static> + Send {
        async move {
            let mut l = self.file.clone().write_owned().await;
            async move {
                match Self::flush_inner(&mut l).await {
                    Ok(_) => CompletionStatus::success(),
                    Err(e) => e,
                }
            }
        }
    }

    fn read(
        &self,
        offset: u64,
        len: u32,
        profile: NvmIoArgs,
    ) -> impl Future<
        Output = impl Future<Output = (CompletionStatus, Vec<Box<[u8]>>)> + Send + 'static,
    > + Send {
        let bs = self.bs;

        let read_len = len as u64 * bs;
        let lba_len = self.len_lba;
        async move {
            let span = span!(tracing::Level::DEBUG, "`FileIo::read()`",file = %self.path.display(), offset, len, profile = ?profile);
            let locked = self.file.clone().write_owned();
            async move {
                debug!("Read");
                let mut l = locked.await;

                // Do data size checks
                if offset + len as u64 > lba_len {
                    return (
                        CompletionStatus::new_simple(NvmeGenericStatus::LbaOutOfRange),
                        vec![],
                    );
                };
                trace!("Passed sanity checks");

                let start_pos = bs * offset;
                match Self::seek_file(&mut l, start_pos).await {
                    Ok(()) => {}
                    Err(e) => return (e, vec![]),
                }
                let mut v = Vec::with_capacity(read_len as usize);
                // SAFETY: u8 has not invalid invariants & the capacity is set to `bs*len`
                // I'm not sure whether an underflow requires the underflow bytes to be zeroed.
                #[allow(clippy::uninit_vec)]
                unsafe {
                    v.set_len(read_len as usize)
                };

                // todo: Change to `read_at()` where possible.
                let rc = match l.read(&mut v).await {
                    Ok(n) => {
                        debug!("Read {n:#x} bytes");
                        (CompletionStatus::success(), vec![v.into_boxed_slice()])
                    }
                    Err(e) => {
                        return match e.kind() {
                            ErrorKind::Interrupted => {
                                debug!("Interrupted");
                                (
                                    CompletionStatus::new(
                                        NvmeGenericStatus::CommandInterrupted,
                                        false,
                                        Some(RetryDelay::Now),
                                    ),
                                    vec![],
                                )
                            }
                            e => {
                                error!("Unhandled error: {e}");
                                (
                                    CompletionStatus::new_simple(
                                        NvmeGenericStatus::InternalDeviceError,
                                    ),
                                    vec![],
                                )
                            }
                        };
                    }
                };
                if profile.fua {
                    trace!("FUA sync");
                    match Self::flush_inner(&mut l).await {
                        Ok(()) => {}
                        Err(e) => return (e, vec![]),
                    }
                }
                rc
            }
            .instrument(span)
        }
    }

    fn write(
        &self,
        offset: u64,
        len: u32,
        data: Vec<Box<[u8]>>,
        profile: NvmIoArgs,
    ) -> impl Future<Output = impl Future<Output = CompletionStatus> + Send + 'static> + Send {
        let bs = self.bs;
        let self_len = self.len_lba;
        let start_pos = offset * self.bs;

        async move {
            let span = span!(tracing::Level::DEBUG, "`FileIo::write()`",file = %self.path.display(), offset, len, profile = ?profile);
            let locked = self.file.write_owned();

            async move {
                debug!("Write");
                let mut l = locked.await;

                // Do data size checks
                let op_len = len as u64 * bs;
                let data_len: usize = data.iter().map(|b| b.len()).sum();
                if op_len > data_len as u64 {
                    return CompletionStatus::new_simple(NvmeGenericStatus::DataSglLengthInvalid);
                }
                if data_len as u64 + start_pos > bs * self_len {
                    return CompletionStatus::new_simple(NvmeGenericStatus::LbaOutOfRange);
                }
                trace!("Passed sanity checks");

                match Self::seek_file(&mut l, offset * bs).await {
                    Ok(()) => {}
                    Err(e) => return e,
                };

                let mut iovec = Vec::with_capacity(data.len());
                for i in &data {
                    iovec.push(std::io::IoSlice::new(i));
                }
                let iovec_ref = &mut &mut *iovec;

                while !iovec_ref.is_empty() {
                    match l.write_vectored(iovec_ref).await {
                        Ok(n) => {
                            trace!("Wrote {n:#x} bytes");
                            std::io::IoSlice::advance_slices(iovec_ref, n)
                        }
                        Err(e) => {
                            return match e.kind() {
                                ErrorKind::Interrupted => CompletionStatus::new(
                                    NvmeGenericStatus::CommandInterrupted,
                                    false,
                                    Some(RetryDelay::Now),
                                ),
                                e => {
                                    error!("Unhandled error: {e}");
                                    CompletionStatus::new_simple(
                                        NvmeGenericStatus::InternalDeviceError,
                                    )
                                }
                            };
                        }
                    }
                }
                debug!("Wrote all bytes");

                if profile.fua {
                    match Self::flush_inner(&mut l).await {
                        Ok(()) => {}
                        Err(e) => return e,
                    }
                }

                CompletionStatus::success()
            }
            .instrument(span)
        }
    }

    fn identify(&self) -> impl Future<Output = NvmIdentifyNs> + Send {
        async {
            NvmIdentifyNs::new(
                self.len_lba,
                self.len_lba,
                0,
                NsFeatures::empty(),
                self.lba_index,
            )
        }
    }

    fn cmd_set_ns_struct(&self) -> IoCmdIdentifyNsDataStruct {
        IoCmdIdentifyNsDataStruct::new(true, IoImpacted::Fine)
    }

    fn get_descriptors(&self) -> impl Future<Output = Vec<NsDescriptor>> + Send {
        async { Vec::from([NsDescriptor::CommandSetId(CommandSet::NvmIo)]) }
    }
}

#[cfg(test)]
mod tests {
    use super::super::NvmIoNamespace;
    use super::FileIo;
    use crate::controller::processing::io::NvmIoArgs;
    use holo_common::command::{CompletionStatus, NvmeGenericStatus};
    use std::io::{Read, Seek};

    fn cfg_string(path: impl AsRef<std::path::Path>) -> String {
        format!("path = \"{}\"", path.as_ref().display())
    }

    #[tokio::test]
    async fn load_file() {
        let test_blocks_len = 4;
        let block_size = 0x1000;
        let file = tempfile::NamedTempFile::new().unwrap();
        file.as_file()
            .set_len(test_blocks_len * block_size)
            .unwrap();

        let ns = FileIo::new(&cfg_string(file.path())).await.unwrap();

        assert_eq!(ns.bs, block_size);
        assert_eq!(ns.lba_index, 1);
        assert_eq!(ns.len_lba, test_blocks_len);
    }

    #[tokio::test]
    async fn data_underflow() {
        let test_blocks_len = 64;
        let block_size = 0x1000;
        let file = tempfile::NamedTempFile::new().unwrap();
        file.as_file()
            .set_len(test_blocks_len * block_size)
            .unwrap();
        let ns = FileIo::new(&cfg_string(file.path())).await.unwrap();
        let v = Vec::from(b"Hello, world!").into_boxed_slice();

        let sts = ns
            .write(0, u32::MAX, vec![v], NvmIoArgs::default())
            .await
            .await;
        assert_eq!(
            CompletionStatus::new_simple(NvmeGenericStatus::DataSglLengthInvalid),
            sts
        );
    }

    #[tokio::test]
    async fn read_test() {
        let test_blocks_len = 64;
        let block_size = 0x1000;
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.as_file()
            .set_len(test_blocks_len * block_size)
            .unwrap();

        let ns = FileIo::new(&cfg_string(file.path())).await.unwrap();

        for i in 0..test_blocks_len {
            let mut v = Vec::new();
            // Just count up
            for i in 0..block_size {
                v.push(i as u8);
            }
            // Embed the LBA
            v[0..8].copy_from_slice(&i.to_le_bytes()[..8]);

            let sts = ns
                .write(i, 1, vec![v.into_boxed_slice()], NvmIoArgs::default())
                .await
                .await;
            assert_eq!(CompletionStatus::success(), sts);
        }

        for i in 0..test_blocks_len {
            let (sts, mut data): (CompletionStatus, Vec<Box<[u8]>>) =
                ns.read(i, 1, NvmIoArgs::default()).await.await;
            assert_eq!(CompletionStatus::success(), sts);

            let mut flat = data.remove(0).to_vec();
            for i in data {
                flat.append(&mut i.to_vec())
            }

            let read_lba = u64::from_le_bytes(flat[0..8].try_into().unwrap());
            assert_eq!(i, read_lba);
            for i in 8..block_size {
                assert_eq!(flat[i as usize], i as u8);
            }
        }

        file.seek(std::io::SeekFrom::Start(0)).unwrap();
        for i in 0..test_blocks_len {
            let mut v = vec![0u8; block_size as usize];
            file.read_exact(&mut v).unwrap();
            assert_eq!(u64::from_le_bytes(v[0..8].try_into().unwrap()), i);
        }

        let (t, _d) = ns.read(10, 17, NvmIoArgs::default()).await.await;
        assert_eq!(CompletionStatus::success(), t);
    }
}

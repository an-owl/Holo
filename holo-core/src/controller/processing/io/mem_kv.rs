use crate::command::io::kv::{Key, KeyValueNamespace, KvIdentifyNs, StoreOption};
use crate::command::io::{IoCmdIdentifyNsDataStruct, IoImpacted};
use crate::impl_io_cmd_engine;
use anyhow::bail;
use fast_async_mutex::rwlock_ordered::OrderedRwLock;
use futures_util::FutureExt;
use holo_common::command::{CommandSet, CompletionStatus, NvmeGenericStatus};
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::Arc;
use tokio::sync::RwLock;
use toml::Value;
use tracing::{Instrument, debug, error, info, instrument, trace, warn};

pub struct MemKv {
    config: Config,
    state: Arc<std::sync::Mutex<State>>,
    tree: Arc<OrderedRwLock<BTreeMap<Key, RwLock<Arc<Vec<u8>>>>>>,
}

impl MemKv {
    #[instrument(skip_all)]
    pub fn new(cfg: &str) -> anyhow::Result<MemKv> {
        let cfg: toml::Table = toml::from_str(cfg)?;

        let get_field = |field: &str| match cfg.get(field) {
            None => Ok(u64::MAX.cast_signed()),
            Some(Value::Integer(n)) => Ok(*n),
            Some(_) => bail!(
                "Unexpected field {} for {}",
                field,
                core::any::type_name::<Self>()
            ),
        };

        let max_entsize = get_field("max-entry-size")?;
        let max_keys = get_field("max-keys")?;
        let max_key_len = get_field("max-key-len")?;
        let quota = get_field("max-size")?;

        let max_entsize = if max_entsize as u64 > u32::MAX as u64 {
            u32::MAX
        } else {
            max_entsize as u32
        };
        let max_keys = if max_keys as u64 > usize::MAX as u64 {
            usize::MAX
        } else {
            max_keys as usize
        };
        let max_key_len = if max_key_len as u64 > 16 {
            error!("Invalid max-keys-size: {} - set to 16", max_key_len);
            16u8
        } else {
            max_key_len as u8
        };

        info!(
            "Starting mem-kv with: max-entry-size {max_entsize:#x} - max-keys: {max_keys} - max-key-len: {max_key_len} max-size: {quota}"
        );

        let state = State { current_size: 0 };

        Ok(Self {
            config: Config {
                max_entry_size: max_entsize,
                max_size: quota as u64,
                max_keys,
                max_key_len,
            },
            state: Arc::new(std::sync::Mutex::new(state)),
            tree: Arc::new(OrderedRwLock::new(BTreeMap::new())),
        })
    }
}

#[derive(Copy, Clone)]
struct Config {
    max_entry_size: u32,
    max_keys: usize,
    max_key_len: u8,
    max_size: u64,
}

struct State {
    current_size: u64,
}

impl_io_cmd_engine!(MemKv as KeyValueNamespace);

impl KeyValueNamespace for MemKv {
    const NAME: &'static str = "mem-kv";

    // mem_kv is not cached.
    fn flush(
        &self,
    ) -> impl Future<Output = impl Future<Output = CompletionStatus> + Send + 'static> + Send {
        trace!("Called flush on mem-kv which is noop");
        async { async { CompletionStatus::success() } }
    }

    fn delete(
        &self,
        key: Key,
    ) -> impl Future<Output = impl Future<Output = CompletionStatus> + Send + 'static> + Send {
        async move {
            let w = self.tree.write_owned();
            let span = tracing::span!(tracing::Level::INFO, "MemKv::delete()");

            // Evil contention generator.
            let state = self.state.clone();
            async move {
                trace!("Deleting key {:?}", key);
                let mut tree = w.await;
                // Here there may be other tasks that have `key` opened.
                // This preserves atomacy because the values are owned by each command until they complete.
                match tree.remove(&key) {
                    None => CompletionStatus::new_simple(NvmeGenericStatus::KvKeyDoesNotExist),
                    Some(v) => {
                        state.lock().unwrap().current_size -= v.read().await.len() as u64;
                        CompletionStatus::success()
                    }
                }
            }
            .instrument(span)
        }
    }

    fn list(
        &self,
        start_key: Key,
        host_buffer_size: u32,
    ) -> impl Future<
        Output = impl Future<Output = (CompletionStatus, Vec<Box<[u8]>>)> + Send + 'static,
    > + Send {
        async move {
            let r = self.tree.read_owned();
            let span = tracing::span!(tracing::Level::INFO, "MemKv::list()", key = %start_key, host_buffer_size);

            async move {
                info!("Listing keys");
                let tree = r.await;
                let mut out_buff = Vec::with_capacity(host_buffer_size as usize);
                out_buff.extend([0, 0, 0, 0]); // Push 4 bytes;
                let mut count: u32 = 0;
                for key in tree.keys().filter(|&&k| k >= start_key) {
                    trace!("Adding key at {:?}", key);
                    out_buff.extend_from_slice(key.as_list_entry().as_slice());
                    count += 1;
                }

                debug!("Outputting {count} keys");
                out_buff[0..4].copy_from_slice(&count.to_le_bytes()[..]);
                (
                    CompletionStatus::success(),
                    vec![out_buff.into_boxed_slice()],
                )
            }
            .instrument(span)
        }
    }

    fn exists(
        &self,
        key: Key,
    ) -> impl Future<Output = impl Future<Output = CompletionStatus> + Send + 'static> + Send {
        async move {
            let r = self.tree.read_owned();
            let span = tracing::span!(tracing::Level::INFO, "MemKv::exists()", key = %key);

            async move {
                debug!("Checking key {:?}", key);
                let tree = r.await;
                match tree.contains_key(&key) {
                    true => {
                        debug!("Key found");
                        CompletionStatus::success()
                    }
                    false => {
                        debug!("Key not found");
                        CompletionStatus::new_simple(NvmeGenericStatus::KvKeyDoesNotExist)
                    }
                }
            }
            .instrument(span)
        }
    }

    fn store(
        &self,
        key: Key,
        data: Vec<Box<[u8]>>,
        options: StoreOption,
    ) -> impl Future<Output = impl Future<Output = CompletionStatus> + Send + 'static> + Send {
        let cfg = self.config;

        async move {
            let w = self.tree.write_owned();
            let span = tracing::span!(tracing::Level::INFO, "MemKv::store()");

            let state = self.state.clone();
            async move {
                let len: usize = data.iter().map(|b| b.len()).sum();
                debug!("Store {len} bytes at key {key}");
                if len > cfg.max_entry_size as usize {
                    return CompletionStatus::new_simple(NvmeGenericStatus::InvalidValueSize);
                }
                if key.len() > cfg.max_key_len as usize {
                    return CompletionStatus::new_simple(NvmeGenericStatus::InvalidKeySize);
                }
                let mut v = Vec::with_capacity(len);
                for i in data {
                    v.append(&mut i.to_vec());
                }
                let mut tree = w.await;

                let num_keys = tree.len();
                match tree.entry(key) {
                    Entry::Vacant(e) => {
                        trace!("Key does not exist");
                        if !options.contains(StoreOption::NO_CREATE) {
                            debug!("Inserting new key");
                            if num_keys >= cfg.max_keys {
                                warn!("Too many keys");
                                return CompletionStatus::new_simple(
                                    NvmeGenericStatus::CapacityExceeded,
                                );
                            }

                            e.insert(RwLock::new(Arc::new(v)));
                            let mut l_state = state.lock().unwrap();
                            if l_state.current_size + len as u64 > cfg.max_size {
                                warn!(
                                    "Exceeded quota {} - current usage {} - new usage {}",
                                    cfg.max_size, l_state.current_size, l_state.current_size
                                );
                                return CompletionStatus::new_simple(
                                    NvmeGenericStatus::CapacityExceeded,
                                );
                            } else {
                                l_state.current_size = l_state.current_size + len as u64;
                                debug!("Updated size to {}", l_state.current_size);
                            }

                            CompletionStatus::success()
                        } else {
                            debug!("Failed to insert new key: Insertion disabled by argument");
                            CompletionStatus::new_simple(NvmeGenericStatus::KvKeyDoesNotExist)
                        }
                    }
                    Entry::Occupied(e) => {
                        trace!("Key already exists");
                        if !options.contains(StoreOption::NO_OVERWRITE) {
                            debug!("Overwriting value");
                            let mut lock = e.get().write().await;
                            let diff = len as i64 - lock.len() as i64;
                            let mut l_state = state.lock().unwrap();

                            if l_state.current_size.strict_add_signed(diff) > cfg.max_size {
                                debug!("Capacity exceeded");
                                return CompletionStatus::new_simple(
                                    NvmeGenericStatus::CapacityExceeded,
                                );
                            }
                            let _ = std::mem::replace(&mut *lock, Arc::new(v));
                            l_state.current_size = l_state.current_size.strict_add_signed(diff);
                            trace!("Updated size by {diff}: Now {} bytes", l_state.current_size);

                            drop(l_state);
                            drop(lock);

                            CompletionStatus::success()
                        } else {
                            debug!("Failed overwrite disabled by argument");
                            CompletionStatus::new_simple(NvmeGenericStatus::KeyExists)
                        }
                    }
                }
            }
            .instrument(span)
        }
    }

    fn retrieve(
        &self,
        key: Key,
        host_buffer_size: u32,
        _raw: bool,
    ) -> impl Future<
        Output = impl Future<Output = (CompletionStatus, Box<[u8]>, u64)> + Send + 'static,
    > + Send {
        async move {
            let r = self.tree.read_owned();
            let span = tracing::span!(tracing::Level::INFO, "MemKv::exists()", key = %key, host_buffer_size);

            async move {
                let tree = r.await;
                match tree.get(&key) {
                    None => {
                        warn!("Key not present {:?}", key);
                        (
                            CompletionStatus::new_simple(NvmeGenericStatus::KvKeyDoesNotExist),
                            Vec::new().into_boxed_slice(),
                            0,
                        )
                    }
                    Some(v) => {
                        let v = v.read().await;
                        let value = v.clone();
                        drop(v);
                        debug!("Got value. len {}", value.len());
                        let out_buff = Vec::from(&value[..host_buffer_size as usize]);
                        (
                            CompletionStatus::success(),
                            out_buff.into_boxed_slice(),
                            value.len() as u64,
                        )
                    }
                }
            }
            .instrument(span)
        }
    }

    fn identify(&self) -> impl Future<Output = KvIdentifyNs> + Send {
        async move {
            let state = self.state.lock().unwrap();

            // Optimal granularity should be page sized
            KvIdentifyNs::new(state.current_size, self.config.max_size, None)
        }
    }

    fn cmd_set_ns_struct(&self) -> IoCmdIdentifyNsDataStruct {
        IoCmdIdentifyNsDataStruct::new(true, IoImpacted::Fine)
    }

    fn get_descriptors(
        &self,
    ) -> impl Future<Output = Vec<crate::command::admin::identify::NsDescriptor>> {
        async move {
            Vec::from(
                [crate::command::admin::identify::NsDescriptor::CommandSetId(
                    CommandSet::KeyValue,
                )],
            )
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn startup() {
        let kv = MemKv::new(
            "max-entry-size = 4096\n max-key-len = 16\n max-keys = 32\n max-size = 0x8000",
        )
        .unwrap();

        assert_eq!(kv.config.max_keys, 32);
        assert_eq!(kv.config.max_key_len, 16);
        assert_eq!(kv.config.max_entry_size, 0x1000);
        assert_eq!(kv.config.max_size, 0x8000);
    }

    #[tokio::test]
    async fn store_get() {
        let hello = b"Hello, World!";
        let kv = MemKv::new(
            "max-entry-size = 4096\n max-key-len = 16\n max-keys = 32\n max-size = 0x8000",
        )
        .unwrap();

        kv.store(
            [].into(),
            vec![Vec::from(hello).into_boxed_slice()],
            StoreOption::empty(),
        )
        .await
        .await;

        let tree = kv.tree.read().await;
        let t = tree.get(&[].into()).unwrap();
        let l = t.read().await;
        assert_eq!(**l, hello);

        drop(l);
        drop(tree);

        // sts does not need to be checked
        let (_sts, data, len) = kv.retrieve([].into(), 13, false).await.await;
        assert_eq!(len, 13);
        assert_eq!(&*data, hello);
    }

    #[tokio::test]
    async fn store_fail() {
        let hello = b"Hello, World!";
        let kv = MemKv::new(
            "max-entry-size = 4096\n max-key-len = 16\n max-keys = 32\n max-size = 0x8000",
        )
        .unwrap();

        kv.store(
            [1].into(),
            vec![Vec::from(hello).into_boxed_slice()],
            StoreOption::empty(),
        )
        .await
        .await;

        let completed: CompletionStatus = kv
            .store(
                [2].into(),
                vec![Vec::from(hello).into_boxed_slice()],
                StoreOption::NO_CREATE,
            )
            .await
            .await;

        assert_eq!(
            completed,
            CompletionStatus::new_simple(NvmeGenericStatus::KvKeyDoesNotExist)
        );

        let completed: CompletionStatus = kv
            .store(
                [1].into(),
                vec![Vec::from(hello).into_boxed_slice()],
                StoreOption::NO_OVERWRITE,
            )
            .await
            .await;

        assert_eq!(
            completed,
            CompletionStatus::new_simple(NvmeGenericStatus::KeyExists)
        );
    }

    #[tokio::test]
    async fn list() {
        let kv = MemKv::new(
            "max-entry-size = 4096\n max-key-len = 16\n max-keys = 1024\n max-size = 0x8000",
        )
        .unwrap();
        for i in 0i32..512 {
            let sts: CompletionStatus = kv
                .store(
                    i.to_le_bytes().into(),
                    vec![Vec::from(i.to_le_bytes()).into_boxed_slice()],
                    StoreOption::empty(),
                )
                .await
                .await;

            assert_eq!(sts, CompletionStatus::success())
        }

        for i in 0u16..512 {
            let sts: CompletionStatus = kv
                .store(
                    i.to_le_bytes().into(),
                    vec![Vec::from(i.to_le_bytes()).into_boxed_slice()],
                    StoreOption::empty(),
                )
                .await
                .await;

            assert_eq!(sts, CompletionStatus::success())
        }

        let output_len: usize = 0x1800; // (4 × 512) + (8 × 512) => 4 byte entries for 2 byte key len & 8 byte entries for 4 byte key len.
        let (sts, data): (CompletionStatus, Vec<Box<[u8]>>) =
            kv.list([].into(), output_len as u32).await.await;

        let list_raw: Vec<u8> = data.into_iter().flatten().collect();

        assert_eq!(sts, CompletionStatus::success());
        let mut pos = 0usize;

        while pos < output_len {
            let len = u16::from_le_bytes(list_raw[pos..pos + 2].try_into().unwrap());
            let key_data = &list_raw[pos + 2..pos + 2 + len as usize];
            let pad = match (len + 2) % 4 {
                0 => 0,
                n @ 1..=4 => 4 - n,
                _ => panic!("invalid pad"),
            };

            let entry_len = len + 2 + pad;
            pos += entry_len as usize;

            let mut v = tinyvec::ArrayVec::<[u8; 16]>::new();
            v.extend_from_slice(key_data);
            println!("{:?}", key_data);
        }

        let (sts, data): (CompletionStatus, Vec<Box<[u8]>>) =
            kv.list([].into(), output_len as u32).await.await;

        let list_raw_second: Vec<u8> = data.into_iter().flatten().collect();

        assert_eq!(sts, CompletionStatus::success());
        assert_eq!(list_raw_second, list_raw, "List buffers must be identical");

        let middle_key = [0, 0, 0, 0].into();
        let (sts, data): (CompletionStatus, Vec<Box<[u8]>>) =
            kv.list(middle_key, output_len as u32).await.await;

        let list_raw_third: Vec<u8> = data.into_iter().flatten().collect();

        assert_eq!(sts, CompletionStatus::success());
        let mk_list_fmt = middle_key.as_list_entry();
        assert_eq!(&list_raw_third[..mk_list_fmt.len()], mk_list_fmt.as_slice());
        assert_eq!(
            list_raw_third,
            list_raw[0x800..],
            "List buffer should match second half of original buffer"
        );
    }

    #[tokio::test]
    async fn list_underflow() {
        let kv = MemKv::new(
            "max-entry-size = 4096\n max-key-len = 16\n max-keys = 1024\n max-size = 0x8000",
        )
        .unwrap();

        let key = [1u8].into();
        let sts = kv
            .store(
                key,
                vec![Vec::from(b"Hello, World!").into_boxed_slice()],
                StoreOption::empty(),
            )
            .await
            .await;

        assert_eq!(sts, CompletionStatus::success());
        let (sts, data): (CompletionStatus, Vec<Box<[u8]>>) = kv.list([].into(), 1024).await.await;
        assert_eq!(sts, CompletionStatus::success());

        let t: Vec<u8> = data.into_iter().flatten().collect();
        assert_eq!(t.as_slice()[..4], [1, 0, 1, 0]);
        assert_eq!(t.as_slice()[4..].iter().find(|n| **n != 0), None);
    }

    #[tokio::test]
    async fn delete_exists() {
        let kv = MemKv::new(
            "max-entry-size = 4096\n max-key-len = 16\n max-keys = 1024\n max-size = 0x8000",
        )
        .unwrap();

        let key_range = 0u8..8;

        for i in key_range.clone() {
            let key = [i].into();
            let sts = kv
                .store(
                    key,
                    vec![Vec::from(b"Hello, World!").into_boxed_slice()],
                    StoreOption::empty(),
                )
                .await
                .await;
            assert_eq!(sts, CompletionStatus::success());
        }

        let (sts, data): (CompletionStatus, Vec<Box<[u8]>>) = kv.list([].into(), 32).await.await;
        assert_eq!(sts, CompletionStatus::success());
        let data: Vec<u8> = data.into_iter().flatten().collect();

        for (i, key) in data.chunks(4).enumerate() {
            assert_eq!(key, [1, 0, i as u8, 0])
        }

        assert_eq!(
            kv.exists([4].into()).await.await,
            CompletionStatus::success()
        );
        assert_eq!(
            kv.delete([4].into()).await.await,
            CompletionStatus::success()
        );
        assert_eq!(
            kv.exists([4].into()).await.await,
            CompletionStatus::new_simple(NvmeGenericStatus::KvKeyDoesNotExist)
        );

        let (sts, data): (CompletionStatus, Vec<Box<[u8]>>) = kv.list([].into(), 32).await.await;
        assert_eq!(sts, CompletionStatus::success());
        let data: Vec<u8> = data.into_iter().flatten().collect();

        for (i, key) in data.chunks(4).enumerate() {
            let i = if i >= 4 { i + 1 } else { i };
            assert_eq!(key, [1, 0, i as u8, 0])
        }
    }
}

//! This module contains Holo's namespace implementation for the compute command set.
//! The NVMe Computational Programs Command Set Specification defines how the command set is operated
//! however, it does not define a runtime environment for it.
//!
//! The current runtime uses a linux native execution environment and so does not allow loading
//! programs for security reasons.
//! Program activation has no effect except setting the "enabled" flag for the program index.
//!
//! Arguments are provided to the program on startup containing (in order) below.
//!
//! 1. A 4 byte integer indicating the number of [MemoryRegionInfo] structs that shall be given.
//! 2. A 4 byte integer indicating the size of the [MemoryRegionInfo] structs.
//! 2. The [MemoryRegionInfo] containing the memory regions for the program.
//! 3. The arguments passed in CPARAM# given as a `[u64;2]`.
//! 4. A line-feed character `\n`
//! 5. The data given in the data buffer as a byte stream.
//!
//! No further data will be given.
//!
//! CPARM# arguments will must be given by the host as little endian values,
//! the values will be converted to native endian before being passed to the program.

use crate::command::admin::identify::NsDescriptor;
use anyhow::bail;
use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use holo_common::command::identify::{IdentifyArgs, IdentifyPage};
use holo_common::command::{
    BoxedCommand, CommandSet, CompletionData, CompletionQueueEntry, CompletionStatus,
    IoCommandEngine, NamespaceId, NvmeCommandStatus, NvmeGenericStatus, SubmissionQueueEntry,
};
use std::collections::{BTreeMap, HashMap};
use std::num::{NonZeroU8, NonZeroU16, NonZeroU64};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::{Arc, atomic};
use tokio::io::AsyncWriteExt;
use tokio::process::{Child, Command};
use tokio::sync::RwLock;
use tracing::{Instrument, debug, error, instrument, span, trace, warn};
use zerocopy::{FromBytes, Immutable, IntoBytes, TryFromBytes};

pub const COMPUTE_VERSION: u32 = (1 << 16) | (2 << 8);

#[derive(Debug, Clone, Copy, Ord, PartialOrd, Eq, PartialEq, Hash)]
pub struct MemoryRangeSetId(NonZeroU16);

impl MemoryRangeSetId {
    pub const DELETE_ALL: MemoryRangeSetId = MemoryRangeSetId(NonZeroU16::new(u16::MAX).unwrap());

    pub fn new(id: u16) -> Option<Self> {
        let rc = Self(NonZeroU16::new(id)?);
        if rc == Self::DELETE_ALL {
            None
        } else {
            Some(rc)
        }
    }
}
impl CompletionData for MemoryRangeSetId {
    fn raw(&self) -> u64 {
        self.0.get() as u64
    }
}

#[repr(C, packed)]
#[derive(Clone, Copy, Debug, IntoBytes, Immutable)]
pub struct MemoryRegionInfo {
    pub fd: std::os::unix::io::RawFd,
    pub nsid: NamespaceId,
    pub offset: usize,
    pub size: usize,
}

#[derive(Debug, Copy, Clone, FromBytes)]
#[repr(C)]
struct MemoryRangeDescriptor {
    nsid: NamespaceId,
    len: u32,
    offset: u64,
    _reserved: [u8; 16],
}

impl MemoryRangeDescriptor {
    fn from_iter<'a, I: Iterator<Item = u8>>(i: &mut I) -> Option<Self> {
        let mut this_raw = [0u8; size_of::<Self>()];
        for r in &mut this_raw {
            *r = i.next()?;
        }

        Some(zerocopy::transmute!(this_raw))
    }
}

pub(crate) struct ComputeNamespace {
    inner: Arc<ComputeNamespaceInner>,
}

struct ComputeNamespaceInner {
    memory_ranges: RwLock<BTreeMap<MemoryRangeSetId, Vec<MemoryRangeDescriptor>>>,
    commands: HashMap<u16, Arc<(AtomicBool, AtomicUsize, CommandConfig)>>,
    fd_init: AtomicBool,
    fd_map: RwLock<HashMap<NamespaceId, std::os::fd::RawFd>>,
}

impl ComputeNamespace {
    #[instrument(skip_all)]
    pub fn new(cfg: &str) -> anyhow::Result<Self> {
        let mut root: toml::Table = toml::from_str(cfg)?;
        let toml::Value::Array(programs) = root.remove("programs").ok_or(anyhow::anyhow!(
            "Expected 'programs' field containing the program list"
        ))?
        else {
            bail!("Expected programs list to be an array");
        };

        let mut commands = HashMap::new();
        for (count, i) in programs.into_iter().enumerate() {
            let toml::Value::Table(program) = i else {
                bail!("Expected 'programs' should contain tables")
            };
            let config: CommandConfig = CommandConfig::try_from(program)?;
            debug!("Loaded {config:?} as PNID {count}");
            commands.insert(
                count as u16,
                Arc::new((AtomicBool::new(false), AtomicUsize::new(0), config)),
            );
        }

        Ok(Self {
            inner: Arc::new(ComputeNamespaceInner {
                memory_ranges: RwLock::new(BTreeMap::new()),
                commands,
                fd_init: AtomicBool::new(false),
                fd_map: RwLock::new(HashMap::new()),
            }),
        })
    }
}

#[derive(Debug)]
struct CommandConfig {
    exec: String,
    args: Vec<String>,
}

impl TryFrom<toml::Table> for CommandConfig {
    type Error = anyhow::Error;
    fn try_from(mut value: toml::Table) -> Result<Self, Self::Error> {
        let Some(toml::Value::String(exec)) = value.remove("exec") else {
            bail!("Program requires 'exec' key as a string")
        };

        let mut args_clean = Vec::new();
        if let Some(toml::Value::Array(a)) = value.remove("args") {
            args_clean.reserve_exact(a.len());
            for i in a {
                match i {
                    toml::Value::String(s) => args_clean.push(s),
                    _ => bail!("'args' field mus consts strings"),
                };
            }
        }

        Ok(Self {
            exec,
            args: args_clean,
        })
    }
}

impl CommandConfig {
    fn as_cmd(&self) -> Command {
        let mut cmd = Command::new(&self.exec);
        cmd.args(&self.args)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .stdin(Stdio::piped());
        cmd
    }
}

#[derive(TryFromBytes)]
#[repr(u8)]
#[allow(unused)] // This is not constructed, but it is used in a pattern and is technically non-exhaustive (but not marked)
enum Opcode {
    Execute = 1,
}

#[derive(Copy, Clone, Debug)]
pub(crate) enum MemoryRangeSet {
    MemoryRangeSetId(MemoryRangeSetId),
    MemoryRangeInDataLen(u16),
}

#[repr(C)]
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(crate) enum ActivateSelect {
    Deactivate = 0,
    Activate = 1,
}

impl ActivateSelect {
    pub(crate) fn from_sqe(sqe: &SubmissionQueueEntry) -> anyhow::Result<Self> {
        match (sqe.dword_10[0] >> 16) & 0xf {
            0 => Ok(Self::Deactivate),
            1 => Ok(Self::Activate),
            e => bail!("Invalid select field in SQE {e}",),
        }
    }
}

pub(crate) enum MemoryRangeActivateSelect {
    Create(NonZeroU8),
    Delete(MemoryRangeSetId),
}

impl MemoryRangeActivateSelect {
    pub(crate) fn from_sqe(sqe: &SubmissionQueueEntry) -> anyhow::Result<Self> {
        match sqe.dword_10[0] as u8 {
            0 if ((sqe.dword_10[0]) >> 16) as u16 == 0 => {
                let r @ 1..128 = sqe.dword_10[1] as u8 else {
                    bail!(
                        "Invalid number of memory ranges {}: must be 1..128",
                        sqe.dword_10[1] as u8
                    );
                };

                Ok(MemoryRangeActivateSelect::Create(NonZeroU8::new(r).ok_or(
                    anyhow::anyhow!("Number of memory ranged must not be 0"),
                )?))
            }
            1 if sqe.dword_10[1] as u8 == 0 => {
                let pnid_raw = (sqe.dword_10[0] >> 16) as u16;
                let t = MemoryRangeSetId::new(pnid_raw).ok_or(anyhow::anyhow!("Invalid PNID"))?;
                Ok(MemoryRangeActivateSelect::Delete(t))
            }
            _ => bail!("Invalid args for ProgramActivateSelect"),
        }
    }
}

#[derive(IntoBytes, Immutable)]
#[repr(C)]
pub struct CommandSetSpecificIdNamespace {
    max_activated_programs: Option<NonZeroU16>,
    max_memory_range_sets: Option<NonZeroU16>,
    memory_range_size_granularity: u16,
    max_number_of_ranges_per_set: Option<NonZeroU8>,
    _reserved: u8,
    // In the future, when program loading *is* allowed, this should be a required field for configuration
    maximum_mbytes_for_all_downloaded_programs: Option<NonZeroU64>,
    load_program_granularity: u8,
    _pad: [u8; 7],
}

impl CommandSetSpecificIdNamespace {
    fn new() -> Self {
        CommandSetSpecificIdNamespace {
            max_activated_programs: None,
            max_memory_range_sets: None,
            memory_range_size_granularity: 4096u16.trailing_zeros() as u16,
            max_number_of_ranges_per_set: None,
            _reserved: 0,
            maximum_mbytes_for_all_downloaded_programs: None,
            load_program_granularity: 0,
            _pad: [0; _],
        }
    }
}

impl Default for CommandSetSpecificIdNamespace {
    fn default() -> Self {
        Self::new()
    }
}

impl ComputeCommandSet for ComputeNamespace {
    #[instrument(skip(self, data))]
    fn execute_program(
        &self,
        memory_range_set: MemoryRangeSet,
        program_index: u16,
        data_len: u32,
        parameter_data: [u64; 2],
        data: Vec<Box<[u8]>>,
    ) -> impl Future<Output = (CompletionStatus, u64)> + 'static {
        let this = self.inner.clone();
        async move {
            let pi = this.commands.get(&program_index).cloned();
            let Some(sts) = pi else {
                warn!("Invalid program index");
                return (
                    CompletionStatus::new_simple(NvmeCommandStatus::InvalidProgramIndex),
                    0,
                );
            };
            let (activated, _, program) = sts.as_ref();

            if !activated.load(atomic::Ordering::Relaxed) {
                warn!("Program not activated");
                return (
                    CompletionStatus::new_simple(NvmeCommandStatus::ProgramNotActivated),
                    0,
                );
            };
            let dbuff_len = data.iter().map(|b| b.len()).sum::<usize>();

            let mut pgm_buffer = match memory_range_set {
                MemoryRangeSet::MemoryRangeSetId(id) => {
                    trace!("Fetching configured memory range set");
                    let l_ranges = this.memory_ranges.read().await;
                    let Some(ranges) = l_ranges.get(&id) else {
                        return (
                            CompletionStatus::new_simple(
                                NvmeCommandStatus::InvalidMemoryRangeSetId,
                            ),
                            0,
                        );
                    };

                    let mut pgm_buffer = Vec::with_capacity(
                        ((8 * 2) + 1) + (ranges.len() * size_of::<MemoryRegionInfo>()),
                    );
                    pgm_buffer.extend_from_slice(&(ranges.len() as u32).to_le_bytes());
                    pgm_buffer
                        .extend_from_slice(&(size_of::<MemoryRegionInfo>() as u32).to_le_bytes());

                    let fds = this.fd_map.read().await;
                    for range in ranges {
                        let Some(fd) = fds.get(&range.nsid) else {
                            warn!("Failed to locate fd for {:?}", range.nsid);
                            return (
                                CompletionStatus::new_simple(
                                    NvmeCommandStatus::InvalidMemoryNmaespace,
                                ),
                                0,
                            );
                        };

                        let region_info = MemoryRegionInfo {
                            fd: *fd,
                            nsid: range.nsid,
                            offset: range.offset as usize,
                            size: range.len as usize,
                        };
                        pgm_buffer.extend_from_slice(region_info.as_bytes())
                    }
                    pgm_buffer
                }
                MemoryRangeSet::MemoryRangeInDataLen(len) => {
                    trace!("Resolving memory range set");
                    if (len as usize) * size_of::<MemoryRangeDescriptor>() > dbuff_len {
                        warn!(
                            num_ranges = len,
                            dbuff_len, "Data was shorter than memory range length"
                        );
                        return (
                            CompletionStatus::new_simple(NvmeGenericStatus::DataSglLengthInvalid),
                            0,
                        );
                    };

                    let mut descriptor_list = Vec::with_capacity(len as usize);
                    let mut prog_buff = Vec::with_capacity(
                        ((8 * 2) + 1) + (size_of::<MemoryRegionInfo>() * len as usize),
                    );
                    prog_buff.extend_from_slice(&(len as u32).to_le_bytes());
                    prog_buff
                        .extend_from_slice(&(size_of::<MemoryRegionInfo>() as u32).to_le_bytes());

                    let fds = this.fd_map.read().await;
                    let mut iter = data.iter().flatten().cloned();
                    for _ in 0..len {
                        let Some(range) = MemoryRangeDescriptor::from_iter(&mut iter) else {
                            error!(
                                data_len = dbuff_len,
                                "Program args were longer than the given data"
                            );
                            return (
                                CompletionStatus::new_simple(
                                    NvmeGenericStatus::DataSglLengthInvalid,
                                ),
                                0,
                            );
                        };

                        trace!(range = ?range,"Fetching FD for {:?}", range.nsid);
                        let Some(ns_fd) = fds.get(&range.nsid) else {
                            warn!("Failed to fetch fd for {:?}", range.nsid);
                            return (
                                CompletionStatus::new_simple(
                                    NvmeCommandStatus::InvalidMemoryNmaespace,
                                ),
                                0,
                            );
                        };

                        let ri = MemoryRegionInfo {
                            fd: *ns_fd,
                            nsid: range.nsid,
                            offset: range.offset as usize,
                            size: range.len as usize,
                        };
                        trace!("With region {ri:?}");
                        descriptor_list.push(ri);
                        prog_buff.extend_from_slice(ri.as_bytes());
                    }

                    // Ensure that descriptors dont overlap
                    for i in &descriptor_list {
                        'inner: for j in &descriptor_list {
                            if i.fd == j.fd {
                                continue 'inner;
                            }
                            if i.offset <= j.size + j.offset && j.offset <= i.offset + i.size {
                                return (
                                    CompletionStatus::new_simple(
                                        NvmeCommandStatus::OverlappingMemoryRanges,
                                    ),
                                    0,
                                );
                            }
                        }
                    }

                    prog_buff
                }
            };
            pgm_buffer.extend_from_slice(parameter_data.as_bytes());
            pgm_buffer.push(b'\n');

            debug!("Starting child");
            match program.as_cmd().spawn() {
                Ok(child) => {
                    let mut child = ChildProcGuard::new(child, sts);

                    let Ok(_) = child
                        .process
                        .stdin
                        .as_mut()
                        .unwrap()
                        .write(pgm_buffer.as_slice())
                        .await
                    else {
                        error!("Failed to send command data (err not captured)");
                        return (
                            CompletionStatus::new_simple(NvmeGenericStatus::InternalDeviceError),
                            0,
                        );
                    };

                    let mut iov = vec![];
                    let mut data_remain = data_len as usize;
                    for i in &data {
                        let len = data_remain.min(i.len());
                        iov.push(std::io::IoSlice::new(&i[..len]));
                        data_remain -= len;
                    }
                    let mut iov_ptr = &mut *iov;

                    while iov_ptr.is_empty() {
                        match child
                            .process
                            .stdin
                            .as_mut()
                            .unwrap()
                            .write_vectored(iov_ptr)
                            .await
                        {
                            Ok(n) => std::io::IoSlice::advance_slices(&mut iov_ptr, n),
                            Err(e) => {
                                error!("Failed to pass command data: {e}");
                                return (
                                    CompletionStatus::new_simple(
                                        NvmeGenericStatus::InternalDeviceError,
                                    ),
                                    0,
                                );
                            }
                        }
                    }

                    debug!("All data passed to program, waiting for completion");

                    match child.wait().await {
                        Ok(n) => {
                            debug!("Program completed");
                            (CompletionStatus::success(), n)
                        }
                        Err(e) => {
                            error!("Program failed to complete {e}");
                            (
                                CompletionStatus::new_simple(
                                    NvmeGenericStatus::InternalDeviceError,
                                ),
                                0,
                            )
                        }
                    }
                }
                Err(e) => {
                    error!("Failed to spawn program: {}", e);
                    (
                        CompletionStatus::new_simple(NvmeGenericStatus::InternalDeviceError),
                        0,
                    )
                }
            }
        }
    }

    fn activate_program(
        &self,
        sel: ActivateSelect,
        program_index: u16,
        ctl: Arc<crate::controller::Controller>,
    ) -> impl Future<Output = CompletionStatus> + 'static {
        use super::subsys_memory::SubsystemLocalMemory;
        let this = self.inner.clone();
        let span = span!(tracing::Level::INFO, "activate_program", program_index, sel = ?sel);
        async move {
            if this
                .fd_init
                .compare_exchange(
                    false,
                    true,
                    atomic::Ordering::Acquire,
                    atomic::Ordering::Relaxed,
                )
                .is_ok()
            {
                let mut map = this.fd_map.write().await;
                debug!("Initializing fd map");
                for (nsid, ns_any) in &ctl.namespaces().read().await.special {
                    trace!("Trying NS {nsid:?}");
                    if let Some(ns) = ns_any.downcast_ref::<super::subsys_memory::ArcSlm>() {
                        trace!(nsid = ?nsid, "fd {}", ns.get_fd());
                        let None = map.insert(*nsid, ns.get_fd()) else {
                            unreachable!("Attempted to initialize fd list twice")
                        };
                    }
                }
            }

            if program_index == u16::MAX {
                if this
                    .commands
                    .iter()
                    .find(|(_, sts)| sts.1.load(atomic::Ordering::Relaxed) != 0)
                    .is_some()
                {
                    return CompletionStatus::new_simple(NvmeCommandStatus::ProgramInUse);
                }

                for sts in this.commands.values() {
                    sts.0.store(sel as u8 != 0, atomic::Ordering::Relaxed);
                }
                return CompletionStatus::success();
            }

            let Some(sts) = this.commands.get(&program_index) else {
                return CompletionStatus::new_simple(NvmeCommandStatus::InvalidProgramIndex);
            };
            let (activated, count, _) = sts.as_ref();

            if count.load(atomic::Ordering::Relaxed) != 0 {
                return CompletionStatus::new_simple(NvmeCommandStatus::ProgramInUse);
            }

            activated.store(sel as u8 != 0, atomic::Ordering::Relaxed);

            CompletionStatus::success()
        }
        .instrument(span)
    }

    fn memory_range_set_management(
        &self,
        verb: MemoryRangeActivateSelect,
        data: Box<[u8]>,
    ) -> impl Future<Output = (CompletionStatus, Option<MemoryRangeSetId>)> + 'static {
        let this = self.inner.clone();
        async move {
            let mut l = this.memory_ranges.write().await;
            match verb {
                MemoryRangeActivateSelect::Create(len) => {
                    for i in 1u16..128 {
                        let id = MemoryRangeSetId::new(i).unwrap();
                        if l.get(&id).is_none() {
                            continue;
                        };

                        let mut v = Vec::with_capacity(len.get() as usize);
                        const MEM_DESCRIPTOR_SIZE: usize = size_of::<MemoryRangeDescriptor>();
                        for chunk in data.as_chunks::<MEM_DESCRIPTOR_SIZE>().0 {
                            // Unwrap because this shouldn't be able to fail
                            let descriptor = MemoryRangeDescriptor::read_from_bytes(chunk).unwrap();
                            v.push(descriptor)
                        }
                        if v.len() != len.get() as usize {
                            return (
                                CompletionStatus::new_simple(
                                    NvmeGenericStatus::InvalidFieldInCommand,
                                ),
                                None,
                            );
                        }

                        l.insert(id, v);
                        return (
                            CompletionStatus::new_simple(NvmeCommandStatus::ProgramInUse),
                            Some(id),
                        );
                    }
                    (
                        CompletionStatus::new_simple(
                            NvmeCommandStatus::MaximumMEmoryRangeSetsExceeded,
                        ),
                        None,
                    )
                }
                MemoryRangeActivateSelect::Delete(MemoryRangeSetId::DELETE_ALL) => {
                    l.clear();
                    (CompletionStatus::success(), None)
                }
                MemoryRangeActivateSelect::Delete(ns_id) => match l.remove(&ns_id) {
                    Some(_) => (CompletionStatus::success(), None),
                    None => (
                        CompletionStatus::new_simple(NvmeCommandStatus::InvalidMemoryRangeSetId),
                        None,
                    ),
                },
            }
        }
    }

    fn io_cmd_set_id_ns(&self) -> CommandSetSpecificIdNamespace {
        CommandSetSpecificIdNamespace::new()
    }
}

struct ChildProcGuard {
    process: Child,
    exited: bool,
    count: Arc<(AtomicBool, AtomicUsize, CommandConfig)>,
}

impl ChildProcGuard {
    fn new(child: Child, program: Arc<(AtomicBool, AtomicUsize, CommandConfig)>) -> Self {
        // I'm unconcerned with the contention overhead for this (unlike everywhere else I use an Arc)
        // We're about to spawn a child, that's gona be a shitload slower than this.
        let program = program.clone();
        program.1.fetch_add(1, atomic::Ordering::Relaxed);

        Self {
            process: child,
            exited: false,
            count: program,
        }
    }

    async fn wait(mut self) -> anyhow::Result<u64> {
        let rc = self.process.wait().await;
        self.exited = true;
        Ok(rc.map(|e| e.code().unwrap_or(0) as u64)?)
    }
}

impl Drop for ChildProcGuard {
    #[instrument(skip(self))]
    fn drop(&mut self) {
        if !self.exited {
            match self.process.start_kill() {
                Ok(_) => {}
                Err(e) => {
                    error!("Failed to kill child process: {}", e);
                    let _ = self
                        .process
                        .try_wait()
                        .inspect_err(|e| error!("Failed to wait for child: {e}"));
                    self.count.1.fetch_sub(1, atomic::Ordering::Release);
                    return;
                }
            }
            // Dont bother updating `self.exited`

            let mut waited = 0;
            while std::pin::pin!(self.process.wait())
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
            {
                trace!("Waiting for child process to exit");
                waited += 1;
                std::thread::yield_now();
            }
            if waited > 0 {
                debug!("Child process did not exit immediately. Waited {waited} times");
            }
        }
        self.count.1.fetch_sub(1, atomic::Ordering::Release);
    }
}

pub(crate) trait ComputeCommandSet {
    fn execute_program(
        &self,
        memory_range_set: MemoryRangeSet,
        program_index: u16,
        data_len: u32,
        parameter_data: [u64; 2],
        data: Vec<Box<[u8]>>,
    ) -> impl Future<Output = (CompletionStatus, u64)> + Send + 'static;

    fn activate_program(
        &self,
        sel: ActivateSelect,
        program_index: u16,
        ctl: Arc<crate::controller::Controller>,
    ) -> impl Future<Output = CompletionStatus> + Send + 'static;

    fn memory_range_set_management(
        &self,
        verb: MemoryRangeActivateSelect,
        data: Box<[u8]>,
    ) -> impl Future<Output = (CompletionStatus, Option<MemoryRangeSetId>)> + Send + 'static;

    fn io_cmd_set_id_ns(&self) -> CommandSetSpecificIdNamespace;

    fn command_specific_id_ctl(&self) -> u32 {
        COMPUTE_VERSION
    }
}

impl IoCommandEngine for ComputeNamespace {
    fn run_cmd(&self, sqe: SubmissionQueueEntry, data: Vec<Box<[u8]>>) -> BoxedCommand<'_> {
        async move {
            let Ok(t) = Opcode::try_read_from_bytes(&[sqe.header.command_opcode]) else {
                return async move {
                    (
                        CompletionQueueEntry::new_no_head(
                            sqe.header.command_id,
                            CompletionStatus::new_simple(NvmeGenericStatus::InvalidCommandOpcode),
                            0,
                        ),
                        vec![],
                    )
                }
                .boxed();
            };

            match t {
                Opcode::Execute => {
                    let args = match exec_compute_args(&sqe) {
                        Ok(args) => args,
                        Err(e) => {
                            return async move {
                                (
                                    CompletionQueueEntry::new_no_head(
                                        sqe.header.command_id,
                                        e,
                                        0u64,
                                    ),
                                    vec![],
                                )
                            }
                            .boxed();
                        }
                    };
                    self.execute_program(args.0, args.1, args.2, args.3, data)
                        .map(move |(e, v)| {
                            (
                                CompletionQueueEntry::new_no_head(sqe.header.command_id, e, v),
                                vec![],
                            )
                        })
                        .boxed()
                }
            }
        }
        .boxed()
    }

    fn identify_ns(&self, args: IdentifyArgs) -> BoxFuture<'_, (CompletionStatus, Box<[u8]>)> {
        async move {
            let mut buffer = Vec::with_capacity(4096);
            match args.cns {
                IdentifyPage::IoCommandIdentifyController => {
                    buffer.extend_from_slice(self.command_specific_id_ctl().as_bytes())
                }
                IdentifyPage::IoCommandIdentifyNsStruct => {
                    buffer.extend_from_slice(self.io_cmd_set_id_ns().as_bytes())
                }
                IdentifyPage::NamespaceDescriptorList => {
                    NsDescriptor::CommandSetId(CommandSet::ComputationalPrograms)
                        .push_vec(&mut buffer)
                }
                page => {
                    warn!(
                        "Host requested {page:?} which is not supported by {}",
                        std::any::type_name::<Self>()
                    );
                    return (
                        CompletionStatus::new_simple(NvmeGenericStatus::InvalidFieldInCommand),
                        vec![].into_boxed_slice(),
                    );
                }
            };
            buffer.resize(4096, 0);
            (CompletionStatus::success(), buffer.into_boxed_slice())
        }
        .boxed()
    }
}

fn exec_compute_args(
    sqe: &SubmissionQueueEntry,
) -> Result<(MemoryRangeSet, u16, u32, [u64; 2]), CompletionStatus> {
    let pind = sqe.dword_2[0] as u16;
    let range_set_id = (sqe.dword_2[0] >> 16) as u16;
    let n_ranges = sqe.dword_2[1];
    let dlen = sqe.metadata_ptr as u32;
    let cparam_1 = sqe.dword_10[0] as u64 | ((sqe.dword_10[1] as u64) << 32);
    let cparam_2 = sqe.dword_10[2] as u64 | ((sqe.dword_10[3] as u64) << 32);

    let mrs = match (range_set_id, n_ranges) {
        (0, r) => MemoryRangeSet::MemoryRangeInDataLen(r as u16),
        (r, 0) => MemoryRangeSet::MemoryRangeSetId(MemoryRangeSetId::new(r).unwrap()), // unwrap cannot fail
        _ => {
            return Err(CompletionStatus::new_simple(
                NvmeGenericStatus::InvalidFieldInCommand,
            ));
        }
    };

    if let (0, MemoryRangeSet::MemoryRangeInDataLen(_)) = (dlen, mrs) {
        // fixme: I should a proper workaround to this, like adding a feature to change the position of DLEN to cdw15
        warn!(
            "DLEN is `0` but it should be at least this may be caused by a Linux bug that prevents setting cdw4 & cdw5"
        )
    };

    Ok((mrs, pind, dlen, [cparam_1, cparam_2]))
}

pub(crate) fn get_activate_args(sqe: &SubmissionQueueEntry) -> Option<(ActivateSelect, u16)> {
    let a = ActivateSelect::from_sqe(sqe)
        .inspect_err(|e| warn!("{}", e))
        .ok()?;
    Some((a, sqe.dword_10[0] as u16))
}

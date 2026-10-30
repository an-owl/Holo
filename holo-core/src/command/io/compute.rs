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
//! 1. The [MemoryRegionInfo] containing the memory regions for the program surrounded in an
//!    ASCII start-of-text `\u{0002}` and end-of-text `\u{0003}` character.
//! 2. The arguments passed in CPARAM# given as a u64.
//! 3. A line-feed character `\n`
//! 4. The data given in the data buffer as a byte stream.
//!
//! No further data will be given.

use anyhow::bail;
use holo_common::command::NamespaceId;
use serde::Deserialize;
use std::collections::HashMap;
use std::num::NonZeroU16;
use std::process::{Command, Stdio};
use std::sync::atomic::AtomicBool;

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

#[cfg(all(target_os = "linux", feature = "compute"))]
#[repr(C)]
pub struct MemoryRegionInfo {
    _pad: u32,
    pub fd: std::os::unix::io::RawFd,
    pub nsid: NamespaceId,
    pub offset: usize,
    pub size: usize,
}

pub(crate) struct ComputeNamespace {
    memory_ranges: HashMap<MemoryRangeSetId, Vec<MemoryRegionInfo>>,
    commands: HashMap<u16, (AtomicBool, Command)>,
}

impl ComputeNamespace {
    pub fn new(cfg: &str) -> anyhow::Result<Self> {
        let root: toml::Table = toml::from_str(cfg)?;
        let toml::Value::Array(programs) = root.get("programs").ok_or(anyhow::anyhow!(
            "Expected 'programs' field containing the program list"
        ))?
        else {
            bail!("Expected programs list to be an array");
        };

        let mut commands = HashMap::new();
        for (count, i) in programs
            .iter()
            .map(|e| toml::from_str(&e.to_string()))
            .enumerate()
        {
            let config: CommandConfig = i?;
            commands.insert(count as u16, (AtomicBool::new(false), config.into_cmd()));
        }

        Ok(Self {
            memory_ranges: HashMap::new(),
            commands,
        })
    }
}

#[derive(Deserialize)]
struct CommandConfig {
    exec: String,
    args: Vec<String>,
}

impl CommandConfig {
    fn into_cmd(self) -> Command {
        let mut cmd = Command::new(self.exec);
        cmd.args(self.args)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .stdin(Stdio::piped());
        cmd
    }
}

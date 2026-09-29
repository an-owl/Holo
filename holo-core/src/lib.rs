use std::ffi::CStr;
use std::fmt::Display;
use tracing::{error, instrument};
use zerocopy::{Immutable, IntoBytes};

extern crate self as holo_nvme;

pub mod fabric;
pub mod nvm;
pub mod sgl;
pub mod string;

/// This contains an NVMe Qualified Name.
///
/// The NVMe Qualified name is a 223 byte null terminated utf-8 string.
///
/// The NQN is formatted as `nqn.2014-08.com.example:nvme.host.sys.xyz`.
/// The exact sections of the NQN formatting are as follows
///
/// 1. The string "nqn."
/// 2. A date given as "yyyy-mm" where the domain name is valid and owned by the operator/administrator.
/// 3. The string "."
/// 3. A URL in reverse domain order (`com.xyz` instead of `xyz.com`), or `org.nvmexpress`
/// 4. The string ":"
/// 5. A string which is unique to the domain.
#[derive(Debug, Eq, PartialEq, Clone, IntoBytes, Immutable)]
#[repr(C)]
pub struct NvmeQualifiedName([u8; 256]);

impl NvmeQualifiedName {
    const NQN_LEN: usize = 223;

    #[instrument]
    pub fn new(raw: &[u8; 256]) -> Option<NvmeQualifiedName> {
        // todo: Check that the ID is actually a valid one.
        let str = CStr::from_bytes_until_nul(&*raw).ok()?;
        if str.count_bytes() > Self::NQN_LEN {
            error!("NQN length exceeds allowed length");
            return None;
        }

        // We are just guaranteeing that it is utf8
        let _ = str
            .to_str()
            .inspect_err(|e| error!("NQN is not utf8 {e}"))
            .ok()?;
        Some(NvmeQualifiedName(*raw))
    }

    pub const fn empty() -> NvmeQualifiedName {
        NvmeQualifiedName([0; 256])
    }

    pub fn len(&self) -> usize {
        let Some(len) = self.0.iter().position(|c| b'\0' == *c) else {
            unreachable!()
        };
        len
    }
}

impl AsRef<[u8]> for NvmeQualifiedName {
    fn as_ref(&self) -> &[u8] {
        &self.0[..self.len()]
    }
}

impl AsRef<str> for NvmeQualifiedName {
    fn as_ref(&self) -> &str {
        let Ok(s) = str::from_utf8(&self.0[..self.len()]) else {
            unreachable!()
        };
        s
    }
}

impl Default for NvmeQualifiedName {
    fn default() -> Self {
        Self::empty()
    }
}

impl Display for NvmeQualifiedName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        AsRef::<str>::as_ref(self).fmt(f)
    }
}

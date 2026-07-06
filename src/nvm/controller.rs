use zerocopy::{Immutable, IntoBytes, KnownLayout, TryFromBytes};

pub(super) struct Controller {}
mod signalling;

trait ControllerProperties {
    /// Gets a property at the specified offset. All properties are returned as a `u64`,
    /// if the property is smaller than u64 then it must be zero extended.
    ///
    /// If `property` is set to an invalid field then this fn will return (todo: uuh what?)
    fn get_property(&self, property: u32) -> Result<u64, ()>;

    /// "Writes" a value into the specified property, to be interperated by the controller.
    /// `value` must be zero extended to a `u64` if the property is smaller than `u64`
    ///
    /// If `property` is not a valid field then this fn will return (todo)
    fn set_property(&mut self, property: u32, value: u64) -> Result<(), ()>;
}

#[repr(transparent)]
#[derive(
    Debug,
    Clone,
    Copy,
    Ord,
    PartialOrd,
    Eq,
    PartialEq,
    Hash,
    TryFromBytes,
    KnownLayout,
    Immutable,
    IntoBytes,
)]
pub(crate) struct ControllerId(pub(crate) u16);

impl ControllerId {
    pub(crate) const DYN_ALLOC_CTL: Self = Self(0xffff);
    pub(crate) const STATIC_AUTO_CTL: Self = Self(0xfffe);
    pub(crate) const INVALID_ID_RANGE: core::ops::Range<u16> = 0xfff0..0xffff;
}

mod proeprties {
    // Many consts in here will never be used, due to this being a message based implementation.
    // However, I think all the capabilities should be included for completeness.
    #![allow(dead_code)]

    pub const NVME_REG_CAP: u32 = 0x0000;
    pub const NVME_REG_VS: u32 = 0x0008;
    pub const NVME_REG_INTMS: u32 = 0x000C;
    pub const NVME_REG_INTMC: u32 = 0x0010;
    pub const NVME_REG_CC: u32 = 0x0014;
    pub const NVME_REG_CSTS: u32 = 0x001C;
    pub const NVME_REG_NSSR: u32 = 0x0020;
    pub const NVME_REG_AQA: u32 = 0x0024;
    pub const NVME_REG_ASQ: u32 = 0x0028;
    pub const NVME_REG_ACQ: u32 = 0x0030;
    pub const NVME_REG_CMBLOC: u32 = 0x0038;
    pub const NVME_REG_CMBSZ: u32 = 0x003C;
    pub const NVME_REG_BPINFO: u32 = 0x0040;
    pub const NVME_REG_BPRSEL: u32 = 0x0044;
    pub const NVME_REG_BPMBL: u32 = 0x0048;
    pub const CMBMSC: u32 = 0x0050;
    pub const CMBSTS: u32 = 0x0058;
    pub const CMBEBS: u32 = 0x005C;
    pub const CMBSWTP: u32 = 0x0060;
    pub const NSSD: u32 = 0x0064;
    pub const CRTO: u32 = 0x0068;
    pub const PMRCAP: u32 = 0x0E00;
    pub const PMRCTL: u32 = 0x0F004;
    pub const PMRSTS: u32 = 0x0E08;
    pub const PMREBS: u32 = 0x0E0c;
    pub const PMRSWTP: u32 = 0x0E10;
    pub const PMRMSCL: u32 = 0x0E14;
    pub const PMRMSCU: u32 = 0x0E18;
}

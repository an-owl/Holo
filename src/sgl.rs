use zerocopy::{FromBytes, Immutable, KnownLayout};

const TCP_NON_CAPSULE_DATA: u8 = 0xA;

#[repr(C)]
#[derive(Debug, FromBytes, KnownLayout, Immutable, Copy, Clone)]
pub(crate) struct SglDescriptorRaw {
    address: u64,
    length: u32,
    _reserved: [u8; 3],
    tag: DescriptorTag,
}

#[derive(Debug, FromBytes, KnownLayout, Immutable, Copy, Clone)]
pub(crate) struct DescriptorTag(u8);
bitfield::bitfield_bitrange!(struct DescriptorTag(u8));

impl DescriptorTag {
    bitfield::bitfield_fields! {
        u8;
        sub_type_raw, _: 3,0;
        typ_raw,_: 7,4;
    }
}

impl SglDescriptorRaw {
    pub fn count(&self) -> u32 {
        self.length
    }

    pub fn must_fetch(&self) -> bool {
        self.tag.sub_type_raw() == TCP_NON_CAPSULE_DATA
    }
}

use zerocopy::{FromBytes, Immutable, KnownLayout};

const TCP_NON_CAPSULE_DATA: u8 = 0xA;

#[repr(C)]
#[derive(Debug, FromBytes, KnownLayout, Immutable, Copy, Clone)]
pub struct SglDescriptorRaw {
    address: u64,
    length: u32,
    _reserved: [u8; 3],
    tag: DescriptorTag,
}

#[derive(Debug, FromBytes, KnownLayout, Immutable, Copy, Clone, Eq, PartialEq)]
pub struct DescriptorTag(u8);
bitfield::bitfield_bitrange!(struct DescriptorTag(u8));

impl DescriptorTag {
    bitfield::bitfield_fields! {
        u8;
        sub_type_raw, _: 3,0;
        typ_raw,_: 7,4;
    }
}

impl DescriptorTag {
    /// Constructs a new `DescriptorTag` from raw values.
    ///
    /// # Panics
    ///
    /// If `typ` or `sub_typ` is greater than `0xf` then this will will panic.
    pub const fn new(typ: u8, sub_typ: u8) -> DescriptorTag {
        assert!(sub_typ < 0x10);
        assert!(typ < 0x10);

        DescriptorTag((typ << 4) | sub_typ)
    }

    pub fn typ(&self) -> u8 {
        self.typ_raw()
    }

    pub fn sub_typ(&self) -> u8 {
        self.sub_type_raw()
    }
}

impl SglDescriptorRaw {
    pub const fn new(address: u64, length: u32, tag: DescriptorTag) -> Self {
        Self {
            address,
            length,
            _reserved: [0; 3],
            tag,
        }
    }

    /// Returns the [DescriptorTag] of the `self`.
    pub fn tag(&self) -> DescriptorTag {
        self.tag
    }

    /// Returns the address described by the SGL.
    /// `self.tag.sub_type()` is `1`, then this describes the offset from where the data can be transferred.
    pub fn address(&self) -> u64 {
        self.address
    }

    /// Indicates the length of the block. This value may be `0`, to indicate not data to be transferred.
    pub fn len(&self) -> u32 {
        self.length
    }

    pub fn must_fetch(&self) -> bool {
        self.tag.sub_type_raw() == TCP_NON_CAPSULE_DATA
    }
}

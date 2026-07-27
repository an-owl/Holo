use crate::fabric::tcp::pdu::PduError::NoData;
use std::mem::offset_of;
use std::num::NonZero;
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, TryFromBytes, Unaligned};

/// Indicates the PDU format versions supported.
///
/// `0` is the lowest version available, so all versions below `PDU_FORMAT_VERSION` are supported.
pub const PDU_FORMAT_VERSION: u16 = 0;

#[repr(C, packed)]
#[derive(IntoBytes, KnownLayout, Immutable, TryFromBytes, Unaligned)]
pub(crate) struct PacketDataUnit {
    common_header: CommonHeader,
    the_rest: [u8],
}

impl PacketDataUnit {
    pub(crate) fn get_header(&'_ self) -> Result<Header<'_>, BigErrorStatus> {
        let len = self.common_header.header_len as usize;

        fn map_pdu_err<Src, Dst: ?Sized + TryFromBytes>(
            e: zerocopy::TryCastError<Src, Dst>,
        ) -> BigErrorStatus {
            match e {
                zerocopy::TryCastError::Size(_) => BigErrorStatus::InvalidPduHeaderField(
                    offset_of!(PacketDataUnit, common_header.pdu_length) as u32,
                ),
                // Note: We currently cannot determine the position of the error
                zerocopy::TryCastError::Validity(_) => {
                    BigErrorStatus::InvalidPduHeaderField(0xffffffff)
                }
                zerocopy::TryCastError::Alignment(_) => unreachable!(),
            }
        }

        match self.common_header.pdu_type {
            PDUType::IcReq => {
                if len == IC_REQ_LEN {
                    if self.common_header.pdu_length as usize == IC_REQ_LEN {
                        Ok(Header::IcReq(
                            TryFromBytes::try_ref_from_bytes(self.as_bytes())
                                .map_err(map_pdu_err)?,
                        ))
                    } else {
                        Err(BigErrorStatus::InvalidPduHeaderField(offset_of!(
                            CommonHeader,
                            pdu_length
                        )
                            as u32))
                    }
                } else {
                    Err(BigErrorStatus::InvalidPduHeaderField(
                        offset_of!(CommonHeader, header_len) as u32,
                    ))
                }
            }
            PDUType::IcResp => {
                if len == IC_RESP_LEN {
                    Ok(Header::IcResp(
                        TryFromBytes::try_ref_from_prefix(self.as_bytes())
                            .map_err(map_pdu_err)?
                            .0,
                    ))
                } else {
                    Err(BigErrorStatus::InvalidPduHeaderField(
                        offset_of!(CommonHeader, header_len) as u32,
                    ))
                }
            }
            PDUType::H2CTermReq => {
                if len == H2C_TERM_REQ_LEN {
                    Ok(Header::H2cTermReq(
                        TryFromBytes::try_ref_from_prefix(self.as_bytes())
                            .map_err(map_pdu_err)?
                            .0,
                    ))
                } else {
                    Err(BigErrorStatus::InvalidPduHeaderField(
                        offset_of!(CommonHeader, header_len) as u32,
                    ))
                }
            }
            PDUType::C2HTermReq => {
                if len == C2H_TERM_REQ_LEN {
                    Ok(Header::C2HTermReq(
                        TryFromBytes::try_ref_from_prefix(self.as_bytes())
                            .map_err(map_pdu_err)?
                            .0,
                    ))
                } else {
                    Err(BigErrorStatus::InvalidPduHeaderField(
                        offset_of!(CommonHeader, header_len) as u32,
                    ))
                }
            }
            PDUType::CapsuleCmd => {
                if len == CAPSULE_CMD_LEN {
                    Ok(Header::H2cCommand(
                        TryFromBytes::try_ref_from_prefix(self.as_bytes())
                            .map_err(map_pdu_err)?
                            .0,
                    ))
                } else {
                    Err(BigErrorStatus::InvalidPduHeaderField(
                        offset_of!(CommonHeader, header_len) as u32,
                    ))
                }
            }
            PDUType::CapsuleResp => {
                if len == CAPSULE_RESP_LEN {
                    Ok(Header::CapsuleResp(
                        TryFromBytes::try_ref_from_prefix(self.as_bytes())
                            .map_err(map_pdu_err)?
                            .0,
                    ))
                } else {
                    Err(BigErrorStatus::InvalidPduHeaderField(
                        offset_of!(CommonHeader, header_len) as u32,
                    ))
                }
            }
            PDUType::H2CData => {
                if len == H2C_DATA_LEN {
                    Ok(Header::H2CData(
                        TryFromBytes::try_ref_from_prefix(self.as_bytes())
                            .map_err(map_pdu_err)?
                            .0,
                    ))
                } else {
                    Err(BigErrorStatus::InvalidPduHeaderField(
                        offset_of!(CommonHeader, header_len) as u32,
                    ))
                }
            }
            PDUType::C2HData => {
                if len == C2H_DATA_LEN {
                    Ok(Header::C2HData(
                        TryFromBytes::try_ref_from_prefix(self.as_bytes())
                            .map_err(map_pdu_err)?
                            .0,
                    ))
                } else {
                    Err(BigErrorStatus::InvalidPduHeaderField(
                        offset_of!(CommonHeader, header_len) as u32,
                    ))
                }
            }
            PDUType::R2T => {
                if len == R2T_LEN {
                    Ok(Header::R2T(
                        TryFromBytes::try_ref_from_prefix(self.as_bytes())
                            .map_err(map_pdu_err)?
                            .0,
                    ))
                } else {
                    Err(BigErrorStatus::InvalidPduHeaderField(
                        offset_of!(CommonHeader, header_len) as u32,
                    ))
                }
            }
            PDUType::KDReq => {
                if len == KD_REQ_LEN {
                    Ok(Header::KdReq(
                        TryFromBytes::try_ref_from_prefix(self.as_bytes())
                            .map_err(map_pdu_err)?
                            .0,
                    ))
                } else {
                    Err(BigErrorStatus::InvalidPduHeaderField(
                        offset_of!(CommonHeader, header_len) as u32,
                    ))
                }
            }
            PDUType::KDResp => {
                if len == KD_RESP_LEN {
                    Ok(Header::KdResp(
                        TryFromBytes::try_ref_from_prefix(self.as_bytes())
                            .map_err(map_pdu_err)?
                            .0,
                    ))
                } else {
                    Err(BigErrorStatus::InvalidPduHeaderField(
                        offset_of!(CommonHeader, header_len) as u32,
                    ))
                }
            }
        }
    }

    /// Returns the data contained within a PDU.
    ///
    /// Some PDU's don't contain any data
    fn get_data(&'_ self) -> Result<PduData<'_>, PduError> {
        match self.common_header.pdu_type {
            PDUType::IcReq | PDUType::IcResp | PDUType::CapsuleResp | PDUType::R2T => Err(NoData),
            PDUType::H2CTermReq | PDUType::C2HTermReq => Ok(PduData::PduHeader(
                zerocopy::TryFromBytes::try_ref_from_bytes(self.data_raw())
                    .map_err(|_| PduError::Malformed)?,
            )),
            PDUType::CapsuleCmd => Ok(PduData::Capsule(self.data_raw())),
            PDUType::H2CData | PDUType::C2HData => Ok(PduData::Raw(self.data_raw())),
            PDUType::KDReq => Ok(PduData::KickstartRecord(
                zerocopy::TryFromBytes::try_ref_from_bytes(self.data_raw())
                    .map_err(|_| PduError::Malformed)?,
            )),
            PDUType::KDResp => Ok(PduData::Nqn(
                zerocopy::FromBytes::ref_from_bytes(self.data_raw())
                    .map_err(|_| PduError::Malformed)?,
            )),
        }
    }

    fn data_raw(&self) -> &[u8] {
        &self
            .as_bytes()
            .get(self.common_header.data_offset as usize..)
            .unwrap_or(&[])
    }

    fn validate(&self) -> Result<(), PduError> {
        if self.common_header.pdu_length as usize != self.as_bytes().len() {
            return Err(PduError::InvalidSize);
        }

        let (header, data) = self
            .common_header
            .pdu_type
            .digest(&self.common_header.flags);

        if header {
            let header_end = self.common_header.header_len as usize - size_of::<CommonHeader>();
            let Ok(crc): Result<u32, _> =
                zerocopy::FromBytes::read_from_bytes(&self.as_bytes()[header_end..header_end + 4])
            else {
                // We can alwats cast [u8;4] to u32
                unreachable!()
            };

            if crc
                != crc_fast::crc32_iscsi(
                    &(self.as_bytes()[..self.common_header.header_len as usize]),
                )
            {
                return Err(PduError::InvalidHeaderCRC);
            }
        }
        if data {
            let Ok((_, crc)): Result<(_, u32), _> =
                zerocopy::FromBytes::read_from_suffix(&self.the_rest)
            else {
                unreachable!()
            };

            if crc
                != crc_fast::crc32_iscsi(
                    &self.as_bytes()[self.common_header.data_offset as usize..],
                )
            {
                return Err(PduError::InvalidDataCRC);
            }
        }

        Ok(())
    }
}

pub(crate) enum Header<'a> {
    IcReq(&'a IcReq),
    IcResp(&'a IcReq),
    H2cTermReq(&'a H2CTermReq),
    C2HTermReq(&'a H2CTermReq),
    H2cCommand(&'a CapsuleCmd),
    CapsuleResp(&'a CapsuleResp),
    H2CData(&'a H2CData),
    C2HData(&'a C2HData),
    R2T(&'a ReadyToTransfer),
    KdReq(&'a KdReq),
    KdResp(&'a KdResp),
}

impl<'a> Header<'a> {
    pub(super) fn header_as_bytes(self) -> &'a [u8] {
        match self {
            Header::IcReq(header) => header.as_bytes(),
            Header::IcResp(header) => header.as_bytes(),
            Header::H2cTermReq(header) => header.as_bytes(),
            Header::C2HTermReq(header) => header.as_bytes(),
            Header::H2cCommand(header) => header.as_bytes(),
            Header::CapsuleResp(header) => header.as_bytes(),
            Header::H2CData(header) => header.as_bytes(),
            Header::C2HData(header) => header.as_bytes(),
            Header::R2T(header) => header.as_bytes(),
            Header::KdReq(header) => header.as_bytes(),
            Header::KdResp(header) => header.as_bytes(),
        }
    }
}

pub(crate) enum PduData<'a> {
    /// Data contained within [Header::H2cTermReq] & [Header::C2HTermReq].
    ///
    /// Indicates the PDU that was being processed when the error occurred.
    ///
    /// Note: [PacketDataUnit::validate] should not be called on this value,
    /// as the PDU may be malformed due to it missing digests and data where the header
    /// indicates that it is present.
    PduHeader(&'a PacketDataUnit),

    /// NVMe capsule contained inside a [Header::H2cCommand] PDU.
    // todo: Change this to an actual capsule.
    Capsule(&'a [u8]),

    /// Raw data buffer, used by [Header::H2CData], and [Header::C2HData]
    Raw(&'a [u8]),

    KickstartRecord(&'a [KickstartRecord]),
    Nqn(&'a NvmeQualifiedName),
}

#[repr(C, packed)]
#[derive(TryFromBytes, KnownLayout, IntoBytes, Immutable, Unaligned, Debug)]
pub(crate) struct CommonHeader {
    pub(super) pdu_type: PDUType,
    pub(super) flags: PduFlags,
    /// Length of the PDU header in bytes. (not including the header digest)
    pub(super) header_len: u8,
    pub(super) data_offset: u8,
    pub(super) pdu_length: u32,
}

impl CommonHeader {
    pub(crate) fn has_data(&self) -> bool {
        match self.pdu_type {
            PDUType::IcReq
            | PDUType::IcResp
            | PDUType::H2CTermReq
            | PDUType::C2HTermReq
            | PDUType::CapsuleResp
            | PDUType::R2T => false,

            PDUType::CapsuleCmd
            | PDUType::H2CData
            | PDUType::C2HData
            | PDUType::KDReq
            | PDUType::KDResp => true,
        }
    }

    pub(crate) const fn data_length(&self) -> usize {
        if self.data_offset < self.header_len {
            return 0;
        }

        (self.pdu_length as usize).saturating_sub(self.data_offset as usize)
    }
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, TryFromBytes, KnownLayout, IntoBytes, Immutable)]
#[repr(u8)]
pub(crate) enum PDUType {
    /// Initialize connection request:
    ///
    /// A PDU sent from ha host to a controller to communicate NVMe/TCP connection parameters
    /// and establish an NVMe/TCP connection.
    IcReq = 0x00,

    /// Initialize connection response:
    ///
    /// A PDU send from a controller to a host to accept a connection request
    /// and communicate NVMe/TCP connection parameters.
    IcResp = 0x01,

    /// Host to controller terminate connection request:
    ///
    /// A PDU sent from host to a controller in response to a fatal transport error.
    H2CTermReq = 0x02,

    /// Controller to host terminate connection request:
    ///
    /// A PDU Sent from the controller to the host in response to a fatal transport error.
    C2HTermReq = 0x03,

    /// Command capsule:
    ///
    /// A PDU sent from a host to a controller to transfer a fabrics command capsule.
    CapsuleCmd = 0x04,

    /// Response capsule:
    ///
    /// A PDU sent from a controller to a host to transfer a fabrics response capsule.
    CapsuleResp = 0x05,

    /// Host to controller data:
    ///
    /// A PDU sent from a host to a controller to transfer data to the controller.
    H2CData = 0x06,

    /// Controller to host data:
    ///
    /// A PDU sent from the controller to a host to transfer data to the host.
    C2HData = 0x07,

    /// Ready to transfer:
    ///
    /// A PDU sent from a controller to a host to indicate that the controller is ready to accept data.
    R2T = 0x09,

    /// Kickstart discovery request:
    ///
    /// A PDU sent from a DDC to a CDC to request a pull registration and communicate
    /// connection parameters to be used during the subsequent pull registration.
    ///
    // todo: Link this and KDRresp to kickstart discovery stuff
    KDReq = 0x0A,

    /// Kickstart discovery response:
    ///
    /// A PDU sent from a CDC to ad DDC to accept a pull registration request and connection parameters.
    KDResp = 0x0B,
}

#[derive(TryFromBytes, KnownLayout, IntoBytes, Immutable, Debug, Copy, Clone)]
pub(super) struct PduFlags(u8);

impl PduFlags {
    const HEADER_DIGEST: u8 = 1 << 0;
    const DATA_DIGEST: u8 = 1 << 1;
    const DATA_LAST_PDU: u8 = 1 << 2;
    const DATA_TX_SUCCESS: u8 = 1 << 3;
}

impl PDUType {
    pub(super) const fn digest(&self, flags: &PduFlags) -> (bool, bool) {
        let t = flags.0 & (PduFlags::HEADER_DIGEST | PduFlags::DATA_DIGEST);
        match (self, t) {
            (
                PDUType::IcReq
                | PDUType::IcResp
                | PDUType::H2CTermReq
                | PDUType::C2HTermReq
                | PDUType::C2HData,
                _,
            ) => (false, false),

            (PDUType::CapsuleCmd | PDUType::H2CData | PDUType::KDReq | PDUType::KDResp, 0) => {
                (false, false)
            }
            (PDUType::CapsuleCmd | PDUType::H2CData | PDUType::KDReq | PDUType::KDResp, 1) => {
                (true, false)
            }
            (PDUType::CapsuleCmd | PDUType::H2CData | PDUType::KDReq | PDUType::KDResp, 2) => {
                (false, true)
            }
            (PDUType::CapsuleCmd | PDUType::H2CData | PDUType::KDReq | PDUType::KDResp, 3) => {
                (true, true)
            }

            (PDUType::CapsuleResp | PDUType::R2T, 1) => (true, false),
            (PDUType::CapsuleResp | PDUType::R2T, 0) => (false, false),
            _ => unreachable!(),
        }
    }
}

pub(super) trait PduHeader:
    Send + Sync + Sized + zerocopy::IntoBytes + zerocopy::Immutable + zerocopy::KnownLayout + 'static
{
    fn header(&self) -> &CommonHeader;
    fn header_mut(&mut self) -> &mut CommonHeader;
}

#[derive(Debug)]
pub(crate) enum PduError {
    InvalidSize,
    InvalidHeaderCRC,
    InvalidDataCRC,
    Malformed,
    /// This is informative, it should always be handled unless data is required.
    NoData,
    UnknownPDU,
}

#[repr(C, packed)]
#[derive(TryFromBytes, KnownLayout, IntoBytes, Immutable, Unaligned)]
pub(crate) struct IcReq {
    common_header: CommonHeader,
    pub(super) pdu_format_version: u16, // only `0` is supported.
    pub(super) host_pdu_data_alignment: u8,
    pub(super) digest: u8, // todo: Bitfield
    pub(super) max_r2t: u32,
    _reserved: [u8; 112],
}

pub(super) type IcResp = IcReq; // Currently these are identical

impl PduHeader for IcReq {
    fn header(&self) -> &CommonHeader {
        &self.common_header
    }

    fn header_mut(&mut self) -> &mut CommonHeader {
        &mut self.common_header
    }
}

impl IcReq {
    const ENABLE_HEADER_DIGEST: u8 = 1 << 0;
    const ENABLE_DATA_DIGEST: u8 = 1 << 1;

    /// Returns the `(HDGST_ENABLE,DDGST_ENABLE)` bits.
    pub(super) const fn get_digest(&self) -> (bool, bool) {
        (
            self.digest & Self::ENABLE_HEADER_DIGEST != 0,
            self.digest & Self::ENABLE_DATA_DIGEST != 0,
        )
    }

    /// Returns the maximum number of outstanding R2T PDUs, as an integer.
    ///
    /// The raw value is `actual-1`.
    ///
    /// This value may overflow, If it does then the actual value is truncated.
    /// This should be fine as we are potentially loosing one out of 4 billion outstanding R2T's which is a loss of 2e-10%.
    /// We are unlikely to notice a performance impact from this.
    pub(super) const fn get_max_r2t(&self) -> NonZero<u32> {
        let Some(n) = NonZero::new(self.max_r2t.saturating_add(1)) else {
            unreachable!()
        };
        n
    }

    /// Returns the minimum data alignment
    ///
    /// This value is calculated as `(raw+1)*4`. Values that are not aligned to `4` is not valid.
    /// alignment cannot be smaller than 4.
    ///
    /// # Errors
    ///
    /// If this field is out of bounds (e.g `raw>31`) then this will return
    /// [BigErrorStatus::InvalidPduHeaderField] and the caller must terminate the connection.
    pub(super) const fn get_alignment(&self) -> Result<NonZero<u8>, BigErrorStatus> {
        const MAX_ALIGNMENT: u8 = (31 + 1) * 4;
        let Some(n) = NonZero::new((self.host_pdu_data_alignment + 1) * 4) else {
            unreachable!()
        };
        if n.get() > MAX_ALIGNMENT {
            Err(BigErrorStatus::InvalidPduHeaderField(
                offset_of!(Self, host_pdu_data_alignment) as u32,
            ))
        } else {
            Ok(n)
        }
    }
}

impl IcResp {
    /// Constructs a new [IcResp] PDU.
    ///
    /// # Panics
    ///
    /// `max_data_size` must not be smaller than 4KiB
    ///
    /// # Fabric Errors
    ///
    /// Digest may only be enabled if supported by the host.
    pub(super) fn new(
        digest: (bool, bool),
        pdu_version: u16,
        data_alignment: NonZero<u8>,
        max_data_size: u32,
    ) -> Self {
        debug_assert!(max_data_size >= 4096);
        debug_assert!(data_alignment.get() <= 8);
        let mut digest_flags = 0;
        digest.0.then(|| digest_flags |= Self::ENABLE_HEADER_DIGEST);
        digest.1.then(|| digest_flags |= Self::ENABLE_DATA_DIGEST);

        Self {
            common_header: CommonHeader {
                pdu_type: PDUType::IcResp,
                flags: PduFlags(0),
                header_len: IC_RESP_LEN as u8,
                data_offset: 0, // Field is reserved, so must be `0`
                pdu_length: IC_RESP_LEN as u32,
            },
            pdu_format_version: pdu_version,
            host_pdu_data_alignment: (data_alignment.get() / 4) - 1,
            digest: digest_flags,
            max_r2t: max_data_size,
            _reserved: [0; _],
        }
    }
}

#[repr(C, packed)]
#[derive(IntoBytes, KnownLayout, Immutable, TryFromBytes, Unaligned)]
pub(crate) struct H2CTermReq {
    common_header: CommonHeader,
    fatal_error_status: ErrorStatus,
    fatal_error_information: u32,
    _reserved: [u8; 10],
}

impl PduHeader for H2CTermReq {
    fn header(&self) -> &CommonHeader {
        &self.common_header
    }

    fn header_mut(&mut self) -> &mut CommonHeader {
        &mut self.common_header
    }
}

impl H2CTermReq {
    pub(super) fn get_error(&self) -> BigErrorStatus {
        match self.fatal_error_status {
            ErrorStatus::InvalidPduHeaderField => {
                BigErrorStatus::InvalidPduHeaderField(self.fatal_error_information)
            }
            ErrorStatus::PduSequenceError => BigErrorStatus::PduSequenceError,
            ErrorStatus::HeaderDigestError => {
                BigErrorStatus::HeaderDigestError(self.fatal_error_information)
            }
            ErrorStatus::DataTransferOutOfRange => BigErrorStatus::DataTransferOutOfRange,
            ErrorStatus::LimitExceeded => BigErrorStatus::LimitExceeded,
            ErrorStatus::UnsupportedParameter => {
                BigErrorStatus::UnsupportedParameter(self.fatal_error_information)
            }
        }
    }
}

#[repr(u16)]
#[derive(IntoBytes, KnownLayout, Immutable, TryFromBytes, Debug, Clone, Copy, PartialEq, Eq)]
enum ErrorStatus {
    /// An invalid field in the transport header was detected.
    InvalidPduHeaderField = 1,

    /// An unexpected protocol sequence was detected.
    PduSequenceError = 2,

    /// A header digest was detected.
    HeaderDigestError = 3,

    /// An out-of-bounds condition was detected in a data transfer.
    DataTransferOutOfRange = 4,

    /// Sent by a host when the R2T rate limit is exceeded.
    ///
    /// Sent by a controller when with a data length that exceeds [MAXH2CDATA] was recieved.
    LimitExceeded = 5,

    /// An unsupported parameter was detected.
    UnsupportedParameter = 6,
}

/// A higher representation of [ErrorStatus]. See [ErrorStatus] for variants and their uses.
///
/// Contains values for the `fatal_error_information` field.
#[repr(u32)]
#[derive(Copy, Clone, Debug, PartialOrd, PartialEq)]
pub(super) enum BigErrorStatus {
    /// Indicates the field (as an offset in bytes) that caused the error.
    /// If multiple errors occurred then this indicates the first instance of the error.
    InvalidPduHeaderField(u32) = 1,
    PduSequenceError = 2,
    /// Contains the digest value that failed to validate.
    HeaderDigestError(u32) = 3,
    DataTransferOutOfRange = 4,
    LimitExceeded = 5,
    /// Indicates the field (as an offset in bytes) that caused the error.
    /// If multiple errors exist then this indicates the first.
    UnsupportedParameter(u32) = 6,
}

impl BigErrorStatus {
    pub(super) fn into_term_request(self, pdu_header: Header<'_>) -> (C2HTermReq, &[u8]) {
        let header_bytes = pdu_header.header_as_bytes();
        self.into_term_request_with_bytes(header_bytes)
    }

    pub(super) fn into_term_request_with_bytes(self, pdu_header: &[u8]) -> (C2HTermReq, &[u8]) {
        let h = C2HTermReq {
            common_header: CommonHeader {
                pdu_type: PDUType::C2HTermReq,
                flags: PduFlags(0),
                header_len: C2H_TERM_REQ_LEN as u8,
                data_offset: 0,
                pdu_length: (C2H_TERM_REQ_LEN + pdu_header.len()) as u32,
            },
            fatal_error_status: ErrorStatus::InvalidPduHeaderField,
            fatal_error_information: 0,
            _reserved: [0u8; _],
        };

        (h, pdu_header)
    }
}

pub(crate) type C2HTermReq = H2CTermReq;
#[repr(C, packed)]
#[derive(IntoBytes, KnownLayout, Immutable, TryFromBytes, Unaligned)]
pub(crate) struct CapsuleCmd {
    common_header: CommonHeader,
    pub(super) command_capsule_sqe: [u8; 64],
}

impl PduHeader for CapsuleCmd {
    fn header(&self) -> &CommonHeader {
        &self.common_header
    }

    fn header_mut(&mut self) -> &mut CommonHeader {
        &mut self.common_header
    }
}
#[repr(C, packed)]
#[derive(IntoBytes, KnownLayout, Immutable, TryFromBytes, Unaligned)]
pub(crate) struct CapsuleResp {
    common_header: CommonHeader,
    response: [u8; 16],
}

impl CapsuleResp {
    pub(super) const fn new(hdgst: bool, response: [u8; 16]) -> Self {
        let mut len = CAPSULE_RESP_LEN;
        if hdgst {
            len += 4;
        }
        Self {
            common_header: CommonHeader {
                pdu_type: PDUType::CapsuleResp,
                flags: PduFlags(hdgst as u8),
                header_len: CAPSULE_RESP_LEN as u8,
                data_offset: 0, // Reserved
                pdu_length: len as u32,
            },
            response,
        }
    }
}

impl PduHeader for CapsuleResp {
    fn header(&self) -> &CommonHeader {
        &self.common_header
    }

    fn header_mut(&mut self) -> &mut CommonHeader {
        &mut self.common_header
    }
}

/// Data PDUs transfer data between the host and controller. The PDU defines a command ID which
/// the data is associated with
///
// todo transfer tag
/// How much data and where the data is placed within the buffer.
///
/// Data transfers for a single command must always be transmitted in order.
/// Out of order or non-contiguous data is a fatal error.
/// Data for other commands may be transferred between other commands.
///
/// Bit 2 in the command header flags indicates whether this is the last data PDU in this sequence.
///
/// See [ReadyToTransfer] for more info about C2H-data transfers.
///
/// # Errors
///
/// * Reception of a data PDU with the `data_length` field larger than the [MAXH2CDATA] is a fatal [ErrorStatus::LimitExceeded] error.
/// * Data transfers for a single command that are received out of order are a fatal [ErrorStatus::PduSequenceError].
/// * Data must be transferred contiguously and in order, otherwise this results in a [ErrorStatus::PduSequenceError].
#[repr(C, packed)]
#[derive(IntoBytes, KnownLayout, Immutable, TryFromBytes, Unaligned)]
pub(crate) struct H2CData {
    common_header: CommonHeader,
    pub(super) command_capsule_id: u16,
    pub(super) transfer_tag: u16,
    /// Indicates the position in the buffer that this PDU's data should be placed.
    ///
    /// ## Example
    /// ``` ignore
    /// +---------------------------+
    /// |  [a]  |     [b]     | [c] |
    /// +---------------------------+
    /// ```
    ///
    /// * PDU `a` has a `data_offset` of `0`, its data is placed at the beginning of the buffer has a `data_length` of `7` bytes
    /// * PDU `b` has a `data_offset` if `7`, and its payload of 13 bytes is written at `7..20`
    /// * PDU `c` has a data offset of `20` and a data length of 5.
    ///
    /// The resulting buffer is 25 bytes with all PDUs indicating where their own data shall be placed.
    pub(super) data_offset: u32,
    pub(super) data_length: u32,
    _reserved: [u8; 4],
}

impl PduHeader for H2CData {
    fn header(&self) -> &CommonHeader {
        &self.common_header
    }

    fn header_mut(&mut self) -> &mut CommonHeader {
        &mut self.common_header
    }
}

impl H2CData {
    pub(crate) fn is_last(&self) -> bool {
        self.common_header.flags.0 & PduFlags::DATA_LAST_PDU != 0
    }
}
pub type C2HData = H2CData;

impl C2HData {
    /// Constructs a new C2HData PDU header.
    /// The intended usage of the result of this fn is that it is then used to send multiple PDU's
    /// after configuring the data using [Self::set_payload].
    #[must_use]
    pub(super) const fn new(cid: u16, digest: (bool, bool), pad_to: u8) -> Self {
        let flags = (digest.0 as u8) | ((digest.1 as u8) << 1);
        let hdgst = if digest.0 { 4 } else { 0 };
        let offset = (C2H_DATA_LEN + hdgst).next_multiple_of(pad_to as usize);
        Self {
            common_header: CommonHeader {
                pdu_type: PDUType::C2HData,
                flags: PduFlags(flags),
                header_len: C2H_DATA_LEN as u8,
                data_offset: offset as u8,
                pdu_length: 0,
            },
            command_capsule_id: cid,
            transfer_tag: 0, // Reserved c2h
            data_offset: 0,
            data_length: 0,
            _reserved: [0; _],
        }
    }

    /// Configures the header for a payload.
    ///
    /// - `pos` indicates the data offset
    /// - `len` indicates the number of bytes to be transferred.
    ///
    /// See the NVMe/TCP specification 1.2 section 3.3.2.1 for info about data buffer ordering.
    pub(super) const fn set_payload(&mut self, pos: u32, len: u32) {
        let padded_len = self.common_header.data_offset as u32;
        let ddgst = if (self.common_header.flags.0 & PduFlags::DATA_DIGEST) != 0 {
            4
        } else {
            0
        };
        let pdu_len = len + padded_len + ddgst;
        self.common_header.pdu_length = pdu_len;
        self.data_offset = pos;
        self.data_length += len;
    }

    /// Indicates this is the last PDU.
    ///
    /// This can also optionally set the success bit.
    /// When the success bit is sent, a completion queue entry must not be sent for this command.
    ///
    /// `success` may only be set to `true` when  SQ head updates are disabled.
    pub(super) const fn last_pdu(&mut self, success: bool) {
        let mut mask = PduFlags::DATA_LAST_PDU;
        if success {
            mask |= PduFlags::DATA_TX_SUCCESS
        }
        self.common_header.flags.0 |= mask;
    }
}

/// This PDU is sent to the host to inform the host that it may now send a [H2CData] PDU to the controller.
/// A controller will not accept any [H2CData] PDUs without receiving a corresponding `ReadyToTransfer` PDU.
///
/// Reception of a non-contiguous R2T PDU is considered a fatal error with a "PDU sequence error".
#[repr(C, packed)]
#[derive(IntoBytes, KnownLayout, Immutable, TryFromBytes, Unaligned)]
pub(crate) struct ReadyToTransfer {
    common_header: CommonHeader,
    pub(super) capsule_id: u16,
    pub(super) transfer_tag: u16,
    pub(super) data_offset: u32,
    pub(super) requested_data_len: u32,
    _reserved: u32,
}

impl ReadyToTransfer {
    pub(super) const fn new(
        transfer_tag: super::TransferTag,
        cid: u16,
        data_offset: u32,
        len: u32,
    ) -> Self {
        Self {
            common_header: CommonHeader {
                pdu_type: PDUType::R2T,
                flags: PduFlags(0),
                header_len: R2T_LEN as u8,
                data_offset: 0,
                pdu_length: R2T_LEN as u32,
            },
            capsule_id: cid,
            transfer_tag: transfer_tag.0,
            data_offset,
            requested_data_len: len,
            _reserved: 0,
        }
    }
}

impl PduHeader for ReadyToTransfer {
    fn header(&self) -> &CommonHeader {
        &self.common_header
    }

    fn header_mut(&mut self) -> &mut CommonHeader {
        &mut self.common_header
    }
}

#[repr(C, packed)]
#[derive(IntoBytes, KnownLayout, Immutable, TryFromBytes, Unaligned)]
pub(crate) struct KdReq {
    common_header: CommonHeader,
    kickstart_record_count: u16,
    discovery_record_entries: u16,
}

impl PduHeader for KdReq {
    fn header(&self) -> &CommonHeader {
        &self.common_header
    }

    fn header_mut(&mut self) -> &mut CommonHeader {
        &mut self.common_header
    }
}

#[repr(C, packed)]
#[derive(IntoBytes, KnownLayout, Immutable, TryFromBytes, Unaligned)]
pub(crate) struct KdResp {
    common_header: CommonHeader,
    kickstart_status: u8,
    failure_reason: u8,
}

impl PduHeader for KdResp {
    fn header(&self) -> &CommonHeader {
        &self.common_header
    }

    fn header_mut(&mut self) -> &mut CommonHeader {
        &mut self.common_header
    }
}

#[repr(C, packed)]
#[derive(IntoBytes, KnownLayout, Immutable, TryFromBytes, Unaligned)]
// todo: This is incomplete.
pub(crate) struct KickstartRecord {
    transport_type: u8,
    address_family: u8,
    transport_service_id: [u8; 32],
    transport_address: [u8; 256],
}

#[repr(C)]
#[derive(IntoBytes, KnownLayout, Immutable, FromBytes)]
pub(crate) struct NvmeQualifiedName([u8; 256]);

pub(super) const IC_REQ_LEN: usize = 128;
pub(super) const IC_RESP_LEN: usize = 128;
pub(super) const H2C_TERM_REQ_LEN: usize = 24;
pub(super) const C2H_TERM_REQ_LEN: usize = 24;
pub(super) const CAPSULE_CMD_LEN: usize = 72;
pub(super) const CAPSULE_RESP_LEN: usize = 24;
pub(super) const H2C_DATA_LEN: usize = 24;
pub(super) const C2H_DATA_LEN: usize = 24;
pub(super) const R2T_LEN: usize = 24;
pub(super) const KD_REQ_LEN: usize = 12;
pub(super) const KD_RESP_LEN: usize = 10;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn assert_pdu_headers_size() {
        assert_eq!(8, size_of::<CommonHeader>());

        assert_eq!(IC_REQ_LEN, size_of::<IcReq>());
        assert_eq!(IC_RESP_LEN, size_of::<IcResp>());
        assert_eq!(H2C_TERM_REQ_LEN, size_of::<H2CTermReq>());
        assert_eq!(C2H_TERM_REQ_LEN, size_of::<C2HTermReq>());
        assert_eq!(CAPSULE_CMD_LEN, size_of::<CapsuleCmd>());
        assert_eq!(CAPSULE_RESP_LEN, size_of::<CapsuleResp>());
        assert_eq!(H2C_DATA_LEN, size_of::<H2CData>());
        assert_eq!(C2H_DATA_LEN, size_of::<C2HData>());
        assert_eq!(R2T_LEN, size_of::<ReadyToTransfer>());
        assert_eq!(KD_REQ_LEN, size_of::<KdReq>());
        assert_eq!(KD_RESP_LEN, size_of::<KdResp>());
    }
}

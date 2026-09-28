use crate::fabric::tcp::pdu::{
    BigErrorStatus, CommonHeader, Header, PDUType, PduHeader, ReadyToTransfer,
};
use crate::fabric::{
    FabricError, FabricInit, FabricManagement, Message, Port, PortInformation, Response, iovec,
};
use anyhow::{anyhow, bail};
use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use serde::Deserialize;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt::{Debug, Display};
use std::future::Future;
use std::io::{IoSlice, IoSliceMut};
use std::mem::offset_of;
use std::net::{IpAddr, SocketAddr};
use std::num::{NonZero, NonZeroU32};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use toml::Table;
use tracing::{Instrument, debug, error, info, instrument, span, trace, warn};
use zerocopy::IntoBytes;

mod pdu;

const TCP_DEFAULT_PORT: u16 = 4420;
pub const TCP_NAME: &str = "tcp";

pub struct TcpManager {
    ports: tokio::sync::RwLock<Vec<TcpListener>>,
}

impl FabricManagement for TcpManager {
    fn connect(&self) -> BoxFuture<'_, anyhow::Result<Box<dyn Port>>> {
        /// Polls all listeners to check for inbound connections, returning the first result and
        /// index of the listener.
        struct TcpManagerConnectFuture<'a>(&'a [TcpListener]);

        impl<'a> Future for TcpManagerConnectFuture<'a> {
            type Output = (std::io::Result<(TcpStream, SocketAddr)>, usize);

            fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
                for (i, listener) in self.0.iter().enumerate() {
                    match listener.poll_accept(cx) {
                        Poll::Pending => {}
                        Poll::Ready(rc) => return Poll::Ready((rc, i)),
                    }
                }

                Poll::Pending
            }
        }

        async {
            span!(tracing::Level::INFO, "TcpManager::connect");
            let ports = self.ports.read().await;
            let (result, index) = TcpManagerConnectFuture(&*ports).await;
            drop(ports);
            return match result {
                Ok((socket, port)) => {
                    info!("TCP inbound connection from {}", port);
                    let port = Box::new(TcpPort::new(port, socket)) as Box<dyn Port>;
                    Ok(port)
                }
                Err(e) => {
                    let port = self.ports.write().await.remove(index);
                    error!(
                        "TCP listener encountered an error: {} on {:?}",
                        e,
                        port.local_addr()
                    );
                    Err(anyhow!(e))
                }
            };
        }
        .boxed()
    }
}

impl FabricInit for TcpManager {
    fn init(config: &Table) -> anyhow::Result<Self> {
        span!(tracing::Level::TRACE, "TCP-init");
        let toml = config
            .get(TCP_NAME)
            .ok_or(anyhow!("No TCP configuration"))?;
        let config: TcpFabricConfig = toml::from_str(&toml.as_table().unwrap().to_string())?;
        info!("Configuring TCP fabric for {}", config.ip);

        let listeners = if config.port.len() == 0 {
            warn!("No TCP port specified, using default");
            Vec::from([TcpListener::from_std(std::net::TcpListener::bind((
                config.ip,
                TCP_DEFAULT_PORT,
            ))?)?])
        } else {
            let mut v = Vec::with_capacity(config.port.len());
            for i in config.port.iter() {
                trace!("Initialized port {}", i);
                // Todo: How should errors be handled?
                let listener = std::net::TcpListener::bind((config.ip, *i))?;
                listener.set_nonblocking(true)?;
                v.push(TcpListener::from_std(listener)?)
            }
            v
        };

        Ok(Self {
            ports: tokio::sync::RwLock::new(listeners),
        })
    }
}

pub struct TcpPort {
    address: SocketAddr,
    stream: tokio::sync::Mutex<Option<OwnedReadHalf>>,
    sink: Arc<tokio::sync::Mutex<Option<OwnedWriteHalf>>>,

    header_digest_enable: std::sync::atomic::AtomicBool,
    data_digest_enable: std::sync::atomic::AtomicBool,

    maximum_r2t: std::sync::atomic::AtomicU32,
    data_alignment: std::sync::atomic::AtomicU8,

    data: tokio::sync::Mutex<DataHopper>,
}

impl TcpPort {
    fn new(address: SocketAddr, stream: TcpStream) -> Self {
        let (stream, sink) = stream.into_split();
        Self {
            address,
            stream: tokio::sync::Mutex::new(Some(stream)),
            sink: Arc::new(tokio::sync::Mutex::new(Some(sink))),

            header_digest_enable: std::sync::atomic::AtomicBool::new(false),
            data_digest_enable: std::sync::atomic::AtomicBool::new(false),

            maximum_r2t: std::sync::atomic::AtomicU32::new(0),
            data_alignment: std::sync::atomic::AtomicU8::new(4u8),
            data: tokio::sync::Mutex::new(DataHopper::new()),
        }
    }

    /// Sets the maximum outstanding R2T threshold.
    fn set_r2t(&self, r2t: NonZero<u32>) {
        trace!("MAX R2T set to {r2t}");
        self.maximum_r2t
            .store(r2t.get(), std::sync::atomic::Ordering::Relaxed);
        self.data.try_lock().unwrap().set_max_r2t(r2t);
    }

    /// Gets the maximum outstanding R2T PDU count.
    ///
    /// # Panics
    ///
    /// If the maximum R2T field has not been set then this fn will panic.
    ///
    /// ## Panic Justification
    ///
    /// Panicking on this is justified because there should not be any situation where this value
    /// is needed before the fabric is connected.
    fn get_r2t(&self) -> NonZero<u32> {
        let raw = self.maximum_r2t.load(std::sync::atomic::Ordering::Relaxed);
        let Some(n) = NonZero::new(raw) else {
            panic!("Maximum outstanding R2T not set")
        };
        n
    }

    /// Updates the data alignment.
    ///
    /// The alignment will only be updated if `alignment` is greater than the existing alignment.
    ///
    /// # Panics
    ///
    /// If `alignment` is not aligned to `4`, this fn will panic
    fn change_alignment(&self, alignment: NonZero<u8>) {
        //
        assert_eq!(alignment.get() & 3, 0, "Invalid alignment");
        self.data_alignment.store(
            self.data_alignment
                .load(std::sync::atomic::Ordering::Relaxed)
                .max(alignment.get()),
            std::sync::atomic::Ordering::Relaxed,
        );
    }

    /// Returns the configured data alignment.
    fn get_alignment(&self) -> NonZero<u8> {
        let Some(raw) = NonZero::new(
            self.data_alignment
                .load(std::sync::atomic::Ordering::Relaxed),
        ) else {
            unreachable!() // This is never smaller than usize
        };
        raw
    }

    /// Returns whether the fabric is connected.
    fn is_connected(&self) -> bool {
        // A zero in this field is illegal for a configured port.
        self.maximum_r2t.load(std::sync::atomic::Ordering::Relaxed) != 0
    }

    /// Attempts to bringup the connection and bringup the port configuration.
    ///
    /// Closes the connection on failure and returns an error.
    #[instrument(skip(self))]
    async fn fabric_connect(&self) -> anyhow::Result<()> {
        let mut ic_buffer = [0u8; pdu::IC_REQ_LEN];

        let _ = into_nc(self.stream.lock().await.as_ref())?.readable().await;

        match into_nc(self.stream.lock().await.as_mut())?
            .try_read_vectored(&mut [IoSliceMut::new(&mut ic_buffer)])
        {
            Ok(pdu::IC_REQ_LEN) => {
                debug!("Got PDU {:?}", ic_buffer);

                let Ok((pdu, _)): Result<(&pdu::PacketDataUnit, _), _> =
                    zerocopy::TryFromBytes::try_ref_from_prefix(ic_buffer.as_ref())
                else {
                    error!("Failed to cast PDU: Likely unknown PDU type field");
                    Err(ShutdownPackage::FabricError(
                        BigErrorStatus::InvalidPduHeaderField(0),
                        Box::from(ic_buffer),
                    ))?
                };

                match pdu.get_header() {
                    Ok(Header::IcReq(req)) => {
                        let (hdgst, ddgst) = req.get_digest();
                        let pfv = req.pdu_format_version;
                        if pfv > pdu::PDU_FORMAT_VERSION {
                            error!("Unknown PDU format version {pfv}");
                            Err(ShutdownPackage::FabricError(
                                BigErrorStatus::InvalidPduHeaderField(offset_of!(
                                    pdu::IcResp,
                                    pdu_format_version
                                )
                                    as u32),
                                Box::from(ic_buffer),
                            ))?
                        }

                        trace!("PDU version {pfv}",);
                        trace!("Header digest set to {}", hdgst);
                        self.header_digest_enable
                            .fetch_or(hdgst, std::sync::atomic::Ordering::Relaxed);
                        trace!("Data digest set to {}", ddgst);
                        self.data_digest_enable
                            .fetch_or(ddgst, std::sync::atomic::Ordering::Relaxed);

                        self.set_r2t(req.get_max_r2t());
                        let r2t = self.get_r2t();
                        trace!("R2T set to {}", r2t);

                        match req.get_alignment() {
                            Ok(v) => self.change_alignment(v),
                            Err(e) => Err(ShutdownPackage::FabricError(e, Box::from(ic_buffer)))?,
                        };

                        let digest = (
                            self.header_digest_enable
                                .load(std::sync::atomic::Ordering::Relaxed),
                            self.data_digest_enable
                                .load(std::sync::atomic::Ordering::Relaxed),
                        );
                        let mut response = pdu::IcResp::new(
                            digest,
                            req.pdu_format_version.min(pdu::PDU_FORMAT_VERSION),
                            self.get_alignment(),
                            StagedData::DATA_REQUEST_LEN,
                        );

                        self.send_pdu(&mut response, &[]).await?;
                        Ok(())
                    }
                    Ok(header) => Err(ShutdownPackage::FabricError(
                        BigErrorStatus::PduSequenceError,
                        Box::from(header.header_as_bytes()),
                    ))?,
                    Err(e) => {
                        error!("IcReq is invalid");
                        Err(ShutdownPackage::FabricError(e, Box::from(ic_buffer)))?
                    }
                }
            }
            Ok(_) => Err(ShutdownPackage::FabricError(
                BigErrorStatus::InvalidPduHeaderField(0),
                Box::from(ic_buffer),
            ))?,
            Err(e) => {
                error!("Failed to read from port {e:?}");
                Err(ShutdownPackage::JustShutdown)?
            }
        }
    }

    async fn send_pdu<'a, H: PduHeader>(
        &self,
        header: &mut H,
        data: &'a [u8],
    ) -> anyhow::Result<()> {
        let mut lead_len = header.header().header_len;
        if self
            .header_digest_enable
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            lead_len += 4;
        };
        let pad_size = lead_len.next_multiple_of(self.get_alignment().get()) - lead_len;
        let pad = vec![0u8; pad_size as usize];

        self.send_data(&mut [
            IoSlice::new(header.as_bytes()),
            IoSlice::new(&*pad),
            IoSlice::new(data),
        ])
        .await?;
        Ok(())
    }

    async fn send_data<'a>(&self, mut data: &'a mut [IoSlice<'a>]) -> std::io::Result<()> {
        let sink = self.sink.clone();
        let mut sink = sink.lock().await;
        let sink = into_nc(sink.as_mut())?;
        while !data.is_empty() {
            let count = sink.write_vectored(data).await?;
            IoSlice::advance_slices(&mut data, count);
        }
        Ok(())
    }

    async fn send_error(&self, error: BigErrorStatus, err_pdu: &[u8]) -> anyhow::Result<()> {
        let (mut term_req, err_pdu) = error.into_term_request_with_bytes(err_pdu);
        self.send_pdu(&mut term_req, err_pdu).await?;
        Ok(())
    }

    /// Requests data from the host,
    /// until either all outstanding data has been requested or the MAXT2T is reached.
    async fn request_transfer(&self) -> anyhow::Result<()> {
        while let Some(mut pdu) = self.try_request_transfer().await {
            self.send_pdu(&mut pdu, &[]).await?;
        }
        Ok(())
    }

    async fn try_request_transfer(&self) -> Option<ReadyToTransfer> {
        let mut hopper = self.data.lock().await;
        hopper.request_data()
    }

    async fn send_cqe(&self, completion: [u8; 16]) -> std::io::Result<()> {
        let hdgst = self
            .header_digest_enable
            .load(std::sync::atomic::Ordering::Relaxed);
        let pdu = pdu::CapsuleResp::new(hdgst, completion);
        let digest = if hdgst {
            &crc_fast::crc32_iscsi(&pdu.as_bytes()).to_le_bytes()[..]
        } else {
            &[]
        };

        let mut buffer = iovec!(pdu.as_bytes(), digest);
        self.send_data(&mut buffer).await
    }

    #[instrument(level = "debug", skip(self, data), fields(ip = %self.address))]
    async fn send_command_data(
        &self,
        cid: u16,
        success: bool,
        data: &Vec<Box<[u8]>>,
    ) -> anyhow::Result<()> {
        let digest_enable = (
            self.header_digest_enable
                .load(std::sync::atomic::Ordering::Relaxed),
            self.data_digest_enable
                .load(std::sync::atomic::Ordering::Relaxed),
        );
        let mut pdu_header = pdu::C2HData::new(
            cid,
            digest_enable,
            self.data_alignment
                .load(std::sync::atomic::Ordering::Relaxed),
        );
        trace!("HDGST: {} - DDGST {}", digest_enable.0, digest_enable.1);

        let xfer_bytes: usize = data.iter().map(|b| b.len()).sum();
        trace!("Sending {xfer_bytes:#x}:({xfer_bytes}) bytes");
        let mut bytes_sent = 0;

        const HEADER_VEC_INDEX: usize = 0;
        const HEADER_DIGEST_VEC_INDEX: usize = 1;
        const PAD_VEC_INDEX: usize = 2;
        let pad = [0; 256]; // fixme: Make this static?

        while xfer_bytes - bytes_sent > 0 {
            debug!("Starting PDU build for offset {bytes_sent:#x}:({bytes_sent})");
            let mut xfer = tinyvec::ArrayVec::from_array_len([DIoSlice::new(&[]); 16], 3);
            let mut count = 0;

            for block in data {
                if xfer.len() == xfer.capacity() - 1 {
                    debug!("PDU Vec full");
                    break;
                }
                count += block.len();
                xfer.push(DIoSlice::new(&block));
            }
            debug!("Sending {count:#x}:({count}) bytes");
            let pad_size = pdu_header.header().data_offset - pdu_header.header().header_len;
            trace!("Padding: {pad_size}");

            pdu_header.set_payload(bytes_sent as u32, count as u32);
            bytes_sent += count;
            if xfer_bytes == bytes_sent {
                debug!("Last PDU");
                pdu_header.last_pdu(success);
            }

            let hdgst = if digest_enable.0 {
                &crc_fast::crc32_iscsi(pdu_header.as_bytes()).to_le_bytes()[..]
            } else {
                &[]
            };

            let ddgst = if digest_enable.1 {
                let mut dgst = crc_fast::Digest::new(crc_fast::CrcAlgorithm::Crc32Iscsi);
                for i in xfer.iter().skip(3) {
                    dgst.update(i.as_ref());
                }
                &(dgst.finalize() as u32).to_le_bytes()[..]
            } else {
                &[]
            };

            xfer[HEADER_VEC_INDEX] = DIoSlice::new(pdu_header.as_bytes());
            xfer[HEADER_DIGEST_VEC_INDEX] = DIoSlice::new(&hdgst);
            xfer[PAD_VEC_INDEX] = DIoSlice::new(&pad[..pad_size as usize]);
            xfer.push(DIoSlice::new(ddgst));

            let slice = DIoSlice::slice_std(xfer.as_mut());
            self.send_data(slice).await?
        }

        Ok(())
    }
}

fn into_nc<T>(v: Option<T>) -> Result<T, std::io::Error> {
    match v {
        Some(v) => Ok(v),
        None => Err(<std::io::Error as From<std::io::ErrorKind>>::from(
            std::io::ErrorKind::NotConnected,
        )),
    }
}

impl Port for TcpPort {
    fn receive(&self) -> BoxFuture<'_, anyhow::Result<Message>> {
        let span = span!(
            tracing::Level::TRACE,
            "TcpPort::receive",
            port = %self.address
        );
        async {
            if !self.is_connected() {
                match self.fabric_connect().await {
                    Ok(()) => trace!("Fabric connected successfully"),
                    Err(e) if e.is::<ShutdownPackage>() => {
                        let Ok(t) = e.downcast::<ShutdownPackage>() else {
                            unreachable!()
                        };
                        return Ok(Message::FabricError(FabricError::Shutdown(Box::new(t))));
                    }
                    _ => panic!("Unexpected error when connecting port"),
                }
            }

            loop {
                self.request_transfer().await?;
                let mut port = self.stream.lock().await;
                let mut pdu = PduReceiver::receive(into_nc(port.as_mut())?).await?;
                let (hdgst, ddgst) = pdu.get_digest();

                // Check header digest
                match (
                    self.header_digest_enable
                        .load(std::sync::atomic::Ordering::Relaxed),
                    hdgst,
                ) {
                    (true, Some(gst)) => {
                        let crc = crc_fast::crc32_iscsi(&pdu.header);
                        if crc != u32::from_le_bytes(gst) {
                            Err(ShutdownPackage::FabricError(
                                BigErrorStatus::HeaderDigestError(u32::from_le_bytes(gst)),
                                pdu.err_get_header(),
                            ))?
                        }
                    }
                    (false, None) => {}
                    _ => {
                        return Ok(Message::FabricError(FabricError::Shutdown(Box::new(
                            ShutdownPackage::FabricError(
                                BigErrorStatus::InvalidPduHeaderField(offset_of!(
                                    CommonHeader,
                                    flags
                                )
                                    as u32),
                                pdu.err_get_header(),
                            ),
                        ))));
                    }
                }
                match (
                    self.data_digest_enable
                        .load(std::sync::atomic::Ordering::Relaxed),
                    ddgst,
                ) {
                    (true, Some(gst)) => {
                        let crc = crc_fast::crc32_iscsi(&pdu.header);
                        if crc != u32::from_le_bytes(gst) {
                            const DATA_PDU_CID_POS: std::ops::Range<usize> =
                                offset_of!(pdu::C2HData, command_capsule_id)
                                    ..offset_of!(pdu::C2HData, command_capsule_id) + 2;

                            return Ok(Message::FabricError(FabricError::DataError(
                                u16::from_le_bytes(
                                    (&pdu.header[DATA_PDU_CID_POS]).try_into().unwrap(),
                                ),
                            )));
                        }
                    }
                    (false, None) => {}
                    _ => {
                        return Ok(Message::FabricError(FabricError::Shutdown(Box::new(
                            ShutdownPackage::FabricError(
                                BigErrorStatus::InvalidPduHeaderField(offset_of!(
                                    CommonHeader,
                                    flags
                                )
                                    as u32),
                                pdu.err_get_header(),
                            ),
                        ))));
                    }
                }

                match pdu.header() {
                    Ok(Header::H2cTermReq(term_req)) => {
                        let err = term_req.get_error();
                        error!("Received H2CTermReq: {err:?}");
                        return Ok(Message::FabricError(FabricError::Shutdown(Box::new(
                            ShutdownPackage::JustShutdown,
                        ))));
                    }
                    Ok(Header::H2cCommand(command)) => {
                        return Ok(Message::Capsule {
                            command: command.command_capsule_sqe,
                            command_data: core::mem::take(&mut pdu.data),
                        });
                    }
                    Ok(Header::H2CData(_)) => match self.data.lock().await.receive(&mut pdu) {
                        Ok(Some(message)) => {
                            return Ok(message);
                        }
                        Ok(None) => continue, // Take no action, wait for more data/context
                        Err(e) => {
                            return Ok(Message::FabricError(FabricError::Shutdown(Box::new(
                                ShutdownPackage::FabricError(e, pdu.err_get_header()),
                            ))));
                        }
                    },

                    Err(e) => {
                        let Ok((common, _)): Result<(&CommonHeader, _), _> =
                            zerocopy::TryFromBytes::try_ref_from_prefix(&pdu.header)
                        else {
                            unreachable!() // PduReceiver will only ever contain valid CommonHeader's
                        };
                        let header_data =
                            &pdu.header[..(common.header_len as usize).min(pdu::IC_REQ_LEN)];
                        error!("Failed to parse PDU header {:?}", common);
                        error!("{:?}", header_data);

                        return Ok(Message::FabricError(FabricError::Shutdown(Box::new(
                            ShutdownPackage::FabricError(e, pdu.err_get_header()),
                        ))));
                    }

                    Ok(Header::KdReq(_)) | _ => {
                        return Ok(Message::FabricError(FabricError::Shutdown(Box::new(
                            ShutdownPackage::FabricError(
                                BigErrorStatus::PduSequenceError,
                                pdu.err_get_header(),
                            ),
                        ))));
                    }
                };
            }
        }
        .instrument(span)
        .boxed()
    }

    fn send(&self, message: Response) -> BoxFuture<'_, Result<(), Response>> {
        async move {
            match message {
                Response::Capsule { completion, data } => {
                    let Ok(cid_arr) = completion[12..=13].try_into() else {
                        unreachable!()
                    };
                    let cid = u16::from_le_bytes(cid_arr);
                    match self.send_command_data(cid, false, &data).await {
                        Ok(()) => {}
                        Err(e) => {
                            warn!("Failed to send SQE data: {e:?}");
                            return Err(Response::Capsule { completion, data });
                        }
                    }
                    // If `send_command_data()` is called with `success == true` then send_cqe must not be called.
                    match self.send_cqe(completion).await {
                        Ok(()) => {}
                        Err(e) => {
                            warn!("Failed to send SQE data: {e:?}");
                            return Err(Response::Capsule { completion, data });
                        }
                    }
                    Ok(())
                }
            }
        }
        .boxed()
    }

    fn receive_data(&self, command: u16, sgl: crate::sgl::SglDescriptorRaw) -> anyhow::Result<()> {
        const NON_CAPSULE_DATA: u8 = 0xa;
        const IN_CAPSULE_DATA: u8 = 0x1;

        if sgl.len() == 0 {
            bail!("SGL requests 0 bytes")
        }

        match sgl.tag().sub_typ() {
            NON_CAPSULE_DATA => {}
            IN_CAPSULE_DATA => debug!("{command:#x} has, in capsule data, ignoring"),

            // fixme: This is a real error that should be properly handled.
            st => bail!("Invalid SGL tag {st:#x}"),
        }

        match self.data.try_lock() {
            Ok(mut data) => data.allocate(command, sgl.len()),
            Err(_) => {
                warn!("Blocking on mutex");
                self.data.blocking_lock().allocate(command, sgl.len())
            }
        };
        Ok(())
    }

    fn disconnect(&'_ mut self, error: Box<super::PortError>) -> BoxFuture<'_, ()> {
        async move {
            let data = self.data.get_mut();
            data.staged.clear();
            data.staged.shrink_to_fit();
            data.map.clear();

            let p = error.downcast_ref::<ShutdownPackage>().unwrap();

            match p {
                ShutdownPackage::FabricError(error, pdu) => {
                    match self.send_error(*error, pdu).await {
                        Ok(()) => {}
                        Err(e) => {
                            warn!("Failed to send C2HTermReq: {e:?}");
                            return;
                        }
                    };
                    let mut bucket = [0u8; 128];
                    let mut port = self.stream.lock().await;
                    let Some(port_ref) = port.as_mut() else {
                        return;
                    };

                    let rc = tokio::time::timeout(std::time::Duration::from_secs(30), async {
                        loop {
                            match port_ref.read(&mut bucket).await {
                                Ok(0) => break,
                                Ok(_) => {
                                    trace!("Port not closed, retrying");
                                    continue;
                                }
                                Err(e) => {
                                    warn!("Got {e:?} while attempting to shut down port");
                                    break;
                                }
                            }
                        }
                    })
                    .await;

                    if rc.is_err() {
                        warn!("Host failed to terminate connection, disconnecting anyway");
                    }

                    port.take();
                    self.sink.lock().await.take();
                }
                ShutdownPackage::JustShutdown => {
                    self.sink.lock().await.take();
                    self.stream.lock().await.take();
                }
            }
        }
        .boxed()
    }

    fn port_info(&self) -> PortInformation {
        PortInformation {
            transport: TCP_NAME,
            traddr: self.address.ip().to_string(),
            trsvcid: self.address.port().to_string(),
        }
    }
}

#[repr(transparent)]
#[derive(Copy, Clone)]
struct DIoSlice<'a>(IoSlice<'a>);

impl<'a> DIoSlice<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self(IoSlice::new(data))
    }

    fn slice_std(this: &mut [Self]) -> &mut [IoSlice<'a>] {
        // SAFETY: `Self` is a transparent `IoSlice`
        unsafe { core::mem::transmute(this) }
    }
}

impl AsRef<[u8]> for DIoSlice<'_> {
    fn as_ref(&self) -> &[u8] {
        self.0.as_ref()
    }
}

impl Default for DIoSlice<'_> {
    fn default() -> Self {
        Self(IoSlice::new(&[]))
    }
}

#[derive(Deserialize, Debug)]
struct TcpFabricConfig {
    ip: IpAddr,
    port: Vec<u16>,
}

struct PduReceiver {
    /// Contains the PDU header.
    header: [u8; pdu::IC_REQ_LEN],
    header_digest: [u8; 4],
    data: Box<[u8]>,
    data_digest: [u8; 4],
}

impl PduReceiver {
    const fn new_uninit() -> std::mem::MaybeUninit<Self> {
        std::mem::MaybeUninit::uninit()
    }

    /// Receive a single PDU from `stream`
    #[inline(always)]
    #[instrument(skip_all, name = "PduReceiver::receive")]
    async fn receive(stream: &mut OwnedReadHalf) -> anyhow::Result<Self> {
        let mut this = Self::new_uninit();
        let ptr = this.as_mut_ptr();
        let header_buffer = unsafe { &mut (*ptr).header };

        let init_read_size = size_of::<CommonHeader>();
        // We use read_exact here because the data is fucking useless until we have at-least a full header
        stream
            .read_exact(&mut header_buffer[..init_read_size])
            .await?;
        let ptr = this.as_mut_ptr();

        // Split buffer so we can keep the common header and write to the rest of it.
        let (common, tail) = header_buffer.split_at_mut(init_read_size);
        let header: &CommonHeader =
            zerocopy::TryFromBytes::try_ref_from_bytes(&common[0..init_read_size]).inspect_err(
                |e| error!("Failed to get common header for PDU {e:?}; Did I miss some babble?"),
            )?;
        trace!("PDU common header {:?}", header);

        let (hdgst, ddgst) = header.pdu_type.digest(&header.flags);
        trace!("HDGST: {hdgst}, DDGST: {ddgst}");

        let header_size = match header.pdu_type {
            PDUType::IcReq => pdu::IC_REQ_LEN,
            PDUType::IcResp => pdu::IC_RESP_LEN,
            PDUType::H2CTermReq => pdu::H2C_TERM_REQ_LEN,
            PDUType::C2HTermReq => pdu::C2H_TERM_REQ_LEN,
            PDUType::CapsuleCmd => pdu::CAPSULE_CMD_LEN,
            PDUType::CapsuleResp => pdu::CAPSULE_RESP_LEN,
            PDUType::H2CData => pdu::H2C_DATA_LEN,
            PDUType::C2HData => pdu::C2H_DATA_LEN,
            PDUType::R2T => pdu::R2T_LEN,
            PDUType::KDReq => pdu::KD_REQ_LEN,
            PDUType::KDResp => pdu::KD_RESP_LEN,
        };

        let header_tail = &mut tail[..header_size - init_read_size];
        trace!("Header tail size {}", header_size - init_read_size);
        let hdgst_buff = if hdgst {
            unsafe { &mut (&mut (*ptr).header_digest)[..] }
        } else {
            &mut []
        };

        let mut dump = [0u8; 128];
        let pad_len = if header.data_length() > 0 {
            (header.header_len as usize + (hdgst as usize * 4)) - header.data_offset as usize
        } else {
            0
        };

        trace!("Pading length {}", pad_len);
        let pad = &mut dump[..pad_len];

        // Determine the exact size of the data and allocate an exact sized Vec to store it.
        let data_len = header.data_length();
        trace!("Data length {data_len}");
        let mut data = Vec::with_capacity(data_len);
        // SAFETY: This is safe, the capacity is always set to `data_len`
        unsafe { data.set_len(data_len) };
        let mut data = data.into_boxed_slice();

        let ddgst_buff = if ddgst {
            unsafe { &mut (&mut (*ptr).header_digest)[..] }
        } else {
            &mut []
        };

        debug_assert_eq!(
            header.pdu_length as usize,
            header_size + (hdgst as usize * 4) + pad_len + data_len + (hdgst as usize * 4),
            "Bad PDU geometry"
        );
        let vector = &mut super::iovec![mut: header_tail, hdgst_buff, pad, &mut data, ddgst_buff];
        let mut vs = vector.as_mut_slice();

        while !vs.is_empty() {
            stream.readable().await?;
            match stream.try_read_vectored(vs) {
                Ok(len) => {
                    IoSliceMut::advance_slices(&mut vs, len);
                    trace!("Read {len} bytes");
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    trace!("Unable to read whole PDU: relaxing")
                }
                Err(e) => return Err(e)?,
            };
        }
        let ptr = this.as_mut_ptr();
        trace!("data len: {:#x}", data.len());

        unsafe { (&raw mut (*ptr).data).write(data) };
        // SAFETY: All fields have either been initialized or are otherwise valid or disabled.
        Ok(unsafe { this.assume_init() })
    }

    /// Returns the digest fields (if they are present) as `(hdgst,ddgst)`.
    ///
    /// Note: If a digest is present when it is not enabled by the fabric then the fabric should
    /// return [BigErrorStatus::InvalidPduHeaderField] indicating the `CommonHeader.flags` field.
    fn get_digest(&self) -> (Option<[u8; 4]>, Option<[u8; 4]>) {
        let Ok((header, _)): Result<(&CommonHeader, _), _> =
            zerocopy::TryFromBytes::try_ref_from_prefix(&self.header)
        else {
            panic!("Invalid PDU header");
        };

        let (hdgst, ddgst) = header.pdu_type.digest(&header.flags);
        (
            hdgst.then(|| self.header_digest),
            ddgst.then(|| self.data_digest),
        )
    }

    /// Returns the data header from the PDU
    fn header(&self) -> Result<Header<'_>, BigErrorStatus> {
        let Ok((raw_pdu, _)): Result<(&pdu::PacketDataUnit, _), _> =
            zerocopy::TryFromBytes::try_ref_from_prefix(&self.header)
        else {
            // Note: This is the only field that can currently cause this to fail.
            return Err(BigErrorStatus::InvalidPduHeaderField(
                offset_of!(CommonHeader, pdu_type) as u32,
            ));
        };
        raw_pdu.get_header()
    }

    fn err_get_header(&self) -> Box<[u8]> {
        let len = (self.header[2] as usize).max(self.header.len());
        Box::from(&self.header[..len])
    }
}

struct DataHopper {
    arbiter: usize,
    /// Maps a command ID to an index.
    map: BTreeMap<u16, usize>,
    staged: Vec<StagedData>,
    max_r2t: u32,
}

#[derive(Debug, Copy, Clone, Ord, PartialOrd, Eq, PartialEq)]
struct TransferTag(u16);

impl DataHopper {
    const fn new() -> Self {
        Self {
            arbiter: 0,
            map: BTreeMap::new(),
            staged: Vec::new(),
            max_r2t: 0,
        }
    }

    fn set_max_r2t(&mut self, max_r2t: NonZeroU32) {
        assert_eq!(self.max_r2t, 0, "R2T already set");
        self.max_r2t = max_r2t.get();
    }

    /// Fetches a [ReadyToTransfer] from one of the internal [StagedData]'s chosen using fair arbitration.
    fn request_data(&mut self) -> Option<ReadyToTransfer> {
        let mut current = self.arbiter;

        let mut iter = LoopedIter::new(&mut self.staged, self.arbiter.checked_sub(1).unwrap_or(0));
        while let Some(staged) = iter.next() {
            if !staged.is_unused() {
                let Some(rc) = staged.new_request(self.max_r2t) else {
                    continue;
                };

                self.arbiter = current;
                return Some(rc);
            } else {
                current += 1;
            }
        }
        None
    }

    /// Allocates an entry for staging data.
    fn allocate(&mut self, cid: u16, data_len: u32) -> TransferTag {
        trace!("Allocated Non-capsule data entry for {cid:#x} len: {data_len:#x}");
        match self
            .staged
            .iter_mut()
            .enumerate()
            .find(|(_, s)| s.is_unused())
        {
            Some((i, _)) => {
                self.staged[i].reset(cid, data_len);
                TransferTag(i as u16)
            }
            None => {
                if self.staged.len() < u16::MAX as usize {
                    self.staged.push(StagedData::new(
                        TransferTag(self.staged.len() as u16),
                        cid,
                        data_len,
                    ));
                    TransferTag((self.staged.len() - 1) as u16) // -1 gives us the index
                } else {
                    // This should not be possible. We are only allowed 0xfffe outstanding commands.
                    panic!("Ran out of data staging tags");
                }
            }
        }
    }

    /// Handles receiving a [pdu::H2CData] PDU.
    /// This will determine which command the data belongs to, checks and performs sanity checks.
    /// On success this *may* return a message indicating, that data has been fully received.
    ///
    /// This **will** task the PDU data.
    #[instrument(skip_all, level = "trace")]
    fn receive(&mut self, pdu: &mut PduReceiver) -> Result<Option<Message>, BigErrorStatus> {
        let Ok((header, _)): Result<(pdu::H2CData, _), _> =
            zerocopy::TryFromBytes::try_read_from_prefix(&pdu.header)
        else {
            panic!(
                "Unsanitized PDU given to {}::receive()",
                core::any::type_name::<Self>()
            );
        };

        {
            let cid = header.command_capsule_id;
            let len = header.data_length;
            let pos = header.data_offset;
            trace!(
                "Received data for CID: {cid:#x} with bytes {}..{}",
                pos,
                pos + len
            );
        }

        let staged = &mut self.staged[header.transfer_tag as usize];
        let rc = staged.recv(pdu, &header);
        if rc.is_ok() {
            // This cant fail, we also don't care about the result.
            let _ = self.map.remove(&staged.command);
        };
        rc
    }
}

struct LoopedIter<'a, T> {
    v: &'a mut [T],
    start: usize,
    index: usize,
}

impl<'a, T> LoopedIter<'a, T> {
    fn new(v: &'a mut [T], pos: usize) -> Self {
        Self {
            v,
            start: pos,
            index: pos,
        }
    }

    fn next(&mut self) -> Option<&mut T> {
        let real_pos = self.index.checked_rem(self.v.len()).unwrap_or(0);
        // If the mod index == the start point, and the index snd start are not equal
        if (real_pos == self.start) && (self.index != self.start) {
            return None;
        }
        let rc = self.v.get_mut(real_pos)?;
        self.index = self.index.wrapping_add(1);
        Some(rc)
    }
}

struct StagedData {
    command: u16,
    tag: TransferTag,
    total_len: u32,

    poisoned: Option<FabricError>,
    outstanding: u32,
    requested: u32,
    received_len: u32,
    data: Vec<Box<[u8]>>,
}

impl StagedData {
    // 32K, this would be set to 64K but the max size is 64K-1 which causes
    // annoying alignment issues, so halve it to 32K.
    // This must be aligned to 4 as per NVMe/TCP spec, there should never be any internal requirements.
    const DATA_REQUEST_LEN: u32 = 0x8000;

    /// When `StagedData::command` is set to this value then the `StagedData` object is unused.
    const UNUSED_COMMAND: u16 = 0xffff;

    const fn new(tag: TransferTag, cid: u16, data_len: u32) -> Self {
        Self {
            command: cid,
            tag,
            total_len: data_len,
            poisoned: None,
            outstanding: 0,
            requested: 0,
            received_len: 0,
            data: vec![],
        }
    }

    const fn is_unused(&self) -> bool {
        self.command == Self::UNUSED_COMMAND
    }

    fn reset(&mut self, cid: u16, data_len: u32) {
        debug_assert!(self.is_unused());
        let tag = self.tag;
        *self = Self::new(tag, cid, data_len)
    }

    /// Create a [ReadyToTransfer] PDU to be submitted to the controller and readies `self` to receive data.
    ///
    /// All Requests are [Self::DATA_REQUEST_LEN] unless truncated to the actual data length.
    #[must_use]
    #[instrument(skip(self), level = "trace")]
    fn new_request(&mut self, max_r2t: u32) -> Option<ReadyToTransfer> {
        assert!(max_r2t > 0);
        trace!("Generating new R2T");
        trace!("CID: {} - {:?}", self.command, self.tag);
        trace!("Total len: {}", self.total_len);
        trace!(
            "Received {} of {} requested",
            self.received_len, self.requested
        );

        if self.requested == self.total_len {
            trace!("Failed: All data requested");
            return None;
        } else if self.outstanding >= max_r2t {
            trace!("All R2T sent - {} of {max_r2t}", self.outstanding);
            return None;
        }

        let new_rq_len = (self.requested + Self::DATA_REQUEST_LEN).min(self.total_len);
        let request_size = new_rq_len - self.requested;
        trace!(
            "Command {:#x}: requesting {request_size:#x} bytes at {:#x}",
            self.command, self.requested
        );

        let rc = ReadyToTransfer::new(self.tag, self.command, self.requested, request_size);
        self.outstanding += 1;
        self.requested = new_rq_len;
        Some(rc)
    }

    #[instrument(skip_all, fields(self.command = %self.command), level = "trace")]
    fn recv(
        &mut self,
        pdu: &mut PduReceiver,
        header: &pdu::H2CData,
    ) -> Result<Option<Message>, BigErrorStatus> {
        {
            let d_o = header.data_offset;
            let d_l = header.data_length;
            trace!("Received data: offset {d_o:#x}, len {d_l:#x}");
        }

        // Ensure command/ttag fields are correct
        if self.command != header.command_capsule_id {
            let cmd = header.command_capsule_id;
            error!(
                "Received data with invalid header data: requested command {cmd:#x} with tag {:#x}",
                self.tag.0
            );

            return Err(BigErrorStatus::InvalidPduHeaderField(
                offset_of!(pdu::H2CData, transfer_tag) as u32,
            ));
        }

        // Ensure that IS_LAST is correct
        let should_be_last = {
            let is_full_request = (self.received_len as usize + pdu.data.len())
                % Self::DATA_REQUEST_LEN as usize
                == 0;
            let is_truncated_request =
                (self.received_len as usize + pdu.data.len()) == self.total_len as usize;
            is_truncated_request | is_full_request
        };
        trace!(
            "should_be_last: {} LAST_PDU: {}",
            should_be_last, should_be_last
        );
        if header.is_last() != should_be_last {
            error!("Incorrect LAST_PDU state. Was set to {}", header.is_last());
            return Err(BigErrorStatus::InvalidPduHeaderField(
                offset_of!(CommonHeader, flags) as u32,
            ));
        };
        if header.is_last() {
            self.outstanding -= 1;
        }

        let data_len = pdu.data.len();
        // Only push if not poisoned.
        if self.poisoned.is_some() {
            self.data.push(std::mem::take(&mut pdu.data));
        }
        self.received_len += data_len as u32;

        let data = std::mem::replace(&mut pdu.data, Vec::new().into_boxed_slice());
        self.data.push(data);

        match self.received_len.cmp(&self.total_len) {
            Ordering::Less => Ok(None),
            Ordering::Equal => {
                let command = std::mem::replace(&mut self.command, Self::UNUSED_COMMAND);

                if let Some(err) = self.poisoned.take() {
                    Ok(Some(Message::FabricError(err)))
                } else {
                    let data = std::mem::take(&mut self.data);
                    Ok(Some(Message::CommandData {
                        command_id: command,
                        data,
                    }))
                }
            }
            Ordering::Greater => {
                self.command = Self::UNUSED_COMMAND;
                // This is a fatal transport error so we never return this.
                self.data.clear();
                Err(BigErrorStatus::DataTransferOutOfRange)
            }
        }
    }
}

#[derive(Debug, Clone)]
enum ShutdownPackage {
    FabricError(BigErrorStatus, Box<[u8]>),
    JustShutdown,
}

impl Display for ShutdownPackage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", self)
    }
}

impl std::error::Error for ShutdownPackage {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;
    use std::time::Duration;
    use tokio::time::timeout;
    use zerocopy::try_transmute;

    macro_rules! timeout {
        ($ex:expr) => {
            timeout(Duration::from_secs(1), $ex).await.unwrap()
        };
    }

    /// Returns a configured [TcpPort] and [TcpStream] that is connected to it.
    async fn get_test_ports() -> (TcpPort, TcpStream) {
        let ctl_listen = TcpListener::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
            .await
            .unwrap();

        let host = TcpStream::connect(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            ctl_listen.local_addr().unwrap().port(),
        ))
        .await
        .unwrap();

        let t = ctl_listen.accept().await.unwrap();
        let (ctl_stream, ctl_sink) = t.0.into_split();

        let port = TcpPort {
            address: t.1,
            stream: tokio::sync::Mutex::new(Some(ctl_stream)),
            sink: Arc::new(tokio::sync::Mutex::new(Some(ctl_sink))),
            header_digest_enable: false.into(),
            data_digest_enable: false.into(),
            maximum_r2t: 1.into(),
            data_alignment: 4.into(),
            data: tokio::sync::Mutex::new(DataHopper::new()),
        };
        port.data
            .try_lock()
            .unwrap()
            .set_max_r2t(1u32.try_into().unwrap());

        (port, host)
    }

    /// Checks that the TCP manager *actually* spits out connected ports
    #[tokio::test]
    async fn come_alive() {
        let manager = TcpManager {
            ports: tokio::sync::RwLock::new(Vec::from([TcpListener::bind(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
            ))
            .await
            .unwrap()])),
        };

        let mut socket = TcpStream::connect(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            manager.ports.read().await[0].local_addr().unwrap().port(),
        ))
        .await
        .unwrap();
        socket
            .write(include_bytes!("../../tests/packets/tcp-pdu/icreq"))
            .await
            .unwrap();
        timeout!(manager.connect()).unwrap();
    }

    #[tokio::test]
    async fn rx_command() {
        let (port, mut host) = get_test_ports().await;

        host.write(include_bytes!("../../tests/packets/tcp-pdu/connect-full"))
            .await
            .unwrap();

        let Message::Capsule {
            command,
            command_data,
        } = timeout!(port.receive()).unwrap()
        else {
            panic!("Expected capsule")
        };

        assert_eq!(
            command[..],
            include_bytes!("../../tests/packets/tcp-pdu/message-cmd")[..]
        );
        assert_eq!(
            command_data[..],
            include_bytes!("../../tests/packets/tcp-pdu/message-data")[..]
        );
    }

    #[tokio::test]
    async fn rx_command_no_data() {
        let (port, mut host) = get_test_ports().await;

        host.write(include_bytes!(
            "../../tests/packets/tcp-pdu/command-no-data"
        ))
        .await
        .unwrap();
        let message = port.receive().await.unwrap();

        match message {
            Message::Capsule {
                command,
                command_data,
            } => {
                assert_eq!(
                    command,
                    *include_bytes!("../../tests/packets/tcp-pdu/command-noo-data-sqe")
                );
                assert!(command_data.is_empty());
            }
            _ => panic!("Expected capsule"),
        }
    }

    #[tokio::test]
    async fn tx_completion() {
        let (port, mut host) = get_test_ports().await;

        port.send(Response::Capsule {
            completion: [0; _],
            data: Vec::from([Vec::from(b"Hello, world!").into_boxed_slice()]),
        })
        .await
        .unwrap();

        let mut buffer = vec![0; 61];
        host.read(&mut buffer).await.unwrap();

        assert_eq!(
            buffer,
            &[
                7, 4, 24, 24, 37, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 13, 0, 0, 0, 0, 0, 0, 0, 72,
                101, 108, 108, 111, 44, 32, 119, 111, 114, 108, 100, 33, 5, 0, 24, 0, 24, 0, 0, 0,
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
            ]
        );
    }

    #[tokio::test]
    async fn request_data() {
        let (port, mut host) = get_test_ports().await;
        let sgl = crate::sgl::SglDescriptorRaw::new(0, 16, crate::sgl::DescriptorTag::new(5, 0xa));
        port.receive_data(8, sgl).unwrap();

        let mut v = vec![0u8; 128];

        tokio::spawn(async move { port.receive().await.unwrap() });
        tokio::time::timeout(Duration::from_millis(50), host.read(&mut v))
            .await
            .unwrap()
            .unwrap();

        v[0] = PDUType::R2T as u8;
    }

    #[test]
    fn looped_iter() {
        let mut n: [_; 32] = std::array::from_fn(|n| n);

        for i in 0..32 {
            let mut t = LoopedIter::new(&mut n, i);
            let mut bits = 0u32;
            while let Some(entry) = t.next() {
                let bit = 1 << *entry;
                assert_eq!(bits & bit, 0); // bit not set
                bits |= bit;
            }
            assert_eq!(bits, u32::MAX);
        }
    }

    #[test]
    fn looped_iter_size_zero() {
        let mut n: [u8; 0] = [];

        let mut t = LoopedIter::new(&mut n, 0);
        t.next().ok_or(()).unwrap_err();
    }

    #[tokio::test]
    async fn connect_fail_e_pdu_seq() {
        let ctl_listen = TcpListener::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
            .await
            .unwrap();

        let mut host = TcpStream::connect(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            ctl_listen.local_addr().unwrap().port(),
        ))
        .await
        .unwrap();

        let (stream, _) = ctl_listen.accept().await.unwrap();
        let port = TcpPort::new(ctl_listen.local_addr().unwrap(), stream);

        host.write(include_bytes!(
            "../../tests/packets/tcp-pdu/bad/icreq-bad-id"
        ))
        .await
        .unwrap();

        let e = port.fabric_connect().await.unwrap_err();
        let sh = e.downcast::<ShutdownPackage>().unwrap();
        match sh {
            ShutdownPackage::FabricError(BigErrorStatus::PduSequenceError, _) => {}
            _ => panic!("Expected PduSequenceError"),
        }
    }

    #[tokio::test]
    #[ignore]
    // Ignored because it takes 30 seconds
    async fn port_disconnect_with_host_timeout() {
        let (mut port, mut host) = get_test_ports().await;

        let fork = tokio::spawn(async move {
            let mut term_req_raw = [0u8; 24];
            host.read(&mut term_req_raw).await.unwrap();

            let t: pdu::C2HTermReq = zerocopy::try_transmute!(term_req_raw).unwrap();

            assert_eq!(t.get_error(), BigErrorStatus::InvalidPduHeaderField(0));
            let mut bad_pdu = [0u8; 128];
            host.read(&mut bad_pdu).await.unwrap(); // Don't check validity, it's not valid

            let mut bucket = [0u8; 1];
            match host.read(&mut bucket).await {
                Ok(1) => panic!("Port didnt close"),
                _ => {} // Might return err, might return EOF, both are valid
            }

            drop(host)
        });

        tokio::time::timeout(
            Duration::from_secs(35),
            port.disconnect(Box::new(ShutdownPackage::FabricError(
                BigErrorStatus::InvalidPduHeaderField(0),
                Box::from(*include_bytes!(
                    "../../tests/packets/tcp-pdu/bad/icreq-bad-id"
                )),
            ))),
        )
        .await
        .unwrap();

        fork.await.unwrap();
    }

    #[tokio::test]
    async fn port_disconnect() {
        let (mut port, mut host) = get_test_ports().await;

        let fork = tokio::spawn(async move {
            let mut term_req_raw = [0u8; 24];
            host.read(&mut term_req_raw).await.unwrap();

            let t: pdu::C2HTermReq = zerocopy::try_transmute!(term_req_raw).unwrap();

            assert_eq!(t.get_error(), BigErrorStatus::InvalidPduHeaderField(0));
            let mut bad_pdu = [0u8; 128];
            host.read(&mut bad_pdu).await.unwrap(); // Don't check validity, it's not valid
            drop(host)
        });

        tokio::time::timeout(
            Duration::from_secs(30),
            port.disconnect(Box::new(ShutdownPackage::FabricError(
                BigErrorStatus::InvalidPduHeaderField(0),
                Box::from(*include_bytes!(
                    "../../tests/packets/tcp-pdu/bad/icreq-bad-id"
                )),
            ))),
        )
        .await
        .unwrap();

        fork.await.unwrap();
    }

    #[tokio::test]
    async fn request_out_capsule_data_aligned() {
        const REQ_BYTES: usize = 0x8_000;

        let (port, mut host) = get_test_ports().await;
        let mut h2c_data_header: pdu::H2CData = try_transmute!(*include_bytes!(
            "../../tests/packets/tcp-pdu/h2c_data_header"
        ))
        .unwrap();

        let ctl_task = tokio::spawn(async move {
            port.receive_data(
                1,
                crate::sgl::SglDescriptorRaw::new(
                    0,
                    REQ_BYTES as u32,
                    crate::sgl::DescriptorTag::new(5, 0xa),
                ),
            )
            .unwrap();

            let mut v = Vec::new();
            match port.receive().await {
                Ok(Message::CommandData {
                    data,
                    command_id: 1,
                }) => {
                    for i in data {
                        v.extend_from_slice(&*i);
                    }
                }
                e => panic!("Unexpected message {:?}", e),
            }

            assert_eq!(v.len(), REQ_BYTES);
        });

        let mut r2t = [0u8; pdu::R2T_LEN];

        host.read(&mut r2t).await.unwrap();
        assert_eq!(r2t[0], PDUType::R2T as u8);

        h2c_data_header.data_offset = 0;
        h2c_data_header.data_length = REQ_BYTES as u32;

        host.write(h2c_data_header.as_bytes()).await.unwrap();
        let out_buff = vec![0u8; REQ_BYTES];
        host.write(&out_buff).await.unwrap();

        ctl_task.await.unwrap();
    }

    #[tokio::test]
    async fn request_out_capsule_data_large_aligned() {
        const REQ_BYTES: usize = 0x10_000;

        let (port, mut host) = get_test_ports().await;
        let mut h2c_data_header: pdu::H2CData = try_transmute!(*include_bytes!(
            "../../tests/packets/tcp-pdu/h2c_data_header"
        ))
        .unwrap();
        let mut r2t_expected: ReadyToTransfer = try_transmute!(*include_bytes!(
            "../../tests/packets/tcp-pdu/r2t_header_generic"
        ))
        .unwrap();

        let ctl_task = tokio::spawn(async move {
            port.receive_data(
                1,
                crate::sgl::SglDescriptorRaw::new(
                    0,
                    REQ_BYTES as u32,
                    crate::sgl::DescriptorTag::new(5, 0xa),
                ),
            )
            .unwrap();

            let mut v = Vec::new();
            match port.receive().await {
                Ok(Message::CommandData {
                    data,
                    command_id: 1,
                }) => {
                    for i in data {
                        v.extend_from_slice(&*i);
                    }
                }
                e => panic!("Unexpected message {:?}", e),
            }

            assert_eq!(v.len(), REQ_BYTES);
        });

        for pos in (0..(REQ_BYTES as u32)).step_by(StagedData::DATA_REQUEST_LEN as usize) {
            let mut v = vec![0u8; pdu::R2T_LEN];
            host.read(&mut v).await.unwrap();
            r2t_expected.data_offset = pos;
            r2t_expected.requested_data_len = REQ_BYTES as u32 / 2;
            assert_eq!(r2t_expected.as_bytes(), v.as_slice());

            h2c_data_header.data_offset = pos;
            h2c_data_header.data_length = REQ_BYTES as u32 / 2;

            host.write(h2c_data_header.as_bytes()).await.unwrap();
            let out_buff = vec![0u8; REQ_BYTES / 2];
            host.write(&out_buff).await.unwrap();
        }

        ctl_task.await.unwrap();
    }

    #[tokio::test]
    async fn request_out_capsule_data_large_aligned_many() {
        const REQ_BYTES: usize = 0x10_000;
        const TRIES: usize = 512;

        let (port, mut host) = get_test_ports().await;
        let mut h2c_data_header: pdu::H2CData = try_transmute!(*include_bytes!(
            "../../tests/packets/tcp-pdu/h2c_data_header"
        ))
        .unwrap();

        let ctl_task = tokio::spawn(async move {
            for _ in 0..TRIES {
                port.receive_data(
                    1,
                    crate::sgl::SglDescriptorRaw::new(
                        0,
                        REQ_BYTES as u32,
                        crate::sgl::DescriptorTag::new(5, 0xa),
                    ),
                )
                .unwrap();

                let mut v = Vec::new();
                match timeout!(port.receive()) {
                    Ok(Message::CommandData {
                        data,
                        command_id: 1,
                    }) => {
                        for i in data {
                            v.extend_from_slice(&*i);
                        }
                    }
                    Ok(m) => panic!("Unexpected message {m:?}"),
                    Err(e) => panic!("Unexpected message {:?}", e.backtrace()),
                }

                assert_eq!(v.len(), REQ_BYTES);
            }
        });

        for _ in 0..TRIES {
            for pos in (0..(REQ_BYTES as u32)).step_by(StagedData::DATA_REQUEST_LEN as usize) {
                let mut v = vec![0u8; pdu::R2T_LEN];
                host.read(&mut v).await.unwrap();
                assert_eq!(v[0], PDUType::R2T as u8);
                let r2t: &ReadyToTransfer =
                    zerocopy::TryFromBytes::try_ref_from_bytes(v.as_slice()).unwrap();

                h2c_data_header.transfer_tag = r2t.transfer_tag;
                h2c_data_header.data_offset = pos;
                h2c_data_header.data_length = REQ_BYTES as u32 / 2;

                timeout!(host.write(h2c_data_header.as_bytes())).unwrap();
                let out_buff = vec![0u8; REQ_BYTES / 2];
                timeout!(host.write(&out_buff)).unwrap();
            }
        }

        ctl_task.await.unwrap();
    }

    #[tokio::test]
    async fn request_out_capsule_data_aligned_host_split() {
        const REQ_BYTES: usize = 0x8_000;
        const SPLIT: usize = 2;

        let (port, mut host) = get_test_ports().await;
        let mut h2c_data_header: pdu::H2CData = try_transmute!(*include_bytes!(
            "../../tests/packets/tcp-pdu/h2c_data_header"
        ))
        .unwrap();

        let ctl_task = tokio::spawn(async move {
            port.receive_data(
                1,
                crate::sgl::SglDescriptorRaw::new(
                    0,
                    REQ_BYTES as u32,
                    crate::sgl::DescriptorTag::new(5, 0xa),
                ),
            )
            .unwrap();

            let mut v = Vec::new();
            match port.receive().await {
                Ok(Message::CommandData {
                    data,
                    command_id: 1,
                }) => {
                    for i in data {
                        v.extend_from_slice(&*i);
                    }
                }
                e => panic!("Unexpected message {:?}", e),
            }

            assert_eq!(v.len(), REQ_BYTES);
        });

        let mut r2t = [0u8; pdu::R2T_LEN];
        timeout!(host.read(&mut r2t)).unwrap();
        let r2t: &ReadyToTransfer = zerocopy::TryFromBytes::try_ref_from_bytes(&r2t).unwrap();
        let v = vec![0u8; REQ_BYTES / SPLIT];
        for i in (0..REQ_BYTES).step_by(REQ_BYTES / SPLIT) {
            h2c_data_header.command_capsule_id = 1;
            h2c_data_header.transfer_tag = r2t.transfer_tag;
            h2c_data_header.data_offset = i as u32;
            h2c_data_header.data_length = (REQ_BYTES / SPLIT) as u32;

            host.write(h2c_data_header.as_bytes()).await.unwrap();
            host.write(v.as_slice()).await.unwrap();
        }

        ctl_task.await.unwrap();
    }

    #[tokio::test]
    async fn request_out_capsule_data_unaligned() {
        const REQ_BYTES: usize = 64;

        let (port, mut host) = get_test_ports().await;
        let mut h2c_data_header_raw =
            *include_bytes!("../../tests/packets/tcp-pdu/h2c_data_header");
        let h2c_data_common: &mut CommonHeader =
            zerocopy::TryFromBytes::try_mut_from_prefix(&mut h2c_data_header_raw)
                .unwrap()
                .0;
        h2c_data_common.pdu_length = (pdu::C2H_DATA_LEN + REQ_BYTES) as u32;
        let h2c_data_header: &mut pdu::H2CData =
            zerocopy::TryFromBytes::try_mut_from_bytes(&mut h2c_data_header_raw).unwrap();
        let ctl_task = tokio::spawn(async move {
            port.receive_data(
                1,
                crate::sgl::SglDescriptorRaw::new(
                    0,
                    REQ_BYTES as u32,
                    crate::sgl::DescriptorTag::new(5, 0xa),
                ),
            )
            .unwrap();

            let mut v = Vec::new();
            match port.receive().await {
                Ok(Message::CommandData {
                    data,
                    command_id: 1,
                }) => {
                    for i in data {
                        v.extend_from_slice(&*i);
                    }
                }
                e => panic!("Unexpected message {:?}", e),
            }

            assert_eq!(v.len(), REQ_BYTES);
        });

        let mut r2t = [0u8; pdu::R2T_LEN];
        timeout!(host.read(&mut r2t)).unwrap();
        assert_eq!(r2t[0], PDUType::R2T as u8);
        let r2t: &ReadyToTransfer = zerocopy::TryFromBytes::try_ref_from_bytes(&r2t).unwrap();
        h2c_data_header.transfer_tag = r2t.transfer_tag;
        h2c_data_header.data_offset = 0u32;
        h2c_data_header.data_length = REQ_BYTES as u32;
        timeout!(host.write(h2c_data_header.as_bytes())).unwrap();
        let out = [0; REQ_BYTES];
        host.write(&out).await.unwrap();

        ctl_task.await.unwrap();
    }

    #[tokio::test]
    async fn request_out_capsule_data_parallel_transfers() {
        const REQ_BYTES: usize = 0x8000;
        const OP_RANGE: std::ops::Range<u16> = 1..9;

        let (port, mut host) = get_test_ports().await;
        let mut h2c_data_header: pdu::H2CData = try_transmute!(*include_bytes!(
            "../../tests/packets/tcp-pdu/h2c_data_header"
        ))
        .unwrap();
        let ctl_task = tokio::spawn(async move {
            for i in OP_RANGE {
                port.receive_data(
                    i,
                    crate::sgl::SglDescriptorRaw::new(
                        0,
                        REQ_BYTES as u32,
                        crate::sgl::DescriptorTag::new(5, 0xa),
                    ),
                )
                .unwrap();
            }

            for _ in OP_RANGE {
                match port.receive().await {
                    Ok(Message::CommandData {
                        data: _,
                        command_id: _,
                    }) => {}
                    e => panic!("Unexpected message {:?}", e),
                }
            }
        });

        h2c_data_header.transfer_tag = 0;
        h2c_data_header.data_offset = 0;
        h2c_data_header.data_length = REQ_BYTES as u32;
        let v = vec![0u8; REQ_BYTES];

        for _ in OP_RANGE {
            let mut r2t_buff = [0u8; pdu::R2T_LEN];
            timeout!(host.read(&mut r2t_buff)).unwrap();
            let r2t: &ReadyToTransfer =
                zerocopy::TryFromBytes::try_ref_from_bytes(&r2t_buff).unwrap();
            let profile = (r2t.capsule_id, r2t.transfer_tag);

            h2c_data_header.command_capsule_id = profile.0;
            h2c_data_header.transfer_tag = profile.1;

            timeout!(host.write(h2c_data_header.as_bytes())).unwrap();
            timeout!(host.write(&v)).unwrap();
        }

        ctl_task.await.unwrap();
    }
}

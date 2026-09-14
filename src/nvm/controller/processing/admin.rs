use crate::nvm::command::{
    CompletionQueueEntry, CompletionStatus, NamespaceId, NoHeadPtr, NvmeCommandStatus,
    NvmeGenericStatus, SubmissionQueueEntry,
};
use crate::nvm::controller::processing::CommandProcessor;
use futures_util::FutureExt;
use std::sync::Arc;
use tracing::{debug, error, info, instrument, trace, warn};
use zerocopy::{IntoBytes, try_transmute};

pub mod features;
pub mod identify;
pub mod log_page;

use crate::nvm::controller::processing::admin::features::FeatureId;
use crate::nvm::controller::processing::admin::log_page::{LogPageArgs, LogPageId, LogPageOffset};
use crate::nvm::controller::{Admin, Controller};
use crate::string::Pstr;
pub use identify::IdentifyArgs;
use identify::*;

#[derive(Clone)]
pub struct AdminCommandProcessor(Arc<super::super::QueueWorker<Admin>>);

impl AdminCommandProcessor {
    pub(in super::super) fn new(q: &Arc<super::super::QueueWorker<Admin>>) -> Self {
        Self(q.clone())
    }

    #[instrument(skip_all)]
    async fn identify(
        &self,
        args: IdentifyArgs,
        ctl: Arc<Controller>,
        nsid: NamespaceId,
    ) -> (CompletionStatus, Vec<Box<[u8]>>) {
        debug!("{args:?}");

        match args.cns {
            IdentifyPage::Namespace | IdentifyPage::IoCommandIdentifyNamespace => {
                let ios = ctl.io_sets.read().await;
                if let Some(ns) = ios.get(nsid) {
                    trace!("Using identify_ns() for {nsid:?} - args: {args:?}");
                    ns.identify_ns(args).map(|(s, d)| (s, vec![d])).await
                } else {
                    (
                        CompletionStatus::new_simple(NvmeGenericStatus::InvalidNamespaceOrFormat),
                        vec![],
                    )
                }
            }
            IdentifyPage::Controller => {
                let ctl_inner = ctl.inner.read().await;
                let id = Box::new(
                    IdentifyCtl::new(PciId(0, 0), ctl.id, ctl_inner.subsys_nqn.clone()).transmute(),
                ) as Box<[u8]>;
                drop(ctl_inner);

                (CompletionStatus::success(), vec![id])
            }
            IdentifyPage::ActiveNamespaceIdList => {
                const OUTPUT_COUNT: usize = 1024;
                if nsid.0 >= NamespaceId::BROADCAST.0 - 1 {
                    error!("Invalid NSID: {}", nsid.0);
                    return (
                        CompletionStatus::new_simple(NvmeGenericStatus::InvalidNamespaceOrFormat),
                        Vec::new(),
                    );
                }
                let io_sets = ctl.io_sets.read().await;
                let iter = io_sets.keys(nsid);

                debug!("Fetching namespace list at {nsid:?}");

                let mut output = Vec::<u8>::with_capacity(OUTPUT_COUNT * size_of::<NamespaceId>());
                for (i, nsid) in iter.enumerate() {
                    trace!(nsid = i);
                    if i >= OUTPUT_COUNT {
                        break;
                    }
                    // todo: I think this would be faster to `oputput.set_len()` and write to an index
                    output.extend_from_slice(nsid.as_bytes());
                }

                (CompletionStatus::success(), vec![output.into_boxed_slice()])
            }
            IdentifyPage::NamespaceDescriptorList => {
                if nsid == NamespaceId::BROADCAST {
                    return (
                        CompletionStatus::new_simple(NvmeGenericStatus::InvalidNamespaceOrFormat),
                        Vec::new(),
                    );
                };
                let t = ctl.io_sets.read().await;
                match t.get(nsid) {
                    Some(ns) => {
                        let (c, d) = ns.identify_ns(args).await;
                        (c, vec![d])
                    }
                    None => (
                        CompletionStatus::new_simple(NvmeGenericStatus::InvalidFieldInCommand),
                        Vec::new(),
                    ),
                }
            }
            IdentifyPage::IoCommandIdentifyController => {
                let Ok(command_set): Result<crate::nvm::command::CommandSet, _> =
                    try_transmute!(args.command_set_id)
                else {
                    return (
                        CompletionStatus::new_simple(NvmeGenericStatus::InvalidCommandOpcode),
                        Vec::new(),
                    );
                };
                match command_set {
                    crate::nvm::command::CommandSet::NvmIo => {
                        let mut rv = Vec::from(super::io::IoIdentifyController::new().as_bytes());
                        rv.resize(4096, 0);
                        (CompletionStatus::success(), vec![rv.into_boxed_slice()])
                    }
                    _ => (
                        CompletionStatus::new_simple(NvmeGenericStatus::InvalidFieldInCommand),
                        Vec::new(),
                    ),
                }
            }
            IdentifyPage::NvmSetList => todo!(),
            IdentifyPage::ActiveNsIdList => todo!(),
            IdentifyPage::IoCommandIdentifyNsStruct => {
                let io_sets = ctl.io_sets.read().await;
                let ns = match io_sets.get(nsid) {
                    None => {
                        return (
                            CompletionStatus::success(),
                            vec![vec![0; 4096].into_boxed_slice()],
                        );
                    }
                    Some(ns) => ns,
                };

                let (c, d) = ns.identify_ns(args).await;
                (c, vec![d])
            }
            IdentifyPage::IdNamespaceWithFormat => todo!(),
            IdentifyPage::IoCommandIdNamespaceWithFormat => todo!(),
            IdentifyPage::AllocatedNsidList => todo!(),
            IdentifyPage::IdentifyNamespaceForNsid => todo!(),
            IdentifyPage::ControllersWithNs => todo!(),
            IdentifyPage::ControllersInSubsystem => todo!(),
            IdentifyPage::PrimaryCapabilitiesForController => todo!(),
            IdentifyPage::SecondaryCapabilitiesForController => todo!(),
            IdentifyPage::NsGranularityList => todo!(),
            IdentifyPage::UuidList => todo!(),
            IdentifyPage::DomainList => todo!(),
            IdentifyPage::EnduranceGroupList => todo!(),
            IdentifyPage::IoCommandAllocatedNsList => todo!(),
            IdentifyPage::IoCommandNsDataForNsid => todo!(),
            IdentifyPage::IoCommandDataStruct => todo!(),
            IdentifyPage::UnderlyingNsList => todo!(),
            IdentifyPage::GetPortsList => todo!(),
            IdentifyPage::IoCommandIndependentDataForNsid => todo!(),
            IdentifyPage::SupportedStateFormats => todo!(),
        }
    }

    async fn run_command(
        &self,
        sqe: SubmissionQueueEntry,
        data: Vec<Box<[u8]>>,
    ) -> (CompletionStatus, u64, Vec<Box<[u8]>>) {
        info!("Executing command id {}", sqe.header.command_id);

        let Ok(opcode): Result<crate::nvm::command::admin::AdminCommand, _> =
            try_transmute!(sqe.header.command_opcode)
        else {
            return (
                CompletionStatus::new_simple(NvmeGenericStatus::InvalidFieldInCommand),
                0,
                Vec::new(),
            );
        };

        info!("Command opcode {:?}", opcode);
        debug!("{:?}", sqe);
        match opcode {
            // Required
            crate::nvm::command::admin::AdminCommand::Identify => {
                match IdentifyArgs::from_sqe(&sqe) {
                    Ok(args) => {
                        let Some(id_cx) = self.0.controller.upgrade() else {
                            panic!()
                        };

                        let (c, d) = self.identify(args, id_cx, sqe.nsid).await;
                        (c, 0, d)
                    }
                    Err(err) => {
                        error!("Invalid field for identify args: offset={:#x}", err);
                        (
                            CompletionStatus::new_simple(NvmeGenericStatus::InvalidFieldInCommand),
                            0,
                            Vec::new(),
                        )
                    }
                }
            }

            crate::nvm::command::admin::AdminCommand::Abort => todo!(),
            crate::nvm::command::admin::AdminCommand::GetLogPage => match LogPageArgs::new(&sqe) {
                Ok(args) => {
                    let (cs, data) = self.get_log_page(args);
                    (cs, 0, vec![data])
                }
                Err(_) => (
                    CompletionStatus::new_simple(NvmeGenericStatus::InvalidFieldInCommand),
                    0,
                    Vec::new(),
                ),
            },
            crate::nvm::command::admin::AdminCommand::SetFeatures => {
                match FeatureId::try_from_cqe(&sqe) {
                    Some((feature, save)) => {
                        let (c, n) = features::set_features(self, &sqe, feature, save, data).await;
                        (c, n, Vec::new())
                    }
                    None => (
                        CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable),
                        0,
                        Vec::new(),
                    ),
                }
            }
            crate::nvm::command::admin::AdminCommand::GetFeatures => todo!(),
            crate::nvm::command::admin::AdminCommand::AsyncEventReq => todo!(),

            // Required because the KA timer is required
            crate::nvm::command::admin::AdminCommand::KeepAlive => todo!(),

            // Memory only
            crate::nvm::command::admin::AdminCommand::DeleteIoSubmissionQueue => todo!(),
            crate::nvm::command::admin::AdminCommand::CreateIoSubmissionQueue => todo!(),
            crate::nvm::command::admin::AdminCommand::DeleteIoCompletionQueue => todo!(),
            crate::nvm::command::admin::AdminCommand::CreateIoCompletionQueue => todo!(),

            // Optional/Prohibited
            // todo: sort these
            crate::nvm::command::admin::AdminCommand::NamespaceManagement => todo!(),
            crate::nvm::command::admin::AdminCommand::FirmwareCommit => todo!(),
            crate::nvm::command::admin::AdminCommand::FirmwareImageDownload => todo!(),
            crate::nvm::command::admin::AdminCommand::DeviceSelfTest => todo!(),
            crate::nvm::command::admin::AdminCommand::NamespaceAttachment => todo!(),
            crate::nvm::command::admin::AdminCommand::DirectiveSend => todo!(),
            crate::nvm::command::admin::AdminCommand::DirectiveReceive => todo!(),
            crate::nvm::command::admin::AdminCommand::VirtualizationManagement => todo!(),
            crate::nvm::command::admin::AdminCommand::NvmeMiSend => todo!(),
            crate::nvm::command::admin::AdminCommand::NvmeMiReceive => todo!(),
            crate::nvm::command::admin::AdminCommand::CapacityManagement => todo!(),
            crate::nvm::command::admin::AdminCommand::DiscoveryInformationManagement => todo!(),
            crate::nvm::command::admin::AdminCommand::FabricZoningReceive => todo!(),
            crate::nvm::command::admin::AdminCommand::Lockdown => todo!(),
            crate::nvm::command::admin::AdminCommand::FabricZoningLookup => todo!(),
            crate::nvm::command::admin::AdminCommand::ClearExportedNvmResourceConfig => todo!(),
            crate::nvm::command::admin::AdminCommand::FabricZoningSend => todo!(),
            crate::nvm::command::admin::AdminCommand::CreateExportedNvmSubsystem => todo!(),
            crate::nvm::command::admin::AdminCommand::ManageExportedNvmSubsystem => todo!(),
            crate::nvm::command::admin::AdminCommand::ManageExportedNamespace => todo!(),
            crate::nvm::command::admin::AdminCommand::ManageExportedPort => todo!(),
            crate::nvm::command::admin::AdminCommand::CrossControllerReset => todo!(),
            crate::nvm::command::admin::AdminCommand::SendDiscoveryLogPage => todo!(),
            crate::nvm::command::admin::AdminCommand::TrackSend => todo!(),
            crate::nvm::command::admin::AdminCommand::TrackReceive => todo!(),
            crate::nvm::command::admin::AdminCommand::MigrationSend => todo!(),
            crate::nvm::command::admin::AdminCommand::MigrationReceive => todo!(),
            crate::nvm::command::admin::AdminCommand::ControllerDataQueue => todo!(),
            crate::nvm::command::admin::AdminCommand::DoorbellBufferConfig => todo!(),
            crate::nvm::command::admin::AdminCommand::Fabrics => unreachable!(),
            crate::nvm::command::admin::AdminCommand::FormatNvm => todo!(),
            crate::nvm::command::admin::AdminCommand::SecuritySend => todo!(),
            crate::nvm::command::admin::AdminCommand::SecurityReceive => todo!(),
            crate::nvm::command::admin::AdminCommand::Sanitize => todo!(),
            crate::nvm::command::admin::AdminCommand::LoadProgram => todo!(),
            crate::nvm::command::admin::AdminCommand::GetLbaStatus => todo!(),
            crate::nvm::command::admin::AdminCommand::ProgramActivationManagement => todo!(),
            crate::nvm::command::admin::AdminCommand::MemoryRangeSetManagement => todo!(),
            crate::nvm::command::admin::AdminCommand::SanitizeNamespace => todo!(),
        }
    }

    fn get_log_page(&self, args: LogPageArgs) -> (CompletionStatus, Box<[u8]>) {
        debug!(args = ?args, "Fetching log page");
        match args.log_page {
            LogPageId::SupportedLogPages => {
                let mut range = args.range();
                range.end = range.end.min(log_page::SUPPORTED_PAGES.len());
                if range != args.range() {
                    // todo: This causes bullshit writes. Do something about it.
                    warn!(
                        "Host requested command overran log page: {}..{}, of 0..{}",
                        range.start,
                        range.end,
                        log_page::SUPPORTED_PAGES.len()
                    );
                }

                let mut bytes = Vec::from(&log_page::SUPPORTED_PAGES.as_bytes()[range]);
                trace!("Returning {} valid bytes", bytes.len());
                bytes.resize(args.len_bytes(), 0);
                (CompletionStatus::success(), bytes.into_boxed_slice())
            }

            LogPageId::ErrorInformation => {
                warn!("Host requested error log, but I didnt store it.");
                match args.log_page_offset {
                    LogPageOffset::Offset(_) => (
                        CompletionStatus::success(),
                        vec![0; args.len_bytes()].into_boxed_slice(),
                    ),
                    LogPageOffset::Index(0) => (
                        CompletionStatus::success(),
                        vec![0; args.len_bytes()].into_boxed_slice(),
                    ),
                    LogPageOffset::Index(_) => (
                        CompletionStatus::new_simple(NvmeGenericStatus::InvalidFieldInCommand),
                        vec![0; args.len_bytes()].into_boxed_slice(),
                    ),
                }
            }
            LogPageId::ControllerHealthInformation => {
                let health = log_page::HealthStatus {
                    warning: log_page::CriticalWarning::empty(),
                    composite_temp: 0,
                    available_spare: 0,
                    available_spare_threshold: 0,
                    percentage_used: 0,
                    endurance_group_warning: log_page::EnduranceGroupWarning::empty(),
                    _reserved_0: [0; _],
                    data_units_read: 0,
                    data_units_written: 0,
                    host_read_commands: 0,
                    host_write_commands: 0,
                    controller_busy_time: 0,
                    power_cycles: 0,
                    power_on_hours: 0,
                    unexpected_power_losses: 0,
                    data_integrity_errors: 0,
                    error_log_page_entries: 0,
                    warning_temp_time: 0,
                    critical_temp_time: 0,
                    temp_sensor: [0; _],
                    therm_mgmt_temp_1_transition_count: 0,
                    therm_mgmt_temp_2_transition_count: 0,
                    total_therm_mgmt_temp_1_transition_time: 0,
                    total_therm_mgmt_temp_2_transition_time: 0,
                    operational_lifetime_energy_consumed: 0,
                    interval_power_measurement: 0,
                    _reserved_1: [0; _],
                };

                let mut v = Vec::with_capacity(args.len_bytes());
                let mut range = args.range();
                let value_len = size_of::<log_page::HealthStatus>();
                range.start = range.start.min(value_len);
                range.end = range.end.min(value_len);

                v.extend_from_slice(&health.as_bytes()[range]);
                trace!("Returning {} valid bytes", v.len());
                v.resize(args.len_bytes(), 0);

                (CompletionStatus::success(), v.into_boxed_slice())
            }
            LogPageId::FirmwareSlotInformation => {
                let mut revisions = [Pstr::new_from_str(""); 8];
                revisions[0] = Pstr::new_from_str(env!("CARGO_PKG_VERSION"));
                let firmware_info = log_page::FirmwareSlotInfo::new(0, 0, revisions);

                let mut v = Vec::with_capacity(args.len_bytes());
                let mut range = args.range();
                let value_len = size_of::<log_page::FirmwareSlotInfo>();
                range.start = range.start.min(value_len);
                range.end = range.end.min(value_len);

                v.extend_from_slice(&firmware_info.as_bytes()[range]);
                trace!("Returning {} valid bytes", v.len());
                v.resize(args.len_bytes(), 0);

                (CompletionStatus::success(), v.into_boxed_slice())
            }
            LogPageId::CommandsSupportedEffects => match log_page::get_supported_commands(args) {
                Ok(data) => (CompletionStatus::success(), data),
                Err(err) => (err, vec![].into_boxed_slice()),
            },
            LogPageId::FeatureIdentifiersSupportedAndEffects => {
                let feature_man = features::FEATURES_MANIFEST.as_bytes();

                let mut v = Vec::with_capacity(args.len_bytes());
                let mut range = args.range();
                let value_len = size_of::<log_page::FirmwareSlotInfo>();
                range.start = range.start.min(value_len);
                range.end = range.end.min(value_len);

                v.extend_from_slice(&feature_man.as_bytes()[range]);
                trace!("Returning {} valid bytes", v.len());
                v.resize(args.len_bytes(), 0);

                (CompletionStatus::success(), v.into_boxed_slice())
            }
        }
    }
}

impl CommandProcessor for AdminCommandProcessor {
    #[instrument(skip_all)]
    async fn run(
        &self,
        sqe: SubmissionQueueEntry,
        data: Vec<Box<[u8]>>,
    ) -> impl Future<Output = (CompletionQueueEntry<NoHeadPtr>, Vec<Box<[u8]>>)> {
        let c = self.clone();
        async move {
            c.run_command(sqe.clone(), data)
                .map(|(c, n, d)| {
                    (
                        CompletionQueueEntry::new_no_head(sqe.header.command_id, c, n),
                        d,
                    )
                })
                .await
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::NvmeQualifiedName;
    use crate::nvm::Subsystem;
    use crate::nvm::command::admin::AdminCommand;
    use crate::nvm::command::queue::SubmissionQueue;
    use crate::nvm::command::{
        CommandId, CommandOptions, CompletionQueueEntry, CompletionStatus, NamespaceId, NoHeadPtr,
        SqeHeader, SubmissionQueueEntry,
    };
    use crate::nvm::controller::processing::CommandProcessor;
    use crate::nvm::controller::processing::admin::AdminCommandProcessor;
    use crate::nvm::controller::properties::ControllerState;
    use crate::nvm::controller::{
        Admin, Controller, ControllerId, ControllerInner, OutboundManager, QueueWorker,
        TaskManager, signalling,
    };
    use crate::nvm::tests::MessageOnlyPort;
    use crate::sgl::SglDescriptorRaw;
    use holo_nvme::nvm::controller::PortReceiver;
    use std::collections::BTreeMap;
    use std::sync::{Arc, atomic};
    use zerocopy::{IntoBytes, TryFromBytes};

    #[tokio::test]
    async fn id_ctl() {
        let sys = Arc::new(Subsystem::new_test());

        let (cf, que) = signalling::create_fifo();

        let ctl = Arc::new(Controller {
            id: ControllerId(1),
            arbiter_running: atomic::AtomicBool::new(false),
            state: ControllerState::new(),
            inner: tokio::sync::RwLock::new(ControllerInner {
                host_nqn: NvmeQualifiedName::new(&[0; 256]).unwrap(),
                subsys_nqn: NvmeQualifiedName::new(&[0; 256]).unwrap(),
                host_id: 1,
                admin_queue: que,
                submission_queues: None,
                completion_queues: None,
            }),
            io_sets: sys.controllers.io_sets.clone(),
            io_queue: super::super::super::QueueCollection::new(),
        });

        let (port, _host) = MessageOnlyPort::new();
        let queue = QueueWorker::<Admin> {
            port: PortReceiver::new(Box::new(port)),
            queue_id: 0,
            controller_id: ControllerId(0),
            subsys: sys,
            controller: Arc::downgrade(&ctl),
            fabric_state: Default::default(),
            queue: tokio::sync::Mutex::new(SubmissionQueue::new(64, 0)),
            data: tokio::sync::Mutex::new(BTreeMap::new()),
            signal: tokio::sync::Mutex::new(cf),
            available_commands: Default::default(),
            cmd_running: TaskManager::new(),
            outbound_manager: OutboundManager::new(),
            _phantom: Default::default(),
        };

        let proc = AdminCommandProcessor(Arc::new(queue));

        let t: (CompletionQueueEntry<NoHeadPtr>, Vec<Box<[u8]>>) = proc
            .run(
                SubmissionQueueEntry {
                    header: SqeHeader {
                        command_opcode: AdminCommand::Identify as u8,
                        command_options: CommandOptions(0),
                        command_id: CommandId::new(0),
                    },
                    nsid: NamespaceId(0),
                    dword_2: [0; _],
                    metadata_ptr: 0,
                    data_ptr: SglDescriptorRaw::try_read_from_bytes(&[0u8; 16]).unwrap(),
                    dword_10: [1, 0, 0, 0, 0, 0],
                },
                vec![],
            )
            .await
            .await;

        assert_eq!(t.1.len(), 1);
        let sts = t.0.status;
        assert_eq!(sts, CompletionStatus::success());
    }

    #[tokio::test]
    async fn set_feature_adv_cmd_retry() {
        let sys = Arc::new(Subsystem::new_test());

        let (cf, que) = signalling::create_fifo();

        let ctl = Arc::new(Controller {
            id: ControllerId(1),
            arbiter_running: atomic::AtomicBool::new(false),
            state: ControllerState::new(),
            inner: tokio::sync::RwLock::new(ControllerInner {
                host_nqn: NvmeQualifiedName::new(&[0; 256]).unwrap(),
                subsys_nqn: NvmeQualifiedName::new(&[0; 256]).unwrap(),
                host_id: 1,
                admin_queue: que,
                submission_queues: None,
                completion_queues: None,
            }),
            io_sets: sys.controllers.io_sets.clone(),
            io_queue: super::super::super::QueueCollection::new(),
        });

        let (port, _host) = MessageOnlyPort::new();
        let queue = QueueWorker::<Admin> {
            port: PortReceiver::new(Box::new(port)),
            queue_id: 0,
            controller_id: ControllerId(0),
            subsys: sys,
            controller: Arc::downgrade(&ctl),
            fabric_state: Default::default(),
            queue: tokio::sync::Mutex::new(SubmissionQueue::new(64, 0)),
            data: tokio::sync::Mutex::new(BTreeMap::new()),
            signal: tokio::sync::Mutex::new(cf),
            available_commands: Default::default(),
            cmd_running: TaskManager::new(),
            outbound_manager: OutboundManager::new(),
            _phantom: Default::default(),
        };

        let proc = AdminCommandProcessor(Arc::new(queue));

        let mut cmd_data = vec![1];
        for _ in 0..512 {
            cmd_data.push(0);
        }
        let t = proc
            .run(
                SubmissionQueueEntry {
                    header: SqeHeader {
                        command_opcode: AdminCommand::SetFeatures as u8,
                        command_options: CommandOptions(0),
                        command_id: CommandId::new(0),
                    },
                    nsid: NamespaceId(0),
                    dword_2: [0; _],
                    metadata_ptr: 0,
                    data_ptr: SglDescriptorRaw::try_read_from_bytes(&[0u8; 16]).unwrap(),
                    dword_10: [0x16, 0, 0, 0, 0, 0],
                },
                vec![cmd_data.into_boxed_slice()],
            )
            .await
            .await;

        assert_eq!(t.1.len(), 0);
        let sts = t.0.status;
        assert_eq!(
            sts,
            CompletionStatus::success(),
            "Status is {:#x}",
            u16::from_le_bytes(sts.as_bytes().try_into().unwrap())
        );
    }

    // Note: Only test that log page commands actually work here
    // Test the individual features in the log_page module
    #[tokio::test]
    async fn get_log_page_id_ctl() {
        let sys = Arc::new(Subsystem::new_test());

        let (cf, que) = signalling::create_fifo();

        let ctl = Arc::new(Controller {
            id: ControllerId(1),
            arbiter_running: atomic::AtomicBool::new(false),
            state: ControllerState::new(),
            inner: tokio::sync::RwLock::new(ControllerInner {
                host_nqn: NvmeQualifiedName::new(&[0; 256]).unwrap(),
                subsys_nqn: NvmeQualifiedName::new(&[0; 256]).unwrap(),
                host_id: 1,
                admin_queue: que,
                submission_queues: None,
                completion_queues: None,
            }),
            io_sets: sys.controllers.io_sets.clone(),
            io_queue: super::super::super::QueueCollection::new(),
        });

        let (port, _host) = MessageOnlyPort::new();
        let queue = QueueWorker::<Admin> {
            port: PortReceiver::new(Box::new(port)),
            queue_id: 0,
            controller_id: ControllerId(0),
            subsys: sys,
            controller: Arc::downgrade(&ctl),
            fabric_state: Default::default(),
            queue: tokio::sync::Mutex::new(SubmissionQueue::new(64, 0)),
            data: tokio::sync::Mutex::new(BTreeMap::new()),
            signal: tokio::sync::Mutex::new(cf),
            available_commands: Default::default(),
            cmd_running: TaskManager::new(),
            outbound_manager: OutboundManager::new(),
            _phantom: Default::default(),
        };

        let proc = AdminCommandProcessor(Arc::new(queue));

        let _t = proc
            .run(
                SubmissionQueueEntry {
                    header: SqeHeader {
                        command_opcode: AdminCommand::GetLogPage as u8,
                        command_options: CommandOptions(0),
                        command_id: CommandId::new(0),
                    },
                    nsid: NamespaceId(0),
                    dword_2: [0; _],
                    metadata_ptr: 0,
                    data_ptr: SglDescriptorRaw::try_read_from_bytes(&[0u8; 16]).unwrap(),
                    dword_10: [0x0400000, 0, 0, 0, 0, 0],
                },
                vec![],
            )
            .await
            .await;
    }

    #[tokio::test]
    async fn arbitration() {
        let sys = Arc::new(Subsystem::new_test());

        let (cf, que) = signalling::create_fifo();

        let ctl = Arc::new(Controller {
            id: ControllerId(1),
            arbiter_running: atomic::AtomicBool::new(false),
            state: ControllerState::new(),
            inner: tokio::sync::RwLock::new(ControllerInner {
                host_nqn: NvmeQualifiedName::new(&[0; 256]).unwrap(),
                subsys_nqn: NvmeQualifiedName::new(&[0; 256]).unwrap(),
                host_id: 1,
                admin_queue: que,
                submission_queues: None,
                completion_queues: None,
            }),
            io_sets: sys.controllers.io_sets.clone(),
            io_queue: super::super::super::QueueCollection::new(),
        });

        let (port, _host) = MessageOnlyPort::new();
        let queue = QueueWorker::<Admin> {
            port: PortReceiver::new(Box::new(port)),
            queue_id: 0,
            controller_id: ControllerId(0),
            subsys: sys,
            controller: Arc::downgrade(&ctl),
            fabric_state: Default::default(),
            queue: tokio::sync::Mutex::new(SubmissionQueue::new(64, 0)),
            data: tokio::sync::Mutex::new(BTreeMap::new()),
            signal: tokio::sync::Mutex::new(cf),
            available_commands: Default::default(),
            cmd_running: TaskManager::new(),
            outbound_manager: OutboundManager::new(),
            _phantom: Default::default(),
        };

        let proc = AdminCommandProcessor(Arc::new(queue));

        proc.run(
            SubmissionQueueEntry {
                header: SqeHeader {
                    command_opcode: AdminCommand::SetFeatures as u8,
                    command_options: CommandOptions(0),
                    command_id: CommandId::new(0),
                },
                nsid: NamespaceId(0),
                dword_2: [0; _],
                metadata_ptr: 0,
                data_ptr: SglDescriptorRaw::try_read_from_bytes(&[0u8; 16]).unwrap(),
                dword_10: [0x0000001, 1, 0, 0, 0, 0],
            },
            vec![],
        )
        .await
        .await;
        assert_eq!(
            ctl.state.arbitration_size.load(atomic::Ordering::Relaxed),
            2
        );

        proc.run(
            SubmissionQueueEntry {
                header: SqeHeader {
                    command_opcode: AdminCommand::SetFeatures as u8,
                    command_options: CommandOptions(0),
                    command_id: CommandId::new(0),
                },
                nsid: NamespaceId(0),
                dword_2: [0; _],
                metadata_ptr: 0,
                data_ptr: SglDescriptorRaw::try_read_from_bytes(&[0u8; 16]).unwrap(),
                dword_10: [0x0000001, 0, 0, 0, 0, 0],
            },
            vec![],
        )
        .await
        .await;
        assert_eq!(
            ctl.state.arbitration_size.load(atomic::Ordering::Relaxed),
            1
        )
    }
}

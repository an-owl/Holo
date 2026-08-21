use crate::nvm::command::{
    CompletionQueueEntry, CompletionStatus, NoHeadPtr, NvmeCommandStatus, NvmeGenericStatus,
    SubmissionQueueEntry,
};
use crate::nvm::controller::processing::CommandProcessor;
use futures_util::FutureExt;
use std::sync::Arc;
use tracing::{debug, error, info, instrument, warn};
use zerocopy::{IntoBytes, try_transmute};

mod features;
mod identify;
pub(crate) mod log_page;

use crate::nvm::controller::processing::admin::features::FeatureId;
use crate::nvm::controller::processing::admin::log_page::{LogPageArgs, LogPageId};
use crate::nvm::controller::{Admin, Controller};
use identify::*;

#[derive(Clone)]
pub struct AdminCommandProcessor(Arc<super::super::QueueWorker<Admin>>);

impl AdminCommandProcessor {
    pub(in super::super) fn new(q: &Arc<super::super::QueueWorker<Admin>>) -> Self {
        Self(q.clone())
    }

    #[instrument(skip_all)]
    async fn identify(
        args: IdentifyArgs,
        ctl: Arc<Controller>,
    ) -> (CompletionStatus, Vec<Box<[u8]>>) {
        debug!("{args:?}");
        match args.cns {
            IdentifyPage::Namespace => todo!(),
            IdentifyPage::Controller => {
                let ctl_inner = ctl.inner.read().await;
                let id = Box::new(
                    IdentifyCtl::new(PciId(0, 0), ctl.id, ctl_inner.subsys_nqn.clone()).transmute(),
                ) as Box<[u8]>;
                drop(ctl_inner);

                (CompletionStatus::success(), vec![id])
            }
            IdentifyPage::ActiveNamespaceIdList => todo!(),
            IdentifyPage::NamespaceDescriptorList => todo!(),
            IdentifyPage::NvmSetList => todo!(),
            IdentifyPage::IoCommandIdentifyNamespace => todo!(),
            IdentifyPage::IoCommandIdentifyController => todo!(),
            IdentifyPage::ActiveNsIdList => todo!(),
            IdentifyPage::IoCommandIdentifyNsStruct => todo!(),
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
    ) -> (CompletionStatus, Vec<Box<[u8]>>) {
        info!("Executing command id {}", sqe.header.command_id);

        let Ok(opcode): Result<crate::nvm::command::admin::AdminCommand, _> =
            try_transmute!(sqe.header.command_opcode)
        else {
            return (
                CompletionStatus::new_simple(NvmeGenericStatus::InvalidFieldInCommand),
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

                        Self::identify(args, id_cx).await
                    }
                    Err(err) => {
                        error!("Invalid field for identify args: offset={:#x}", err);
                        (
                            CompletionStatus::new_simple(NvmeGenericStatus::InvalidFieldInCommand),
                            Vec::new(),
                        )
                    }
                }
            }

            crate::nvm::command::admin::AdminCommand::Abort => todo!(),
            crate::nvm::command::admin::AdminCommand::GetLogPage => match LogPageArgs::new(&sqe) {
                Ok(args) => {
                    let (cs, data) = self.get_log_page(args);
                    (cs, vec![data])
                }
                Err(_) => (
                    CompletionStatus::new_simple(NvmeGenericStatus::InvalidFieldInCommand),
                    Vec::new(),
                ),
            },
            crate::nvm::command::admin::AdminCommand::SetFeatures => {
                match FeatureId::try_from_cqe(&sqe) {
                    Some((feature, save)) => {
                        let c = features::set_features(self, feature, save, data);
                        (c, Vec::new())
                    }
                    None => (
                        CompletionStatus::new_simple(NvmeCommandStatus::FeatureNotChangeable),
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
                bytes.resize(args.len_bytes(), 0);
                (CompletionStatus::success(), bytes.into_boxed_slice())
            }

            LogPageId::ErrorInformation => todo!(),
            LogPageId::ControllerHealthInformation => todo!(),
            LogPageId::FirmwareSlotInformation => todo!(),
            LogPageId::CommandsSupportedEffects => match log_page::get_supported_commands(args) {
                Ok(data) => (CompletionStatus::success(), data),
                Err(err) => (err, vec![].into_boxed_slice()),
            },
            LogPageId::FeatureIdentifiersSupportedAndEffects => todo!(),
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
                .map(|(c, d)| {
                    (
                        CompletionQueueEntry::new_no_head(sqe.header.command_id, c, 0u64),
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
    use crate::nvm::{ControllerDynamic, Subsystem};
    use crate::sgl::SglDescriptorRaw;
    use std::collections::BTreeMap;
    use std::sync::{Arc, atomic};
    use zerocopy::{IntoBytes, TryFromBytes};

    #[tokio::test]
    async fn id_ctl() {
        let sys = Arc::new(Subsystem {
            controllers: ControllerDynamic::new(),
            fabric: vec![],
        });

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
                io_queue: BTreeMap::new(),
            }),
        });

        let (port, host) = MessageOnlyPort::new();
        let queue = QueueWorker::<Admin> {
            port: Box::new(port),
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
        let sys = Arc::new(Subsystem {
            controllers: ControllerDynamic::new(),
            fabric: vec![],
        });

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
                io_queue: BTreeMap::new(),
            }),
        });

        let (port, host) = MessageOnlyPort::new();
        let queue = QueueWorker::<Admin> {
            port: Box::new(port),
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
        let sys = Arc::new(Subsystem {
            controllers: ControllerDynamic::new(),
            fabric: vec![],
        });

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
                io_queue: BTreeMap::new(),
            }),
        });

        let (port, host) = MessageOnlyPort::new();
        let queue = QueueWorker::<Admin> {
            port: Box::new(port),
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

        let t = proc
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
}

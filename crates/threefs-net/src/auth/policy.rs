//! Which role may call which method. Everything not listed here is refused,
//! so a new method needs an entry before anyone can call it over a secured
//! connection.

use threefs_core::{NodeId, Result, StatusCode, ThreeFsError};
use threefs_proto::services::*;
use threefs_proto::{MessagePacket, ServiceId};

use super::Role::{self, Admin, Client, Manager, Meta, Storage, Worker};
use super::{Identity, denied};

/// All but those who only read metrics.
const EVERYONE: &[Role] = &[Manager, Storage, Meta, Worker, Client, Admin];
/// Processes that work with files and chunks.
const USERS: &[Role] = &[Meta, Worker, Client, Admin];

/// Private replication methods of the storage crate, see `services::storage`.
const REPLICATION: std::ops::RangeInclusive<u16> = 96..=119;

/// The roles that may call a method.
fn roles(service: ServiceId, method: u16) -> &'static [Role] {
    match service {
        ServiceId::Mgmtd => match method {
            GetRoutingInfo::METHOD_ID
            | GetRoutingChanges::METHOD_ID
            | GetManagers::METHOD_ID
            | GetConfig::METHOD_ID
            | GetGroup::METHOD_ID => EVERYONE,
            Heartbeat::METHOD_ID | RegisterNode::METHOD_ID => &[Storage],
            Consensus::METHOD_ID => &[Manager],
            ExtendSession::METHOD_ID => &[Worker, Client, Admin],
            ListSessions::METHOD_ID | ReplaceGroup::METHOD_ID => &[Meta, Admin],
            ListConfigs::METHOD_ID
            | Mutate::METHOD_ID
            | ChangeManager::METHOD_ID
            | SetConfig::METHOD_ID
            | TagClients::METHOD_ID
            | ExportState::METHOD_ID
            | ImportState::METHOD_ID
            | GetChallenge::METHOD_ID
            | Authorized::METHOD_ID => &[Admin],
            _ => &[],
        },
        ServiceId::Meta => match method {
            StatPath::METHOD_ID
            | StatInodes::METHOD_ID
            | OpenFile::METHOD_ID
            | CreateFile::METHOD_ID
            | SyncFile::METHOD_ID
            | CloseFile::METHOD_ID
            | MakeDirectory::METHOD_ID
            | MakeSymlink::METHOD_ID
            | MakeSpecial::METHOD_ID
            | MakeLink::METHOD_ID
            | RemoveEntry::METHOD_ID
            | RenameEntry::METHOD_ID
            | ListDirectory::METHOD_ID
            | SetAttributes::METHOD_ID
            | RealPath::METHOD_ID
            | LockDirectory::METHOD_ID
            | KeepAlive::METHOD_ID
            | PruneSessions::METHOD_ID
            | StatFilesystem::METHOD_ID
            | StartMigration::METHOD_ID
            | StepMigration::METHOD_ID => USERS,
            ShipLog::METHOD_ID
            | RenewLease::METHOD_ID
            | InstallSnapshot::METHOD_ID
            | ProbeLog::METHOD_ID
            | ReadIndex::METHOD_ID => &[Meta],
            _ => &[],
        },
        ServiceId::Storage => match method {
            QueryChunk::METHOD_ID
            | WriteChunk::METHOD_ID
            | TruncateChunk::METHOD_ID
            | ExtendChunk::METHOD_ID
            | RemoveChunk::METHOD_ID
            | ReadChunks::METHOD_ID
            | ReplaceChunk::METHOD_ID
            | ReadVersions::METHOD_ID
            | ListChunks::METHOD_ID
            | QuerySpace::METHOD_ID => USERS,
            ListAccesses::METHOD_ID => &[Worker, Admin],
            QueryEpoch::METHOD_ID | FinishSync::METHOD_ID => &[Storage],
            _ if REPLICATION.contains(&method) => &[Storage],
            _ => &[],
        },
        ServiceId::EcWorker => match method {
            EcEcho::METHOD_ID => &[Worker, Admin],
            _ => &[],
        },
        ServiceId::GcWorker => match method {
            GetDiskStatus::METHOD_ID => &[Worker, Admin],
            _ => &[],
        },
    }
}

/// The node that a request claims to come from, if it names one. The managers
/// check the sender of `Consensus` themselves, since only they can decode it.
fn claimed(role: Role, packet: &MessagePacket) -> Result<Option<NodeId>> {
    let header = &packet.header;
    Ok(Some(match (header.service, header.method_id) {
        (ServiceId::Mgmtd, Heartbeat::METHOD_ID) => Heartbeat::decode_request(packet)?.node,
        (ServiceId::Mgmtd, RegisterNode::METHOD_ID) => RegisterNode::decode_request(packet)?.node,
        // A metadata server only ever makes itself the primary.
        (ServiceId::Mgmtd, ReplaceGroup::METHOD_ID) if role == Meta => {
            ReplaceGroup::decode_request(packet)?.view.primary
        }
        (ServiceId::Meta, ShipLog::METHOD_ID) => ShipLog::decode_request(packet)?.from,
        (ServiceId::Meta, RenewLease::METHOD_ID) => RenewLease::decode_request(packet)?.from,
        (ServiceId::Meta, InstallSnapshot::METHOD_ID) => {
            InstallSnapshot::decode_request(packet)?.from
        }
        _ => return Ok(None),
    }))
}

pub(super) fn check(caller: Identity, packet: &MessagePacket) -> Result<()> {
    let header = &packet.header;
    let roles = roles(header.service, header.method_id);
    if roles.is_empty() {
        // A newer client tells this apart from a missing permission.
        return Err(ThreeFsError::unimplemented("RPC method"));
    }
    if !roles.contains(&caller.role) {
        return Err(denied(format!(
            "{caller} may not call method {} of {:?}",
            header.method_id, header.service
        )));
    }
    match claimed(caller.role, packet)? {
        Some(node) if node != caller.node => Err(ThreeFsError::new(
            StatusCode::PermissionDenied,
            format!("{caller} cannot speak for {node}"),
        )),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The whole table. A change of it must be deliberate.
    #[test]
    fn each_role_reaches_exactly_its_methods() {
        let reach = |role| {
            let mut methods = Vec::new();
            for service in 1..=5 {
                let service = ServiceId::try_from(service).unwrap();
                let list: Vec<_> = (0..=u16::MAX)
                    .filter(|&method| roles(service, method).contains(&role))
                    .collect();
                methods.push(list);
            }
            methods
        };
        let files: Vec<u16> = (1..=21).collect();
        let chunks = vec![12, 20, 21, 22, 23, 24, 25, 26, 27, 29];
        let mut chunks_and_times = [&chunks[..], &[28]].concat();
        chunks_and_times.sort_unstable();
        let peers: Vec<u16> = (96..=121).collect();
        let none = Vec::new;
        let everyone = [5, 34, 39];
        assert_eq!(
            reach(Manager),
            [vec![5, 34, 37, 39, 46, 50], none(), none(), none(), none()]
        );
        assert_eq!(
            reach(Storage),
            [vec![3, 4, 5, 34, 39, 46, 50], none(), peers, none(), none()]
        );
        let replicas = [&files[..], &[101, 102, 103, 104, 105]].concat();
        assert_eq!(
            reach(Meta),
            [
                vec![5, 34, 39, 43, 46, 47, 50],
                replicas,
                chunks.clone(),
                none(),
                none()
            ]
        );
        let session = [&everyone[..], &[42, 46, 50]].concat();
        assert_eq!(
            reach(Worker),
            [
                session.clone(),
                files.clone(),
                chunks_and_times.clone(),
                vec![1],
                vec![3]
            ]
        );
        assert_eq!(
            reach(Client),
            [session, files.clone(), chunks.clone(), none(), none()]
        );
        assert_eq!(reach(Role::Monitor), [(); 5].map(|()| none()));
        let mut admin = vec![5];
        admin.extend((34..=50).filter(|&method| method != Consensus::METHOD_ID));
        assert_eq!(
            reach(Admin),
            [admin, files, chunks_and_times, vec![1], vec![3]]
        );
    }

    #[test]
    fn a_node_speaks_only_for_itself() -> Result<()> {
        let beat = |node| {
            Heartbeat {
                cluster: 1,
                node: NodeId(node),
                incarnation: 1,
                targets: Vec::new(),
                unreachable: Vec::new(),
            }
            .encode_request(1)
        };
        let lease = |node| {
            RenewLease {
                group: 1,
                epoch: 1,
                from: NodeId(node),
            }
            .encode_request(1)
        };
        let lead = |node| {
            ReplaceGroup {
                cluster: 1,
                group: 1,
                view: GroupView {
                    epoch: 2,
                    primary: NodeId(node),
                    members: Vec::new(),
                },
            }
            .encode_request(1)
        };
        let node = |role| Identity {
            role,
            node: NodeId(7),
        };
        check(node(Storage), &beat(7)?)?;
        check(node(Meta), &lease(7)?)?;
        check(node(Meta), &lead(7)?)?;
        check(node(Admin), &lead(8)?)?;
        for (role, packet) in [
            (Storage, beat(8)?),
            (Meta, lease(8)?),
            (Meta, lead(8)?),
            (Admin, beat(7)?),
        ] {
            let error = check(node(role), &packet).unwrap_err();
            assert_eq!(error.code(), StatusCode::PermissionDenied);
        }
        Ok(())
    }
}

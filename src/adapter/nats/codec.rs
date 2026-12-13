use chrono::{DateTime, TimeZone, Utc};
use prost::Message;
use prost_types::Timestamp;
use uuid::Uuid;

use crate::domain::events::{EventContext, InboundIdentityEvent, OutboundSmithEvent};
use crate::domain::model::{Availability, Rank, Role, Specialty};
use crate::gen::forge::common::v1::EventMetadata;
use crate::gen::forge::identity::v1 as id_pb;
use crate::gen::forge::smiths::v1 as sm_pb;

pub const PRODUCER_NAME: &str = "rivendell-forge-smiths";

#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    #[error("protobuf decode error: {0}")]
    Decode(#[from] prost::DecodeError),
    #[error("missing event metadata")]
    MissingMetadata,
    #[error("invalid uuid field {field}: {source}")]
    InvalidUuid {
        field: &'static str,
        #[source]
        source: uuid::Error,
    },
    #[error("unsupported identity event subject: {0}")]
    UnsupportedSubject(String),
}

fn to_pb_timestamp(dt: DateTime<Utc>) -> Timestamp {
    Timestamp {
        seconds: dt.timestamp(),
        nanos: dt.timestamp_subsec_nanos() as i32,
    }
}

fn from_pb_timestamp(ts: Option<Timestamp>) -> DateTime<Utc> {
    ts.and_then(|t| Utc.timestamp_opt(t.seconds, t.nanos.max(0) as u32).single())
        .unwrap_or_else(Utc::now)
}

fn parse_metadata(meta: Option<EventMetadata>) -> Result<EventContext, CodecError> {
    let meta = meta.ok_or(CodecError::MissingMetadata)?;
    let event_id = Uuid::parse_str(&meta.event_id).map_err(|source| CodecError::InvalidUuid {
        field: "metadata.event_id",
        source,
    })?;

    Ok(EventContext {
        event_id,
        correlation_id: meta.correlation_id,
        causation_id: meta.causation_id,
        occurred_at: from_pb_timestamp(meta.occurred_at),
    })
}

fn pb_roles_to_domain(raw_roles: &[i32]) -> Vec<Role> {
    raw_roles
        .iter()
        .filter_map(|v| id_pb::Role::try_from(*v).ok())
        .filter_map(|r| match r {
            id_pb::Role::Steward => Some(Role::Steward),
            id_pb::Role::MasterSmith => Some(Role::MasterSmith),
            id_pb::Role::Smith => Some(Role::Smith),
            id_pb::Role::Patron => Some(Role::Patron),
            id_pb::Role::Unspecified => None,
        })
        .collect()
}

pub fn decode_identity_event(
    subject: &str,
    payload: &[u8],
) -> Result<InboundIdentityEvent, CodecError> {
    match subject {
        "forge.identity.v1.created" => {
            let msg = id_pb::IdentityCreated::decode(payload)?;
            let ctx = parse_metadata(msg.metadata)?;
            let identity_id =
                Uuid::parse_str(&msg.identity_id).map_err(|source| CodecError::InvalidUuid {
                    field: "identity_id",
                    source,
                })?;

            Ok(InboundIdentityEvent::Created {
                ctx,
                identity_id,
                email: msg.email,
                display_name: msg.display_name,
                roles: pb_roles_to_domain(&msg.roles),
            })
        }
        "forge.identity.v1.roles_updated" => {
            let msg = id_pb::IdentityRolesUpdated::decode(payload)?;
            let ctx = parse_metadata(msg.metadata)?;
            let identity_id =
                Uuid::parse_str(&msg.identity_id).map_err(|source| CodecError::InvalidUuid {
                    field: "identity_id",
                    source,
                })?;

            Ok(InboundIdentityEvent::RolesUpdated {
                ctx,
                identity_id,
                previous_roles: pb_roles_to_domain(&msg.previous_roles),
                current_roles: pb_roles_to_domain(&msg.current_roles),
            })
        }
        "forge.identity.v1.deactivated" => {
            let msg = id_pb::IdentityDeactivated::decode(payload)?;
            let ctx = parse_metadata(msg.metadata)?;
            let identity_id =
                Uuid::parse_str(&msg.identity_id).map_err(|source| CodecError::InvalidUuid {
                    field: "identity_id",
                    source,
                })?;

            Ok(InboundIdentityEvent::Deactivated {
                ctx,
                identity_id,
                reason: msg.reason,
            })
        }
        other => Err(CodecError::UnsupportedSubject(other.to_string())),
    }
}

fn rank_to_pb(rank: Rank) -> i32 {
    match rank {
        Rank::Apprentice => sm_pb::Rank::Apprentice as i32,
        Rank::Journeyman => sm_pb::Rank::Journeyman as i32,
        Rank::Master => sm_pb::Rank::Master as i32,
    }
}

fn availability_to_pb(availability: Availability) -> i32 {
    match availability {
        Availability::Available => sm_pb::Availability::Available as i32,
        Availability::Forging => sm_pb::Availability::Forging as i32,
        Availability::Resting => sm_pb::Availability::Resting as i32,
        Availability::Unavailable => sm_pb::Availability::Unavailable as i32,
    }
}

fn specialty_to_pb(specialty: Specialty) -> i32 {
    match specialty {
        Specialty::Blades => sm_pb::Specialty::Blades as i32,
        Specialty::Armor => sm_pb::Specialty::Armor as i32,
        Specialty::MithrilWork => sm_pb::Specialty::MithrilWork as i32,
        Specialty::Runesmithing => sm_pb::Specialty::Runesmithing as i32,
        Specialty::Jewelry => sm_pb::Specialty::Jewelry as i32,
        Specialty::ArcheryFletching => sm_pb::Specialty::ArcheryFletching as i32,
        Specialty::Restoration => sm_pb::Specialty::Restoration as i32,
    }
}

fn build_metadata(event_type: &str, ctx: &EventContext) -> EventMetadata {
    EventMetadata {
        event_id: ctx.event_id.to_string(),
        event_type: event_type.to_string(),
        occurred_at: Some(to_pb_timestamp(ctx.occurred_at)),
        producer: PRODUCER_NAME.to_string(),
        correlation_id: ctx.correlation_id.clone(),
        causation_id: ctx.causation_id.clone(),
    }
}

pub fn encode_smith_event(event: &OutboundSmithEvent) -> Vec<u8> {
    let subject = event.subject();
    match event {
        OutboundSmithEvent::Onboarded {
            ctx,
            identity_id,
            display_name,
            rank,
            availability,
        } => {
            let msg = sm_pb::SmithOnboarded {
                metadata: Some(build_metadata(subject, ctx)),
                identity_id: identity_id.to_string(),
                display_name: display_name.clone(),
                rank: rank_to_pb(*rank),
                availability: availability_to_pb(*availability),
            };
            msg.encode_to_vec()
        }
        OutboundSmithEvent::ProfileUpdated {
            ctx,
            identity_id,
            display_name,
            rank,
            specialties,
            bio,
        } => {
            let msg = sm_pb::SmithProfileUpdated {
                metadata: Some(build_metadata(subject, ctx)),
                identity_id: identity_id.to_string(),
                display_name: display_name.clone(),
                rank: rank_to_pb(*rank),
                specialties: specialties.iter().copied().map(specialty_to_pb).collect(),
                bio: bio.clone(),
            };
            msg.encode_to_vec()
        }
        OutboundSmithEvent::AvailabilityChanged {
            ctx,
            identity_id,
            previous_availability,
            current_availability,
        } => {
            let msg = sm_pb::SmithAvailabilityChanged {
                metadata: Some(build_metadata(subject, ctx)),
                identity_id: identity_id.to_string(),
                previous_availability: availability_to_pb(*previous_availability),
                current_availability: availability_to_pb(*current_availability),
            };
            msg.encode_to_vec()
        }
        OutboundSmithEvent::Deactivated {
            ctx,
            identity_id,
            reason,
        } => {
            let msg = sm_pb::SmithDeactivated {
                metadata: Some(build_metadata(subject, ctx)),
                identity_id: identity_id.to_string(),
                reason: reason.clone(),
            };
            msg.encode_to_vec()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_identity_created_and_smith_onboarded() {
        let event_id = Uuid::new_v4();
        let identity_id = Uuid::new_v4();

        let pb_in = id_pb::IdentityCreated {
            metadata: Some(EventMetadata {
                event_id: event_id.to_string(),
                event_type: "forge.identity.v1.created".to_string(),
                occurred_at: Some(to_pb_timestamp(Utc::now())),
                producer: "rivendell-forge-identity".to_string(),
                correlation_id: "corr-42".to_string(),
                causation_id: String::new(),
            }),
            identity_id: identity_id.to_string(),
            email: "celebrimbor@rivendell.elf".to_string(),
            display_name: "Celebrimbor".to_string(),
            roles: vec![id_pb::Role::Smith as i32],
        };

        let decoded =
            decode_identity_event("forge.identity.v1.created", &pb_in.encode_to_vec()).unwrap();
        match decoded {
            InboundIdentityEvent::Created {
                ctx,
                identity_id: got_id,
                display_name,
                roles,
                ..
            } => {
                assert_eq!(ctx.event_id, event_id);
                assert_eq!(ctx.correlation_id, "corr-42");
                assert_eq!(got_id, identity_id);
                assert_eq!(display_name, "Celebrimbor");
                assert_eq!(roles, vec![Role::Smith]);
            }
            other => panic!("unexpected variant: {other:?}"),
        }

        let outbound = OutboundSmithEvent::Onboarded {
            ctx: EventContext {
                event_id: Uuid::new_v4(),
                correlation_id: "corr-42".to_string(),
                causation_id: event_id.to_string(),
                occurred_at: Utc::now(),
            },
            identity_id,
            display_name: "Celebrimbor".to_string(),
            rank: Rank::Journeyman,
            availability: Availability::Available,
        };
        let bytes = encode_smith_event(&outbound);
        let decoded_out = sm_pb::SmithOnboarded::decode(bytes.as_slice()).unwrap();
        assert_eq!(decoded_out.identity_id, identity_id.to_string());
        assert_eq!(decoded_out.rank, sm_pb::Rank::Journeyman as i32);
        assert_eq!(
            decoded_out.metadata.unwrap().causation_id,
            event_id.to_string()
        );
    }
}

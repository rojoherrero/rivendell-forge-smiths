use async_nats::header::NATS_MESSAGE_ID;
use chrono::Utc;
use prost::Message;
use prost_types::Timestamp;
use uuid::Uuid;

use crate::adapter::nats::codec::{decode_identity_event, encode_smith_event, CodecError};
use crate::adapter::nats::dlq::{
    build_dlq_headers, dlq_stream_config, dlq_subject, DeadLetterMessage,
};
use crate::adapter::nats::publisher::{build_publish_headers, smiths_stream_config};
use crate::domain::events::{EventContext, InboundIdentityEvent, OutboundSmithEvent};
use crate::domain::model::{Availability, Rank, Role, Specialty};
use crate::gen::forge::common::v1::EventMetadata;
use crate::gen::forge::identity::v1 as id_pb;
use crate::gen::forge::smiths::v1 as sm_pb;

fn sample_meta(event_id: &str, event_type: &str) -> EventMetadata {
    EventMetadata {
        event_id: event_id.to_string(),
        event_type: event_type.to_string(),
        occurred_at: Some(Timestamp {
            seconds: Utc::now().timestamp(),
            nanos: 123,
        }),
        producer: "rivendell-forge-identity".to_string(),
        correlation_id: "corr-42".to_string(),
        causation_id: "cause-1".to_string(),
    }
}

#[test]
fn decodes_all_inbound_identity_events_and_handles_invalid_inputs() {
    let event_id = Uuid::new_v4();
    let identity_id = Uuid::new_v4();

    // 1. Created (including all role variants + unspecified/invalid)
    let created = id_pb::IdentityCreated {
        metadata: Some(sample_meta(
            &event_id.to_string(),
            "forge.identity.v1.created",
        )),
        identity_id: identity_id.to_string(),
        email: "celebrimbor@rivendell.elf".to_string(),
        display_name: "Celebrimbor".to_string(),
        roles: vec![
            id_pb::Role::Steward as i32,
            id_pb::Role::MasterSmith as i32,
            id_pb::Role::Smith as i32,
            id_pb::Role::Patron as i32,
            id_pb::Role::Unspecified as i32,
            999,
        ],
    };
    match decode_identity_event("forge.identity.v1.created", &created.encode_to_vec()).unwrap() {
        InboundIdentityEvent::Created {
            ctx,
            identity_id: got_id,
            email,
            display_name,
            roles,
        } => {
            assert_eq!(ctx.event_id, event_id);
            assert_eq!(ctx.correlation_id, "corr-42");
            assert_eq!(ctx.causation_id, "cause-1");
            assert_eq!(got_id, identity_id);
            assert_eq!(email, "celebrimbor@rivendell.elf");
            assert_eq!(display_name, "Celebrimbor");
            assert_eq!(
                roles,
                vec![Role::Steward, Role::MasterSmith, Role::Smith, Role::Patron]
            );
        }
        other => panic!("unexpected variant: {other:?}"),
    }

    // 2. RolesUpdated (also with missing occurred_at timestamp fallback)
    let mut meta_no_ts = sample_meta(&event_id.to_string(), "forge.identity.v1.roles_updated");
    meta_no_ts.occurred_at = None;
    let roles_updated = id_pb::IdentityRolesUpdated {
        metadata: Some(meta_no_ts),
        identity_id: identity_id.to_string(),
        previous_roles: vec![id_pb::Role::Patron as i32],
        current_roles: vec![id_pb::Role::MasterSmith as i32],
    };
    match decode_identity_event(
        "forge.identity.v1.roles_updated",
        &roles_updated.encode_to_vec(),
    )
    .unwrap()
    {
        InboundIdentityEvent::RolesUpdated {
            identity_id: got_id,
            previous_roles,
            current_roles,
            ..
        } => {
            assert_eq!(got_id, identity_id);
            assert_eq!(previous_roles, vec![Role::Patron]);
            assert_eq!(current_roles, vec![Role::MasterSmith]);
        }
        other => panic!("unexpected variant: {other:?}"),
    }

    // 3. Deactivated
    let deactivated = id_pb::IdentityDeactivated {
        metadata: Some(sample_meta(
            &event_id.to_string(),
            "forge.identity.v1.deactivated",
        )),
        identity_id: identity_id.to_string(),
        reason: "Sailed west".to_string(),
    };
    match decode_identity_event(
        "forge.identity.v1.deactivated",
        &deactivated.encode_to_vec(),
    )
    .unwrap()
    {
        InboundIdentityEvent::Deactivated {
            identity_id: got_id,
            reason,
            ..
        } => {
            assert_eq!(got_id, identity_id);
            assert_eq!(reason, "Sailed west");
        }
        other => panic!("unexpected variant: {other:?}"),
    }

    // Error paths: missing metadata, bad event_id UUID, bad identity_id UUID, unsupported subject, bad protobuf
    let missing_meta = id_pb::IdentityCreated {
        metadata: None,
        identity_id: identity_id.to_string(),
        email: String::new(),
        display_name: String::new(),
        roles: vec![],
    };
    assert!(matches!(
        decode_identity_event("forge.identity.v1.created", &missing_meta.encode_to_vec()),
        Err(CodecError::MissingMetadata)
    ));

    let bad_event_id = id_pb::IdentityCreated {
        metadata: Some(sample_meta("bad-uuid", "forge.identity.v1.created")),
        identity_id: identity_id.to_string(),
        email: String::new(),
        display_name: String::new(),
        roles: vec![],
    };
    assert!(matches!(
        decode_identity_event("forge.identity.v1.created", &bad_event_id.encode_to_vec()),
        Err(CodecError::InvalidUuid {
            field: "metadata.event_id",
            ..
        })
    ));

    for (subject, bytes) in [
        (
            "forge.identity.v1.created",
            id_pb::IdentityCreated {
                metadata: Some(sample_meta(
                    &event_id.to_string(),
                    "forge.identity.v1.created",
                )),
                identity_id: "bad-id".to_string(),
                email: String::new(),
                display_name: String::new(),
                roles: vec![],
            }
            .encode_to_vec(),
        ),
        (
            "forge.identity.v1.roles_updated",
            id_pb::IdentityRolesUpdated {
                metadata: Some(sample_meta(
                    &event_id.to_string(),
                    "forge.identity.v1.roles_updated",
                )),
                identity_id: "bad-id".to_string(),
                previous_roles: vec![],
                current_roles: vec![],
            }
            .encode_to_vec(),
        ),
        (
            "forge.identity.v1.deactivated",
            id_pb::IdentityDeactivated {
                metadata: Some(sample_meta(
                    &event_id.to_string(),
                    "forge.identity.v1.deactivated",
                )),
                identity_id: "bad-id".to_string(),
                reason: String::new(),
            }
            .encode_to_vec(),
        ),
    ] {
        assert!(matches!(
            decode_identity_event(subject, &bytes),
            Err(CodecError::InvalidUuid {
                field: "identity_id",
                ..
            })
        ));
    }

    assert!(matches!(
        decode_identity_event("forge.identity.v1.unknown", &[]),
        Err(CodecError::UnsupportedSubject(_))
    ));
    assert!(matches!(
        decode_identity_event("forge.identity.v1.created", &[0xff, 0xff, 0xff]),
        Err(CodecError::Decode(_))
    ));
}

#[test]
fn encodes_all_outbound_smith_events_and_enum_variants() {
    let identity_id = Uuid::new_v4();
    let ctx = EventContext {
        event_id: Uuid::new_v4(),
        correlation_id: "corr-99".to_string(),
        causation_id: "cause-88".to_string(),
        occurred_at: Utc::now(),
    };

    // Onboarded (Apprentice + Available)
    let bytes = encode_smith_event(&OutboundSmithEvent::Onboarded {
        ctx: ctx.clone(),
        identity_id,
        display_name: "Galdor".to_string(),
        rank: Rank::Apprentice,
        availability: Availability::Available,
    });
    let pb = sm_pb::SmithOnboarded::decode(bytes.as_slice()).unwrap();
    assert_eq!(pb.rank, sm_pb::Rank::Apprentice as i32);
    assert_eq!(pb.availability, sm_pb::Availability::Available as i32);
    assert_eq!(pb.metadata.unwrap().producer, "rivendell-forge-smiths");

    // ProfileUpdated (Master + all 7 specialties)
    let all_specs = vec![
        Specialty::Blades,
        Specialty::Armor,
        Specialty::MithrilWork,
        Specialty::Runesmithing,
        Specialty::Jewelry,
        Specialty::ArcheryFletching,
        Specialty::Restoration,
    ];
    let bytes = encode_smith_event(&OutboundSmithEvent::ProfileUpdated {
        ctx: ctx.clone(),
        identity_id,
        display_name: "Celebrimbor".to_string(),
        rank: Rank::Master,
        specialties: all_specs,
        bio: "Master of Eregion".to_string(),
    });
    let pb = sm_pb::SmithProfileUpdated::decode(bytes.as_slice()).unwrap();
    assert_eq!(pb.rank, sm_pb::Rank::Master as i32);
    assert_eq!(pb.specialties.len(), 7);
    assert_eq!(pb.bio, "Master of Eregion");

    // ProfileUpdated (Journeyman)
    let bytes = encode_smith_event(&OutboundSmithEvent::ProfileUpdated {
        ctx: ctx.clone(),
        identity_id,
        display_name: "Erestor".to_string(),
        rank: Rank::Journeyman,
        specialties: vec![],
        bio: String::new(),
    });
    let pb = sm_pb::SmithProfileUpdated::decode(bytes.as_slice()).unwrap();
    assert_eq!(pb.rank, sm_pb::Rank::Journeyman as i32);

    // AvailabilityChanged (Forging -> Resting, then Unavailable)
    let bytes = encode_smith_event(&OutboundSmithEvent::AvailabilityChanged {
        ctx: ctx.clone(),
        identity_id,
        previous_availability: Availability::Forging,
        current_availability: Availability::Resting,
    });
    let pb = sm_pb::SmithAvailabilityChanged::decode(bytes.as_slice()).unwrap();
    assert_eq!(
        pb.previous_availability,
        sm_pb::Availability::Forging as i32
    );
    assert_eq!(pb.current_availability, sm_pb::Availability::Resting as i32);

    let bytes = encode_smith_event(&OutboundSmithEvent::AvailabilityChanged {
        ctx: ctx.clone(),
        identity_id,
        previous_availability: Availability::Available,
        current_availability: Availability::Unavailable,
    });
    let pb = sm_pb::SmithAvailabilityChanged::decode(bytes.as_slice()).unwrap();
    assert_eq!(
        pb.current_availability,
        sm_pb::Availability::Unavailable as i32
    );

    // Deactivated
    let bytes = encode_smith_event(&OutboundSmithEvent::Deactivated {
        ctx,
        identity_id,
        reason: "Retired".to_string(),
    });
    let pb = sm_pb::SmithDeactivated::decode(bytes.as_slice()).unwrap();
    assert_eq!(pb.reason, "Retired");
}

#[test]
fn builds_dlq_and_publish_headers_correctly() {
    assert_eq!(
        dlq_subject("smiths", "forge.identity.v1.created"),
        "forge.dlq.smiths.forge.identity.v1.created"
    );

    let msg_with_ids = DeadLetterMessage {
        original_subject: "forge.identity.v1.created".to_string(),
        consumer_name: "smiths-identity-sync".to_string(),
        reason: "decode_error".to_string(),
        error: "bad proto".to_string(),
        delivery_count: 2,
        original_msg_id: Some("orig-123".to_string()),
        correlation_id: Some("corr-abc".to_string()),
        payload: vec![1, 2, 3],
    };
    let h = build_dlq_headers(&msg_with_ids);
    assert_eq!(
        h.get(NATS_MESSAGE_ID).unwrap().as_str(),
        "dlq-smiths-identity-sync-orig-123"
    );
    assert_eq!(
        h.get("X-DLQ-Original-Subject").unwrap().as_str(),
        "forge.identity.v1.created"
    );
    assert_eq!(h.get("X-DLQ-Reason").unwrap().as_str(), "decode_error");
    assert_eq!(h.get("X-DLQ-Delivery-Count").unwrap().as_str(), "2");
    assert_eq!(h.get("X-Correlation-Id").unwrap().as_str(), "corr-abc");

    // Empty/missing original_msg_id and correlation_id fall back cleanly
    let msg_without_ids = DeadLetterMessage {
        original_msg_id: Some(String::new()),
        correlation_id: Some(String::new()),
        ..msg_with_ids
    };
    let h2 = build_dlq_headers(&msg_without_ids);
    assert!(h2
        .get(NATS_MESSAGE_ID)
        .unwrap()
        .as_str()
        .starts_with("dlq-smiths-identity-sync-"));
    assert!(h2.get("X-Correlation-Id").is_none());

    // Publisher headers with and without correlation_id
    let event_id = Uuid::new_v4();
    let ph = build_publish_headers("forge.smiths.v1.onboarded", event_id, "corr-7");
    assert_eq!(
        ph.get(NATS_MESSAGE_ID).unwrap().as_str(),
        event_id.to_string()
    );
    assert_eq!(
        ph.get("X-Event-Type").unwrap().as_str(),
        "forge.smiths.v1.onboarded"
    );
    assert_eq!(ph.get("X-Correlation-Id").unwrap().as_str(), "corr-7");

    let ph_no_corr = build_publish_headers("forge.smiths.v1.onboarded", event_id, "");
    assert!(ph_no_corr.get("X-Correlation-Id").is_none());

    let dlq_cfg = dlq_stream_config("FORGE_DLQ");
    assert_eq!(dlq_cfg.name, "FORGE_DLQ");
    assert_eq!(dlq_cfg.subjects, vec!["forge.dlq.>".to_string()]);

    let smiths_cfg = smiths_stream_config("FORGE_SMITHS");
    assert_eq!(smiths_cfg.name, "FORGE_SMITHS");
    assert_eq!(smiths_cfg.subjects, vec!["forge.smiths.v1.>".to_string()]);
}

#[test]
fn build_publish_headers_injects_w3c_headers_when_span_active_and_omits_otherwise() {
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
    use tracing_opentelemetry::OpenTelemetrySpanExt;
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::Registry;

    use crate::observability::extract_trace_context;

    crate::observability::tests::init_test_tracing();
    let event_id = Uuid::new_v4();

    // Without active OTel span -> no traceparent / tracestate headers
    let noop_headers = build_publish_headers("forge.smiths.v1.onboarded", event_id, "corr-noop");
    assert!(noop_headers.get("traceparent").is_none());
    assert!(noop_headers.get("tracestate").is_none());
    assert_eq!(
        noop_headers.get(NATS_MESSAGE_ID).unwrap().as_str(),
        event_id.to_string()
    );

    // With active OTel span -> lowercase traceparent & tracestate injected alongside Nats-Msg-Id
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter)
        .build();
    let tracer = provider.tracer("nats-pub-test");
    let sub = Registry::default().with(tracing_opentelemetry::layer().with_tracer(tracer));

    let trace_hex = "4bf92f3577b34da6a3ce929d0e0e4736";
    let parent_span_hex = "00f067aa0ba902b7";
    let parent_cx = extract_trace_context(
        &format!("00-{trace_hex}-{parent_span_hex}-01"),
        "vendor=value",
    );

    tracing::subscriber::with_default(sub, || {
        let span = tracing::info_span!("nats.publish");
        let _ = span.set_parent(parent_cx);
        let _entered = span.enter();

        let headers = build_publish_headers("forge.smiths.v1.onboarded", event_id, "corr-traced");
        assert_eq!(
            headers.get(NATS_MESSAGE_ID).unwrap().as_str(),
            event_id.to_string()
        );
        let tp = headers
            .get("traceparent")
            .expect("expected lowercase traceparent")
            .as_str();
        assert!(tp.starts_with(&format!("00-{trace_hex}-")));
        assert_eq!(headers.get("tracestate").unwrap().as_str(), "vendor=value");
    });

    let _ = provider.shutdown();
}

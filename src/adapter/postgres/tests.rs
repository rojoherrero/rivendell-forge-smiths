use chrono::Utc;
use sqlx::{Postgres, QueryBuilder};
use uuid::Uuid;

use crate::adapter::postgres::mapping::{
    hydrate_smiths, parse_specialties, push_list_filters, SmithRow, SpecialtyRow,
};
use crate::domain::errors::DomainError;
use crate::domain::model::{Availability, ListSmithsFilter, Rank, Specialty};

fn sample_row(id: Uuid, rank: &str, availability: &str) -> SmithRow {
    let now = Utc::now();
    SmithRow {
        identity_id: id,
        email: "celebrimbor@rivendell.elf".to_string(),
        display_name: "Celebrimbor".to_string(),
        rank: rank.to_string(),
        availability: availability.to_string(),
        active: true,
        bio: "Master smith".to_string(),
        created_at: now,
        updated_at: now,
        deactivated_at: None,
    }
}

#[test]
fn smith_row_maps_valid_and_rejects_corrupt_enums() {
    let id = Uuid::new_v4();
    let smith = sample_row(id, "master", "forging")
        .into_domain(vec![Specialty::Blades])
        .unwrap();
    assert_eq!(smith.identity_id, id);
    assert_eq!(smith.rank, Rank::Master);
    assert_eq!(smith.availability, Availability::Forging);
    assert_eq!(smith.specialties, vec![Specialty::Blades]);

    assert!(matches!(
        sample_row(id, "corrupt_rank", "available").into_domain(vec![]),
        Err(DomainError::Internal(_))
    ));
    assert!(matches!(
        sample_row(id, "master", "corrupt_avail").into_domain(vec![]),
        Err(DomainError::Internal(_))
    ));
}

#[test]
fn parses_and_hydrates_specialties_deterministically() {
    let specs =
        parse_specialties(vec![("mithril_work".to_string(),), ("blades".to_string(),)]).unwrap();
    assert_eq!(specs, vec![Specialty::Blades, Specialty::MithrilWork]);

    assert!(matches!(
        parse_specialties(vec![("unknown".to_string(),)]),
        Err(DomainError::Internal(_))
    ));

    let id1 = Uuid::new_v4();
    let id2 = Uuid::new_v4();
    let hydrated = hydrate_smiths(
        vec![
            sample_row(id1, "journeyman", "available"),
            sample_row(id2, "apprentice", "resting"),
        ],
        vec![
            SpecialtyRow {
                identity_id: id1,
                specialty: "runesmithing".to_string(),
            },
            SpecialtyRow {
                identity_id: id1,
                specialty: "armor".to_string(),
            },
        ],
    )
    .unwrap();
    assert_eq!(hydrated.len(), 2);
    assert_eq!(
        hydrated[0].specialties,
        vec![Specialty::Armor, Specialty::Runesmithing]
    );
    assert!(hydrated[1].specialties.is_empty());

    assert!(matches!(
        hydrate_smiths(
            vec![sample_row(id1, "journeyman", "available")],
            vec![SpecialtyRow {
                identity_id: id1,
                specialty: "invalid".to_string(),
            }],
        ),
        Err(DomainError::Internal(_))
    ));
}

#[test]
fn push_list_filters_generates_expected_sql_clauses() {
    let empty_filter = ListSmithsFilter::default();
    let mut qb = QueryBuilder::<Postgres>::new("SELECT * FROM smiths s");
    push_list_filters(&mut qb, &empty_filter);
    assert_eq!(qb.sql(), "SELECT * FROM smiths s");

    let full_filter = ListSmithsFilter {
        active: Some(true),
        rank: Some(Rank::Master),
        availability: Some(Availability::Available),
        specialty: Some(Specialty::MithrilWork),
        limit: 20,
        offset: 0,
    };
    let mut qb = QueryBuilder::<Postgres>::new("SELECT * FROM smiths s");
    push_list_filters(&mut qb, &full_filter);
    let sql = qb.sql();
    assert!(sql.contains(" WHERE s.active = $1"));
    assert!(sql.contains(" AND s.rank = $2"));
    assert!(sql.contains(" AND s.availability = $3"));
    assert!(sql.contains(" AND EXISTS (SELECT 1 FROM smith_specialties sp"));
}

#[tokio::test]
async fn outbox_insert_params_capture_active_w3c_trace_context_and_empty_when_noop() {
    use std::sync::Arc;

    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
    use tokio::sync::Notify;
    use tracing_opentelemetry::OpenTelemetrySpanExt;
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::Registry;

    use crate::adapter::postgres::unit_of_work::{build_outbox_insert_params, PostgresUnitOfWork};
    use crate::domain::events::{EventContext, OutboundSmithEvent};
    use crate::observability::extract_trace_context;

    crate::observability::tests::init_test_tracing();

    let event = OutboundSmithEvent::Onboarded {
        ctx: EventContext {
            event_id: Uuid::new_v4(),
            correlation_id: "corr-uow".to_string(),
            causation_id: String::new(),
            occurred_at: Utc::now(),
        },
        identity_id: Uuid::new_v4(),
        display_name: "Celebrimbor".to_string(),
        rank: Rank::Master,
        availability: Availability::Available,
    };

    // Without active OTel span -> empty traceparent/tracestate
    let noop_params = build_outbox_insert_params(&event);
    assert_eq!(noop_params.subject, "forge.smiths.v1.onboarded");
    assert_eq!(noop_params.correlation_id, "corr-uow");
    assert!(!noop_params.payload.is_empty());
    assert!(noop_params.traceparent.is_empty());
    assert!(noop_params.tracestate.is_empty());

    // Inside active OTel span -> captures W3C traceparent and tracestate
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter)
        .build();
    let sub = Registry::default()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("uow-outbox-test")));

    let trace_hex = "4bf92f3577b34da6a3ce929d0e0e4736";
    let parent_cx = extract_trace_context(
        &format!("00-{trace_hex}-00f067aa0ba902b7-01"),
        "forge=outbox",
    );

    tracing::subscriber::with_default(sub, || {
        let span = tracing::info_span!("smith.onboard");
        let _ = span.set_parent(parent_cx);
        let _entered = span.enter();

        let traced_params = build_outbox_insert_params(&event);
        assert!(traced_params
            .traceparent
            .starts_with(&format!("00-{trace_hex}-")));
        assert_eq!(traced_params.tracestate, "forge=outbox");
    });

    // Exercise PostgresUnitOfWork constructors with lazy pool (zero network I/O)
    let lazy_pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://smiths:pw@127.0.0.1:5432/rivendell_forge")
        .expect("lazy pool");
    let _uow1 = PostgresUnitOfWork::new(lazy_pool.clone());
    let _uow2 = PostgresUnitOfWork::with_outbox_notify(lazy_pool, Arc::new(Notify::new()));

    let _ = provider.shutdown();
}

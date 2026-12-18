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

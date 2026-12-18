use std::sync::Arc;

use chrono::Utc;
use uuid::Uuid;

use super::*;
use crate::app::test_fakes::InMemoryUnitOfWork;
use crate::domain::model::{Rank, Role, Specialty};

fn seed_smith(uow: &InMemoryUnitOfWork, active: bool) -> Smith {
    let now = Utc::now();
    let smith = Smith {
        identity_id: Uuid::new_v4(),
        email: "celebrimbor@rivendell.elf".to_string(),
        display_name: "Celebrimbor".to_string(),
        rank: Rank::Journeyman,
        availability: if active {
            Availability::Available
        } else {
            Availability::Unavailable
        },
        active,
        specialties: vec![],
        bio: String::new(),
        created_at: now,
        updated_at: now,
        deactivated_at: if active { None } else { Some(now) },
    };
    uow.seed(smith.clone());
    smith
}

fn claims(identity_id: Uuid, roles: Vec<Role>) -> Claims {
    Claims {
        identity_id,
        email: "caller@rivendell.elf".to_string(),
        roles,
    }
}

#[tokio::test]
async fn list_get_and_my_profile_cover_defaults_bounds_and_not_found() {
    let uow = Arc::new(InMemoryUnitOfWork::default());
    let service = SmithService::new(uow.clone());
    let smith = seed_smith(&uow, true);
    let steward = claims(Uuid::new_v4(), vec![Role::Steward]);

    // Default limit=0 becomes 50
    let page = service
        .list_smiths(&steward, ListSmithsFilter::default())
        .await
        .unwrap();
    assert_eq!(page.total, 1);

    // Invalid limit & negative offset
    assert!(matches!(
        service
            .list_smiths(
                &steward,
                ListSmithsFilter {
                    limit: 101,
                    ..Default::default()
                }
            )
            .await,
        Err(DomainError::Validation(_))
    ));
    assert!(matches!(
        service
            .list_smiths(
                &steward,
                ListSmithsFilter {
                    limit: -5,
                    ..Default::default()
                }
            )
            .await,
        Err(DomainError::Validation(_))
    ));
    assert!(matches!(
        service
            .list_smiths(
                &steward,
                ListSmithsFilter {
                    offset: -1,
                    ..Default::default()
                }
            )
            .await,
        Err(DomainError::Validation(_))
    ));

    // get_smith found & not found
    assert_eq!(
        service
            .get_smith(&steward, smith.identity_id)
            .await
            .unwrap(),
        smith
    );
    assert!(matches!(
        service.get_smith(&steward, Uuid::new_v4()).await,
        Err(DomainError::NotFound)
    ));

    // get_my_profile worker found, worker missing, and patron forbidden
    assert_eq!(
        service
            .get_my_profile(&claims(smith.identity_id, vec![Role::Smith]))
            .await
            .unwrap(),
        smith
    );
    assert!(matches!(
        service
            .get_my_profile(&claims(Uuid::new_v4(), vec![Role::MasterSmith]))
            .await,
        Err(DomainError::NotFound)
    ));
    assert!(matches!(
        service
            .get_my_profile(&claims(Uuid::new_v4(), vec![Role::Patron]))
            .await,
        Err(DomainError::Forbidden(_))
    ));
}

#[tokio::test]
async fn steward_enriches_profile_and_emits_event() {
    let uow = Arc::new(InMemoryUnitOfWork::default());
    let service = SmithService::new(uow.clone());
    let smith = seed_smith(&uow, true);

    let updated = service
        .update_profile(
            &claims(Uuid::new_v4(), vec![Role::Steward]),
            smith.identity_id,
            ProfilePatch {
                display_name: Some("  Celebrimbor of Eregion  ".to_string()),
                rank: Some(Rank::Master),
                specialties: Some(vec![
                    Specialty::MithrilWork,
                    Specialty::Blades,
                    Specialty::MithrilWork,
                ]),
                bio: Some("Forger of the Three".to_string()),
            },
            "corr-1".to_string(),
        )
        .await
        .expect("update should succeed");

    assert_eq!(updated.display_name, "Celebrimbor of Eregion");
    assert_eq!(updated.rank, Rank::Master);
    assert_eq!(
        updated.specialties,
        vec![Specialty::Blades, Specialty::MithrilWork]
    );
    assert_eq!(updated.bio, "Forger of the Three");

    let events = uow.outbox_events();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].subject(), "forge.smiths.v1.profile_updated");
    assert_eq!(events[0].ctx().correlation_id, "corr-1");
}

#[tokio::test]
async fn update_profile_covers_noop_forbidden_not_found_and_inactive() {
    let uow = Arc::new(InMemoryUnitOfWork::default());
    let service = SmithService::new(uow.clone());
    let active_smith = seed_smith(&uow, true);
    let inactive_smith = seed_smith(&uow, false);
    let master = claims(Uuid::new_v4(), vec![Role::MasterSmith]);

    // No-op emits no event
    let updated = service
        .update_profile(
            &master,
            active_smith.identity_id,
            ProfilePatch {
                rank: Some(Rank::Journeyman),
                ..Default::default()
            },
            "corr-2".to_string(),
        )
        .await
        .unwrap();
    assert_eq!(updated.rank, Rank::Journeyman);
    assert!(uow.outbox_events().is_empty());

    // Regular smith forbidden
    assert!(matches!(
        service
            .update_profile(
                &claims(active_smith.identity_id, vec![Role::Smith]),
                active_smith.identity_id,
                ProfilePatch {
                    rank: Some(Rank::Master),
                    ..Default::default()
                },
                "corr-3".to_string(),
            )
            .await,
        Err(DomainError::Forbidden(_))
    ));

    // Empty patch validation error
    assert!(matches!(
        service
            .update_profile(
                &master,
                active_smith.identity_id,
                ProfilePatch::default(),
                "corr-empty".to_string()
            )
            .await,
        Err(DomainError::Validation(_))
    ));

    // NotFound
    assert!(matches!(
        service
            .update_profile(
                &master,
                Uuid::new_v4(),
                ProfilePatch {
                    bio: Some("Hello".to_string()),
                    ..Default::default()
                },
                "corr-404".to_string()
            )
            .await,
        Err(DomainError::NotFound)
    ));

    // Inactive -> SmithInactive
    assert!(matches!(
        service
            .update_profile(
                &master,
                inactive_smith.identity_id,
                ProfilePatch {
                    bio: Some("Hello".to_string()),
                    ..Default::default()
                },
                "corr-inactive".to_string()
            )
            .await,
        Err(DomainError::SmithInactive)
    ));
}

#[tokio::test]
async fn update_availability_covers_self_steward_noop_forbidden_not_found_and_inactive() {
    let uow = Arc::new(InMemoryUnitOfWork::default());
    let service = SmithService::new(uow.clone());
    let smith = seed_smith(&uow, true);
    let inactive = seed_smith(&uow, false);

    // No-op when availability unchanged emits no event
    let same = service
        .update_availability(
            &claims(smith.identity_id, vec![Role::Smith]),
            smith.identity_id,
            Availability::Available,
            "corr-noop".to_string(),
        )
        .await
        .unwrap();
    assert_eq!(same.availability, Availability::Available);
    assert!(uow.outbox_events().is_empty());

    // Self update succeeds and emits event
    let updated = service
        .update_availability(
            &claims(smith.identity_id, vec![Role::Smith]),
            smith.identity_id,
            Availability::Forging,
            "corr-4".to_string(),
        )
        .await
        .unwrap();
    assert_eq!(updated.availability, Availability::Forging);
    assert_eq!(uow.outbox_events().len(), 1);
    assert_eq!(
        uow.outbox_events()[0].subject(),
        "forge.smiths.v1.availability_changed"
    );

    // Other regular smith forbidden
    assert!(matches!(
        service
            .update_availability(
                &claims(Uuid::new_v4(), vec![Role::Smith]),
                smith.identity_id,
                Availability::Resting,
                "corr-5".to_string(),
            )
            .await,
        Err(DomainError::Forbidden(_))
    ));

    // Steward updating unknown smith -> NotFound
    assert!(matches!(
        service
            .update_availability(
                &claims(Uuid::new_v4(), vec![Role::Steward]),
                Uuid::new_v4(),
                Availability::Resting,
                "corr-404".to_string(),
            )
            .await,
        Err(DomainError::NotFound)
    ));

    // Inactive smith -> SmithInactive
    assert!(matches!(
        service
            .update_availability(
                &claims(Uuid::new_v4(), vec![Role::Steward]),
                inactive.identity_id,
                Availability::Available,
                "corr-6".to_string(),
            )
            .await,
        Err(DomainError::SmithInactive)
    ));
}

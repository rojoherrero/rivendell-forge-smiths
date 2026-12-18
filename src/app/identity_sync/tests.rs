use std::sync::Arc;

use chrono::Utc;
use uuid::Uuid;

use super::*;
use crate::app::test_fakes::InMemoryUnitOfWork;
use crate::domain::model::Role;

fn ctx(event_id: Uuid) -> EventContext {
    EventContext {
        event_id,
        correlation_id: "req-123".to_string(),
        causation_id: String::new(),
        occurred_at: Utc::now(),
    }
}

#[tokio::test]
async fn created_smith_provisions_profile_and_deduplicates_redelivery() {
    let uow = Arc::new(InMemoryUnitOfWork::default());
    let sync = IdentitySyncService::new(uow.clone());

    let event_id = Uuid::new_v4();
    let identity_id = Uuid::new_v4();
    let event = InboundIdentityEvent::Created {
        ctx: ctx(event_id),
        identity_id,
        email: "celebrimbor@rivendell.elf".to_string(),
        display_name: "Celebrimbor".to_string(),
        roles: vec![Role::Smith],
    };

    assert!(sync.handle_event(event.clone()).await.unwrap());
    let smith = uow.get(identity_id).expect("smith should exist");
    assert_eq!(smith.rank, Rank::Journeyman);
    assert_eq!(smith.availability, Availability::Available);
    assert!(smith.active);
    let events = uow.outbox_events();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].subject(), "forge.smiths.v1.onboarded");
    assert_eq!(events[0].ctx().causation_id, event_id.to_string());

    assert!(!sync.handle_event(event).await.unwrap());
    assert_eq!(uow.outbox_events().len(), 1);
}

#[tokio::test]
async fn created_reactivates_existing_inactive_smith() {
    let uow = Arc::new(InMemoryUnitOfWork::default());
    let sync = IdentitySyncService::new(uow.clone());
    let identity_id = Uuid::new_v4();
    let now = Utc::now();
    uow.seed(Smith {
        identity_id,
        email: "old@rivendell.elf".to_string(),
        display_name: "Old".to_string(),
        rank: Rank::Apprentice,
        availability: Availability::Unavailable,
        active: false,
        specialties: vec![],
        bio: String::new(),
        created_at: now,
        updated_at: now,
        deactivated_at: Some(now),
    });

    sync.handle_event(InboundIdentityEvent::Created {
        ctx: ctx(Uuid::new_v4()),
        identity_id,
        email: "new@rivendell.elf".to_string(),
        display_name: "Returned".to_string(),
        roles: vec![Role::MasterSmith],
    })
    .await
    .unwrap();

    let smith = uow.get(identity_id).unwrap();
    assert!(smith.active);
    assert!(smith.deactivated_at.is_none());
    assert_eq!(smith.email, "new@rivendell.elf");
    assert_eq!(smith.display_name, "Returned");
    assert_eq!(smith.rank, Rank::Master);
    assert_eq!(smith.availability, Availability::Available);
}

#[tokio::test]
async fn created_patron_is_ignored_without_creating_smith() {
    let uow = Arc::new(InMemoryUnitOfWork::default());
    let sync = IdentitySyncService::new(uow.clone());

    let identity_id = Uuid::new_v4();
    let event = InboundIdentityEvent::Created {
        ctx: ctx(Uuid::new_v4()),
        identity_id,
        email: "aragorn@gondor.men".to_string(),
        display_name: "Aragorn".to_string(),
        roles: vec![Role::Patron],
    };

    assert!(sync.handle_event(event).await.unwrap());
    assert!(uow.get(identity_id).is_none());
    assert!(uow.outbox_events().is_empty());
}

#[tokio::test]
async fn roles_updated_handles_promote_demote_noop_deactivate_and_reactivate() {
    let uow = Arc::new(InMemoryUnitOfWork::default());
    let sync = IdentitySyncService::new(uow.clone());
    let identity_id = Uuid::new_v4();

    // Non-existent identity with non-worker role -> no-op
    sync.handle_event(InboundIdentityEvent::RolesUpdated {
        ctx: ctx(Uuid::new_v4()),
        identity_id: Uuid::new_v4(),
        previous_roles: vec![Role::Patron],
        current_roles: vec![Role::Steward],
    })
    .await
    .unwrap();
    assert!(uow.outbox_events().is_empty());

    // Onboard as Smith (Journeyman)
    sync.handle_event(InboundIdentityEvent::Created {
        ctx: ctx(Uuid::new_v4()),
        identity_id,
        email: "celebrimbor@rivendell.elf".to_string(),
        display_name: "Celebrimbor".to_string(),
        roles: vec![Role::Smith],
    })
    .await
    .unwrap();

    // No-op role update (still active Smith) emits no event
    sync.handle_event(InboundIdentityEvent::RolesUpdated {
        ctx: ctx(Uuid::new_v4()),
        identity_id,
        previous_roles: vec![Role::Smith],
        current_roles: vec![Role::Smith, Role::Steward],
    })
    .await
    .unwrap();
    assert_eq!(uow.outbox_events().len(), 1);

    // Promote to MasterSmith -> Master
    sync.handle_event(InboundIdentityEvent::RolesUpdated {
        ctx: ctx(Uuid::new_v4()),
        identity_id,
        previous_roles: vec![Role::Smith],
        current_roles: vec![Role::MasterSmith],
    })
    .await
    .unwrap();
    assert_eq!(uow.get(identity_id).unwrap().rank, Rank::Master);

    // Demote back to Smith -> Journeyman
    sync.handle_event(InboundIdentityEvent::RolesUpdated {
        ctx: ctx(Uuid::new_v4()),
        identity_id,
        previous_roles: vec![Role::MasterSmith],
        current_roles: vec![Role::Smith],
    })
    .await
    .unwrap();
    assert_eq!(uow.get(identity_id).unwrap().rank, Rank::Journeyman);

    // Remove all worker roles -> deactivated
    sync.handle_event(InboundIdentityEvent::RolesUpdated {
        ctx: ctx(Uuid::new_v4()),
        identity_id,
        previous_roles: vec![Role::Smith],
        current_roles: vec![Role::Patron],
    })
    .await
    .unwrap();
    let removed = uow.get(identity_id).unwrap();
    assert!(!removed.active);
    assert_eq!(removed.availability, Availability::Unavailable);
    assert!(removed.deactivated_at.is_some());

    // Removing worker roles again while already inactive -> no-op
    let count_before = uow.outbox_events().len();
    sync.handle_event(InboundIdentityEvent::RolesUpdated {
        ctx: ctx(Uuid::new_v4()),
        identity_id,
        previous_roles: vec![Role::Patron],
        current_roles: vec![Role::Steward],
    })
    .await
    .unwrap();
    assert_eq!(uow.outbox_events().len(), count_before);

    // Re-granting worker role reactivates smith and restores Available
    sync.handle_event(InboundIdentityEvent::RolesUpdated {
        ctx: ctx(Uuid::new_v4()),
        identity_id,
        previous_roles: vec![Role::Steward],
        current_roles: vec![Role::Smith],
    })
    .await
    .unwrap();
    let reactivated = uow.get(identity_id).unwrap();
    assert!(reactivated.active);
    assert_eq!(reactivated.availability, Availability::Available);
    assert!(reactivated.deactivated_at.is_none());

    let subjects: Vec<&str> = uow.outbox_events().iter().map(|e| e.subject()).collect();
    assert_eq!(
        subjects,
        vec![
            "forge.smiths.v1.onboarded",
            "forge.smiths.v1.profile_updated",
            "forge.smiths.v1.profile_updated",
            "forge.smiths.v1.deactivated",
            "forge.smiths.v1.profile_updated",
        ]
    );
}

#[tokio::test]
async fn roles_updated_provisions_stub_when_patron_becomes_smith() {
    let uow = Arc::new(InMemoryUnitOfWork::default());
    let sync = IdentitySyncService::new(uow.clone());

    let identity_id = Uuid::new_v4();
    sync.handle_event(InboundIdentityEvent::RolesUpdated {
        ctx: ctx(Uuid::new_v4()),
        identity_id,
        previous_roles: vec![Role::Patron],
        current_roles: vec![Role::Smith],
    })
    .await
    .unwrap();

    let smith = uow.get(identity_id).expect("stub smith should be created");
    assert!(smith.display_name.starts_with("Smith "));
    assert_eq!(smith.rank, Rank::Journeyman);
    let events = uow.outbox_events();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].subject(), "forge.smiths.v1.onboarded");
}

#[tokio::test]
async fn identity_deactivated_handles_active_inactive_and_unknown_smiths() {
    let uow = Arc::new(InMemoryUnitOfWork::default());
    let sync = IdentitySyncService::new(uow.clone());

    // Unknown smith -> no-op
    sync.handle_event(InboundIdentityEvent::Deactivated {
        ctx: ctx(Uuid::new_v4()),
        identity_id: Uuid::new_v4(),
        reason: "unknown".to_string(),
    })
    .await
    .unwrap();
    assert!(uow.outbox_events().is_empty());

    let identity_id = Uuid::new_v4();
    sync.handle_event(InboundIdentityEvent::Created {
        ctx: ctx(Uuid::new_v4()),
        identity_id,
        email: "glorfindel@rivendell.elf".to_string(),
        display_name: "Glorfindel".to_string(),
        roles: vec![Role::MasterSmith],
    })
    .await
    .unwrap();

    sync.handle_event(InboundIdentityEvent::Deactivated {
        ctx: ctx(Uuid::new_v4()),
        identity_id,
        reason: "Departed west".to_string(),
    })
    .await
    .unwrap();

    let smith = uow.get(identity_id).unwrap();
    assert!(!smith.active);
    assert_eq!(smith.availability, Availability::Unavailable);
    match uow.outbox_events().last().unwrap() {
        OutboundSmithEvent::Deactivated { reason, .. } => assert_eq!(reason, "Departed west"),
        other => panic!("expected Deactivated event, got {other:?}"),
    }

    // Second deactivation on already-inactive smith is a no-op
    let before = uow.outbox_events().len();
    sync.handle_event(InboundIdentityEvent::Deactivated {
        ctx: ctx(Uuid::new_v4()),
        identity_id,
        reason: "Again".to_string(),
    })
    .await
    .unwrap();
    assert_eq!(uow.outbox_events().len(), before);
}

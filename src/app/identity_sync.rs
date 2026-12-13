use std::sync::Arc;

use chrono::Utc;
use uuid::Uuid;

use crate::domain::errors::DomainError;
use crate::domain::events::{EventContext, InboundIdentityEvent, OutboundSmithEvent};
use crate::domain::model::{rank_from_worker_roles, Availability, Rank, Role, Smith};
use crate::domain::ports::{EventPublisher, UnitOfWork};

pub struct IdentitySyncService {
    uow: Arc<dyn UnitOfWork>,
    publisher: Arc<dyn EventPublisher>,
}

impl IdentitySyncService {
    pub fn new(uow: Arc<dyn UnitOfWork>, publisher: Arc<dyn EventPublisher>) -> Self {
        Self { uow, publisher }
    }

    /// Handles an inbound event from `FORGE_IDENTITY` with transactional `processed_events` deduplication.
    /// Returns `Ok(true)` if the event was newly processed, `Ok(false)` if it was a duplicate.
    pub async fn handle_event(&self, event: InboundIdentityEvent) -> Result<bool, DomainError> {
        let now = Utc::now();
        let event_id = event.ctx().event_id;
        let event_type = event.event_type();
        let correlation_id = event.ctx().correlation_id.clone();

        let mut tx = self.uow.begin_tx().await?;

        let newly_inserted = tx.mark_event_processed(event_id, event_type, now).await?;
        if !newly_inserted {
            tracing::debug!(%event_id, event_type, "skipping already processed identity event");
            return Ok(false);
        }

        let outbound: Option<OutboundSmithEvent> = match event {
            InboundIdentityEvent::Created {
                identity_id,
                email,
                display_name,
                roles,
                ..
            } => {
                if let Some(rank) = rank_from_worker_roles(&roles) {
                    let smith = match tx.find_by_id(identity_id).await? {
                        Some(mut existing) => {
                            existing.email = email;
                            existing.display_name = display_name;
                            existing.rank = rank;
                            existing.active = true;
                            existing.deactivated_at = None;
                            if existing.availability == Availability::Unavailable {
                                existing.availability = Availability::Available;
                            }
                            existing.updated_at = now;
                            existing
                        }
                        None => Smith {
                            identity_id,
                            email,
                            display_name,
                            rank,
                            availability: Availability::Available,
                            active: true,
                            specialties: vec![],
                            bio: String::new(),
                            created_at: now,
                            updated_at: now,
                            deactivated_at: None,
                        },
                    };

                    tx.upsert_smith(&smith).await?;

                    Some(OutboundSmithEvent::Onboarded {
                        ctx: EventContext {
                            event_id: Uuid::now_v7(),
                            correlation_id,
                            causation_id: event_id.to_string(),
                            occurred_at: now,
                        },
                        identity_id: smith.identity_id,
                        display_name: smith.display_name,
                        rank: smith.rank,
                        availability: smith.availability,
                    })
                } else {
                    None
                }
            }

            InboundIdentityEvent::RolesUpdated {
                identity_id,
                current_roles,
                ..
            } => {
                let target_rank = rank_from_worker_roles(&current_roles);
                let has_master = current_roles.contains(&Role::MasterSmith);

                match (tx.find_by_id(identity_id).await?, target_rank) {
                    (Some(mut smith), Some(_)) => {
                        let mut changed = false;
                        if !smith.active {
                            smith.active = true;
                            smith.deactivated_at = None;
                            if smith.availability == Availability::Unavailable {
                                smith.availability = Availability::Available;
                            }
                            changed = true;
                        }

                        if has_master && smith.rank != Rank::Master {
                            smith.rank = Rank::Master;
                            changed = true;
                        } else if !has_master && smith.rank == Rank::Master {
                            smith.rank = Rank::Journeyman;
                            changed = true;
                        }

                        if changed {
                            smith.updated_at = now;
                            tx.upsert_smith(&smith).await?;
                            Some(OutboundSmithEvent::ProfileUpdated {
                                ctx: EventContext {
                                    event_id: Uuid::now_v7(),
                                    correlation_id,
                                    causation_id: event_id.to_string(),
                                    occurred_at: now,
                                },
                                identity_id: smith.identity_id,
                                display_name: smith.display_name,
                                rank: smith.rank,
                                specialties: smith.specialties,
                                bio: smith.bio,
                            })
                        } else {
                            None
                        }
                    }

                    (Some(mut smith), None) => {
                        if smith.active {
                            smith.active = false;
                            smith.availability = Availability::Unavailable;
                            smith.deactivated_at = Some(now);
                            smith.updated_at = now;
                            tx.upsert_smith(&smith).await?;

                            Some(OutboundSmithEvent::Deactivated {
                                ctx: EventContext {
                                    event_id: Uuid::now_v7(),
                                    correlation_id,
                                    causation_id: event_id.to_string(),
                                    occurred_at: now,
                                },
                                identity_id: smith.identity_id,
                                reason: "worker_roles_removed".to_string(),
                            })
                        } else {
                            None
                        }
                    }

                    (None, Some(rank)) => {
                        let short_id: String =
                            identity_id.simple().to_string().chars().take(8).collect();
                        let smith = Smith {
                            identity_id,
                            email: String::new(),
                            display_name: format!("Smith {short_id}"),
                            rank,
                            availability: Availability::Available,
                            active: true,
                            specialties: vec![],
                            bio: String::new(),
                            created_at: now,
                            updated_at: now,
                            deactivated_at: None,
                        };
                        tx.upsert_smith(&smith).await?;

                        Some(OutboundSmithEvent::Onboarded {
                            ctx: EventContext {
                                event_id: Uuid::now_v7(),
                                correlation_id,
                                causation_id: event_id.to_string(),
                                occurred_at: now,
                            },
                            identity_id: smith.identity_id,
                            display_name: smith.display_name,
                            rank: smith.rank,
                            availability: smith.availability,
                        })
                    }

                    (None, None) => None,
                }
            }

            InboundIdentityEvent::Deactivated {
                identity_id,
                reason,
                ..
            } => {
                if let Some(mut smith) = tx.find_by_id(identity_id).await? {
                    if smith.active {
                        smith.active = false;
                        smith.availability = Availability::Unavailable;
                        smith.deactivated_at = Some(now);
                        smith.updated_at = now;
                        tx.upsert_smith(&smith).await?;

                        Some(OutboundSmithEvent::Deactivated {
                            ctx: EventContext {
                                event_id: Uuid::now_v7(),
                                correlation_id,
                                causation_id: event_id.to_string(),
                                occurred_at: now,
                            },
                            identity_id: smith.identity_id,
                            reason,
                        })
                    } else {
                        None
                    }
                } else {
                    None
                }
            }
        };

        tx.commit().await?;

        if let Some(event_to_publish) = outbound {
            if let Err(err) = self.publisher.publish(event_to_publish).await {
                tracing::error!(
                    error = %err,
                    %event_id,
                    event_type,
                    "failed to publish outbound FORGE_SMITHS event after DB commit"
                );
            }
        }

        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use chrono::Utc;
    use uuid::Uuid;

    use super::*;
    use crate::app::test_fakes::{InMemoryEventPublisher, InMemoryUnitOfWork};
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
        let publisher = Arc::new(InMemoryEventPublisher::default());
        let sync = IdentitySyncService::new(uow.clone(), publisher.clone());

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
        assert_eq!(publisher.events().len(), 1);
        assert_eq!(publisher.events()[0].subject(), "forge.smiths.v1.onboarded");
        assert_eq!(
            publisher.events()[0].ctx().causation_id,
            event_id.to_string()
        );

        // Redelivering the exact same event_id must be a strict no-op.
        assert!(!sync.handle_event(event).await.unwrap());
        assert_eq!(publisher.events().len(), 1);
    }

    #[tokio::test]
    async fn created_patron_is_ignored_without_creating_smith() {
        let uow = Arc::new(InMemoryUnitOfWork::default());
        let publisher = Arc::new(InMemoryEventPublisher::default());
        let sync = IdentitySyncService::new(uow.clone(), publisher.clone());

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
        assert!(publisher.events().is_empty());
    }

    #[tokio::test]
    async fn roles_updated_promotes_and_deactivates_on_role_removal() {
        let uow = Arc::new(InMemoryUnitOfWork::default());
        let publisher = Arc::new(InMemoryEventPublisher::default());
        let sync = IdentitySyncService::new(uow.clone(), publisher.clone());

        let identity_id = Uuid::new_v4();
        sync.handle_event(InboundIdentityEvent::Created {
            ctx: ctx(Uuid::new_v4()),
            identity_id,
            email: "celebrimbor@rivendell.elf".to_string(),
            display_name: "Celebrimbor".to_string(),
            roles: vec![Role::Smith],
        })
        .await
        .unwrap();

        // Promote to master_smith
        sync.handle_event(InboundIdentityEvent::RolesUpdated {
            ctx: ctx(Uuid::new_v4()),
            identity_id,
            previous_roles: vec![Role::Smith],
            current_roles: vec![Role::MasterSmith],
        })
        .await
        .unwrap();

        let promoted = uow.get(identity_id).unwrap();
        assert_eq!(promoted.rank, Rank::Master);
        assert!(promoted.active);

        // Remove all worker roles (patron only)
        sync.handle_event(InboundIdentityEvent::RolesUpdated {
            ctx: ctx(Uuid::new_v4()),
            identity_id,
            previous_roles: vec![Role::MasterSmith],
            current_roles: vec![Role::Patron],
        })
        .await
        .unwrap();

        let removed = uow.get(identity_id).unwrap();
        assert!(!removed.active);
        assert_eq!(removed.availability, Availability::Unavailable);
        assert!(removed.deactivated_at.is_some());

        let subjects: Vec<&str> = publisher.events().iter().map(|e| e.subject()).collect();
        assert_eq!(
            subjects,
            vec![
                "forge.smiths.v1.onboarded",
                "forge.smiths.v1.profile_updated",
                "forge.smiths.v1.deactivated",
            ]
        );
    }

    #[tokio::test]
    async fn roles_updated_provisions_stub_when_patron_becomes_smith() {
        let uow = Arc::new(InMemoryUnitOfWork::default());
        let publisher = Arc::new(InMemoryEventPublisher::default());
        let sync = IdentitySyncService::new(uow.clone(), publisher.clone());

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
        assert_eq!(publisher.events().len(), 1);
        assert_eq!(publisher.events()[0].subject(), "forge.smiths.v1.onboarded");
    }

    #[tokio::test]
    async fn identity_deactivated_marks_smith_inactive_with_reason() {
        let uow = Arc::new(InMemoryUnitOfWork::default());
        let publisher = Arc::new(InMemoryEventPublisher::default());
        let sync = IdentitySyncService::new(uow.clone(), publisher.clone());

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
        match publisher.events().last().unwrap() {
            OutboundSmithEvent::Deactivated { reason, .. } => assert_eq!(reason, "Departed west"),
            other => panic!("expected Deactivated event, got {other:?}"),
        }
    }
}

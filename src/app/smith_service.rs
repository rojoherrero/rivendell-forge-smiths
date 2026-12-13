use std::sync::Arc;

use chrono::Utc;
use uuid::Uuid;

use crate::domain::errors::DomainError;
use crate::domain::events::{EventContext, OutboundSmithEvent};
use crate::domain::model::{
    normalize_specialties, Availability, Claims, ListSmithsFilter, ProfilePatch, Smith, SmithPage,
};
use crate::domain::ports::{EventPublisher, UnitOfWork};

pub struct SmithService {
    uow: Arc<dyn UnitOfWork>,
    publisher: Arc<dyn EventPublisher>,
}

impl SmithService {
    pub fn new(uow: Arc<dyn UnitOfWork>, publisher: Arc<dyn EventPublisher>) -> Self {
        Self { uow, publisher }
    }

    pub async fn list_smiths(
        &self,
        _caller: &Claims,
        mut filter: ListSmithsFilter,
    ) -> Result<SmithPage, DomainError> {
        if filter.limit == 0 {
            filter.limit = 50;
        }
        if !(1..=100).contains(&filter.limit) {
            return Err(DomainError::Validation(
                "limit must be between 1 and 100".to_string(),
            ));
        }
        if filter.offset < 0 {
            return Err(DomainError::Validation(
                "offset must be greater than or equal to 0".to_string(),
            ));
        }

        let mut tx = self.uow.begin_tx().await?;
        let page = tx.list(&filter).await?;
        Ok(page)
    }

    pub async fn get_smith(
        &self,
        _caller: &Claims,
        identity_id: Uuid,
    ) -> Result<Smith, DomainError> {
        let mut tx = self.uow.begin_tx().await?;
        tx.find_by_id(identity_id)
            .await?
            .ok_or(DomainError::NotFound)
    }

    pub async fn get_my_profile(&self, caller: &Claims) -> Result<Smith, DomainError> {
        if !caller.is_worker() {
            return Err(DomainError::Forbidden(
                "caller must hold smith or master_smith role".to_string(),
            ));
        }

        let mut tx = self.uow.begin_tx().await?;
        tx.find_by_id(caller.identity_id)
            .await?
            .ok_or(DomainError::NotFound)
    }

    pub async fn update_profile(
        &self,
        caller: &Claims,
        identity_id: Uuid,
        patch: ProfilePatch,
        correlation_id: String,
    ) -> Result<Smith, DomainError> {
        if !caller.can_manage_profiles() {
            return Err(DomainError::Forbidden(
                "only steward or master_smith can update smith profiles".to_string(),
            ));
        }

        patch.validate()?;

        let mut tx = self.uow.begin_tx().await?;
        let mut smith = tx
            .find_by_id(identity_id)
            .await?
            .ok_or(DomainError::NotFound)?;

        if !smith.active {
            return Err(DomainError::SmithInactive);
        }

        let mut changed = false;

        if let Some(display_name) = patch.display_name {
            let trimmed = display_name.trim().to_string();
            if smith.display_name != trimmed {
                smith.display_name = trimmed;
                changed = true;
            }
        }

        if let Some(rank) = patch.rank {
            if smith.rank != rank {
                smith.rank = rank;
                changed = true;
            }
        }

        let mut specialties_changed = false;
        if let Some(specialties) = patch.specialties {
            let normalized = normalize_specialties(&specialties);
            if smith.specialties != normalized {
                smith.specialties = normalized;
                specialties_changed = true;
                changed = true;
            }
        }

        if let Some(bio) = patch.bio {
            if smith.bio != bio {
                smith.bio = bio;
                changed = true;
            }
        }

        if !changed {
            return Ok(smith);
        }

        let now = Utc::now();
        smith.updated_at = now;

        tx.upsert_smith(&smith).await?;
        if specialties_changed {
            tx.replace_specialties(smith.identity_id, &smith.specialties)
                .await?;
        }
        tx.commit().await?;

        let event = OutboundSmithEvent::ProfileUpdated {
            ctx: EventContext {
                event_id: Uuid::now_v7(),
                correlation_id,
                causation_id: String::new(),
                occurred_at: now,
            },
            identity_id: smith.identity_id,
            display_name: smith.display_name.clone(),
            rank: smith.rank,
            specialties: smith.specialties.clone(),
            bio: smith.bio.clone(),
        };

        if let Err(err) = self.publisher.publish(event).await {
            tracing::error!(
                error = %err,
                identity_id = %smith.identity_id,
                "failed to publish SmithProfileUpdated event after DB commit"
            );
            return Err(DomainError::Unavailable(
                "failed to publish smith profile updated event".to_string(),
            ));
        }

        Ok(smith)
    }

    pub async fn update_availability(
        &self,
        caller: &Claims,
        identity_id: Uuid,
        availability: Availability,
        correlation_id: String,
    ) -> Result<Smith, DomainError> {
        let is_self_worker = caller.identity_id == identity_id && caller.is_worker();
        if !caller.can_manage_profiles() && !is_self_worker {
            return Err(DomainError::Forbidden(
                "only steward, master_smith, or the smith themselves can update availability"
                    .to_string(),
            ));
        }

        let mut tx = self.uow.begin_tx().await?;
        let mut smith = tx
            .find_by_id(identity_id)
            .await?
            .ok_or(DomainError::NotFound)?;

        if !smith.active {
            return Err(DomainError::SmithInactive);
        }

        if smith.availability == availability {
            return Ok(smith);
        }

        let previous = smith.availability;
        let now = Utc::now();
        smith.availability = availability;
        smith.updated_at = now;

        tx.upsert_smith(&smith).await?;
        tx.commit().await?;

        let event = OutboundSmithEvent::AvailabilityChanged {
            ctx: EventContext {
                event_id: Uuid::now_v7(),
                correlation_id,
                causation_id: String::new(),
                occurred_at: now,
            },
            identity_id: smith.identity_id,
            previous_availability: previous,
            current_availability: smith.availability,
        };

        if let Err(err) = self.publisher.publish(event).await {
            tracing::error!(
                error = %err,
                identity_id = %smith.identity_id,
                "failed to publish SmithAvailabilityChanged event after DB commit"
            );
            return Err(DomainError::Unavailable(
                "failed to publish smith availability changed event".to_string(),
            ));
        }

        Ok(smith)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use chrono::Utc;
    use uuid::Uuid;

    use super::*;
    use crate::app::test_fakes::{InMemoryEventPublisher, InMemoryUnitOfWork};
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
    async fn steward_enriches_profile_and_emits_event() {
        let uow = Arc::new(InMemoryUnitOfWork::default());
        let publisher = Arc::new(InMemoryEventPublisher::default());
        let service = SmithService::new(uow.clone(), publisher.clone());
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

        let events = publisher.events();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].subject(), "forge.smiths.v1.profile_updated");
        assert_eq!(events[0].ctx().correlation_id, "corr-1");
    }

    #[tokio::test]
    async fn noop_profile_update_emits_no_event() {
        let uow = Arc::new(InMemoryUnitOfWork::default());
        let publisher = Arc::new(InMemoryEventPublisher::default());
        let service = SmithService::new(uow.clone(), publisher.clone());
        let smith = seed_smith(&uow, true);

        let updated = service
            .update_profile(
                &claims(Uuid::new_v4(), vec![Role::MasterSmith]),
                smith.identity_id,
                ProfilePatch {
                    rank: Some(Rank::Journeyman),
                    ..Default::default()
                },
                "corr-2".to_string(),
            )
            .await
            .expect("noop should succeed");

        assert_eq!(updated.rank, Rank::Journeyman);
        assert!(publisher.events().is_empty());
    }

    #[tokio::test]
    async fn regular_smith_cannot_enrich_profile() {
        let uow = Arc::new(InMemoryUnitOfWork::default());
        let publisher = Arc::new(InMemoryEventPublisher::default());
        let service = SmithService::new(uow.clone(), publisher);
        let smith = seed_smith(&uow, true);

        let err = service
            .update_profile(
                &claims(smith.identity_id, vec![Role::Smith]),
                smith.identity_id,
                ProfilePatch {
                    rank: Some(Rank::Master),
                    ..Default::default()
                },
                "corr-3".to_string(),
            )
            .await
            .expect_err("smith should be forbidden");

        assert!(matches!(err, DomainError::Forbidden(_)));
    }

    #[tokio::test]
    async fn smith_updates_own_availability_but_not_others() {
        let uow = Arc::new(InMemoryUnitOfWork::default());
        let publisher = Arc::new(InMemoryEventPublisher::default());
        let service = SmithService::new(uow.clone(), publisher.clone());
        let smith = seed_smith(&uow, true);

        let updated = service
            .update_availability(
                &claims(smith.identity_id, vec![Role::Smith]),
                smith.identity_id,
                Availability::Forging,
                "corr-4".to_string(),
            )
            .await
            .expect("self update should succeed");
        assert_eq!(updated.availability, Availability::Forging);
        assert_eq!(publisher.events().len(), 1);
        assert_eq!(
            publisher.events()[0].subject(),
            "forge.smiths.v1.availability_changed"
        );

        let err = service
            .update_availability(
                &claims(Uuid::new_v4(), vec![Role::Smith]),
                smith.identity_id,
                Availability::Resting,
                "corr-5".to_string(),
            )
            .await
            .expect_err("other smith should be forbidden");
        assert!(matches!(err, DomainError::Forbidden(_)));
    }

    #[tokio::test]
    async fn modifying_inactive_smith_returns_conflict() {
        let uow = Arc::new(InMemoryUnitOfWork::default());
        let publisher = Arc::new(InMemoryEventPublisher::default());
        let service = SmithService::new(uow.clone(), publisher);
        let smith = seed_smith(&uow, false);

        let err = service
            .update_availability(
                &claims(Uuid::new_v4(), vec![Role::Steward]),
                smith.identity_id,
                Availability::Available,
                "corr-6".to_string(),
            )
            .await
            .expect_err("inactive smith must return conflict");

        assert!(matches!(err, DomainError::SmithInactive));
    }

    #[tokio::test]
    async fn patron_cannot_call_get_my_profile() {
        let uow = Arc::new(InMemoryUnitOfWork::default());
        let publisher = Arc::new(InMemoryEventPublisher::default());
        let service = SmithService::new(uow, publisher);

        let err = service
            .get_my_profile(&claims(Uuid::new_v4(), vec![Role::Patron]))
            .await
            .expect_err("patron should be forbidden");

        assert!(matches!(err, DomainError::Forbidden(_)));
    }
}

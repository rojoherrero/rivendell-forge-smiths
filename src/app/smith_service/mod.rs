#[cfg(test)]
mod tests;

use std::sync::Arc;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::domain::errors::DomainError;
use crate::domain::events::{EventContext, OutboundSmithEvent};
use crate::domain::model::{
    normalize_specialties, Availability, Claims, ListSmithsFilter, ProfilePatch, Smith, SmithPage,
};
use crate::domain::ports::UnitOfWork;

pub struct SmithService {
    uow: Arc<dyn UnitOfWork>,
}

impl SmithService {
    pub fn new(uow: Arc<dyn UnitOfWork>) -> Self {
        Self { uow }
    }

    pub async fn list_smiths(
        &self,
        _caller: &Claims,
        filter: ListSmithsFilter,
    ) -> Result<SmithPage, DomainError> {
        let filter = validate_list_filter(filter)?;
        let mut tx = self.uow.begin_tx().await?;
        tx.list(&filter).await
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

        let outcome = apply_profile_patch(&mut smith, patch);
        if !outcome.changed {
            return Ok(smith);
        }

        let now = Utc::now();
        smith.updated_at = now;

        tx.upsert_smith(&smith).await?;
        if outcome.specialties_changed {
            tx.replace_specialties(smith.identity_id, &smith.specialties)
                .await?;
        }

        let event = OutboundSmithEvent::ProfileUpdated {
            ctx: new_event_ctx(correlation_id, now),
            identity_id: smith.identity_id,
            display_name: smith.display_name.clone(),
            rank: smith.rank,
            specialties: smith.specialties.clone(),
            bio: smith.bio.clone(),
        };
        tx.enqueue_event(event).await?;
        tx.commit().await?;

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

        let event = OutboundSmithEvent::AvailabilityChanged {
            ctx: new_event_ctx(correlation_id, now),
            identity_id: smith.identity_id,
            previous_availability: previous,
            current_availability: smith.availability,
        };
        tx.enqueue_event(event).await?;
        tx.commit().await?;

        Ok(smith)
    }
}

struct PatchOutcome {
    changed: bool,
    specialties_changed: bool,
}

fn validate_list_filter(mut filter: ListSmithsFilter) -> Result<ListSmithsFilter, DomainError> {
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
    Ok(filter)
}

fn apply_profile_patch(smith: &mut Smith, patch: ProfilePatch) -> PatchOutcome {
    let mut changed = false;
    let mut specialties_changed = false;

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

    PatchOutcome {
        changed,
        specialties_changed,
    }
}

fn new_event_ctx(correlation_id: String, occurred_at: DateTime<Utc>) -> EventContext {
    EventContext {
        event_id: Uuid::now_v7(),
        correlation_id,
        causation_id: String::new(),
        occurred_at,
    }
}

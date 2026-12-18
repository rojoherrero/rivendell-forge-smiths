#[cfg(test)]
mod tests;

use std::sync::Arc;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::domain::errors::DomainError;
use crate::domain::events::{EventContext, InboundIdentityEvent, OutboundSmithEvent};
use crate::domain::model::{rank_from_worker_roles, Availability, Rank, Role, Smith};
use crate::domain::ports::{SmithTx, UnitOfWork};

pub struct IdentitySyncService {
    uow: Arc<dyn UnitOfWork>,
}

impl IdentitySyncService {
    pub fn new(uow: Arc<dyn UnitOfWork>) -> Self {
        Self { uow }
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

        let outbound = match event {
            InboundIdentityEvent::Created {
                identity_id,
                email,
                display_name,
                roles,
                ..
            } => {
                handle_created(
                    tx.as_mut(),
                    identity_id,
                    email,
                    display_name,
                    &roles,
                    event_id,
                    correlation_id,
                    now,
                )
                .await?
            }
            InboundIdentityEvent::RolesUpdated {
                identity_id,
                current_roles,
                ..
            } => {
                handle_roles_updated(
                    tx.as_mut(),
                    identity_id,
                    &current_roles,
                    event_id,
                    correlation_id,
                    now,
                )
                .await?
            }
            InboundIdentityEvent::Deactivated {
                identity_id,
                reason,
                ..
            } => {
                handle_deactivated(
                    tx.as_mut(),
                    identity_id,
                    reason,
                    event_id,
                    correlation_id,
                    now,
                )
                .await?
            }
        };

        if let Some(event_to_publish) = outbound {
            tx.enqueue_event(event_to_publish).await?;
        }

        tx.commit().await?;
        Ok(true)
    }
}

fn child_event_ctx(
    correlation_id: String,
    causation_event_id: Uuid,
    occurred_at: DateTime<Utc>,
) -> EventContext {
    EventContext {
        event_id: Uuid::now_v7(),
        correlation_id,
        causation_id: causation_event_id.to_string(),
        occurred_at,
    }
}

fn new_active_smith(
    identity_id: Uuid,
    email: String,
    display_name: String,
    rank: Rank,
    now: DateTime<Utc>,
) -> Smith {
    Smith {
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
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_created(
    tx: &mut dyn SmithTx,
    identity_id: Uuid,
    email: String,
    display_name: String,
    roles: &[Role],
    event_id: Uuid,
    correlation_id: String,
    now: DateTime<Utc>,
) -> Result<Option<OutboundSmithEvent>, DomainError> {
    let Some(rank) = rank_from_worker_roles(roles) else {
        return Ok(None);
    };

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
        None => new_active_smith(identity_id, email, display_name, rank, now),
    };

    tx.upsert_smith(&smith).await?;

    Ok(Some(OutboundSmithEvent::Onboarded {
        ctx: child_event_ctx(correlation_id, event_id, now),
        identity_id: smith.identity_id,
        display_name: smith.display_name,
        rank: smith.rank,
        availability: smith.availability,
    }))
}

async fn handle_roles_updated(
    tx: &mut dyn SmithTx,
    identity_id: Uuid,
    current_roles: &[Role],
    event_id: Uuid,
    correlation_id: String,
    now: DateTime<Utc>,
) -> Result<Option<OutboundSmithEvent>, DomainError> {
    let target_rank = rank_from_worker_roles(current_roles);
    let has_master = current_roles.contains(&Role::MasterSmith);

    match (tx.find_by_id(identity_id).await?, target_rank) {
        (Some(smith), Some(_)) => {
            sync_existing_worker(tx, smith, has_master, event_id, correlation_id, now).await
        }
        (Some(smith), None) => {
            deactivate_smith(
                tx,
                smith,
                "worker_roles_removed".to_string(),
                event_id,
                correlation_id,
                now,
            )
            .await
        }
        (None, Some(rank)) => {
            let short_id: String = identity_id.simple().to_string().chars().take(8).collect();
            let smith = new_active_smith(
                identity_id,
                String::new(),
                format!("Smith {short_id}"),
                rank,
                now,
            );
            tx.upsert_smith(&smith).await?;

            Ok(Some(OutboundSmithEvent::Onboarded {
                ctx: child_event_ctx(correlation_id, event_id, now),
                identity_id: smith.identity_id,
                display_name: smith.display_name,
                rank: smith.rank,
                availability: smith.availability,
            }))
        }
        (None, None) => Ok(None),
    }
}

async fn sync_existing_worker(
    tx: &mut dyn SmithTx,
    mut smith: Smith,
    has_master: bool,
    event_id: Uuid,
    correlation_id: String,
    now: DateTime<Utc>,
) -> Result<Option<OutboundSmithEvent>, DomainError> {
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

    if !changed {
        return Ok(None);
    }

    smith.updated_at = now;
    tx.upsert_smith(&smith).await?;

    Ok(Some(OutboundSmithEvent::ProfileUpdated {
        ctx: child_event_ctx(correlation_id, event_id, now),
        identity_id: smith.identity_id,
        display_name: smith.display_name,
        rank: smith.rank,
        specialties: smith.specialties,
        bio: smith.bio,
    }))
}

async fn handle_deactivated(
    tx: &mut dyn SmithTx,
    identity_id: Uuid,
    reason: String,
    event_id: Uuid,
    correlation_id: String,
    now: DateTime<Utc>,
) -> Result<Option<OutboundSmithEvent>, DomainError> {
    let Some(smith) = tx.find_by_id(identity_id).await? else {
        return Ok(None);
    };
    deactivate_smith(tx, smith, reason, event_id, correlation_id, now).await
}

async fn deactivate_smith(
    tx: &mut dyn SmithTx,
    mut smith: Smith,
    reason: String,
    event_id: Uuid,
    correlation_id: String,
    now: DateTime<Utc>,
) -> Result<Option<OutboundSmithEvent>, DomainError> {
    if !smith.active {
        return Ok(None);
    }

    smith.active = false;
    smith.availability = Availability::Unavailable;
    smith.deactivated_at = Some(now);
    smith.updated_at = now;
    tx.upsert_smith(&smith).await?;

    Ok(Some(OutboundSmithEvent::Deactivated {
        ctx: child_event_ctx(correlation_id, event_id, now),
        identity_id: smith.identity_id,
        reason,
    }))
}

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::domain::model::{Availability, Rank, Role, Specialty};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventContext {
    pub event_id: Uuid,
    pub correlation_id: String,
    pub causation_id: String,
    pub occurred_at: DateTime<Utc>,
}

/// Inbound domain events received from `FORGE_IDENTITY`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InboundIdentityEvent {
    Created {
        ctx: EventContext,
        identity_id: Uuid,
        email: String,
        display_name: String,
        roles: Vec<Role>,
    },
    RolesUpdated {
        ctx: EventContext,
        identity_id: Uuid,
        previous_roles: Vec<Role>,
        current_roles: Vec<Role>,
    },
    Deactivated {
        ctx: EventContext,
        identity_id: Uuid,
        reason: String,
    },
}

impl InboundIdentityEvent {
    pub fn ctx(&self) -> &EventContext {
        match self {
            Self::Created { ctx, .. }
            | Self::RolesUpdated { ctx, .. }
            | Self::Deactivated { ctx, .. } => ctx,
        }
    }

    pub fn event_type(&self) -> &'static str {
        match self {
            Self::Created { .. } => "forge.identity.v1.created",
            Self::RolesUpdated { .. } => "forge.identity.v1.roles_updated",
            Self::Deactivated { .. } => "forge.identity.v1.deactivated",
        }
    }
}

/// Outbound domain events emitted to `FORGE_SMITHS`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutboundSmithEvent {
    Onboarded {
        ctx: EventContext,
        identity_id: Uuid,
        display_name: String,
        rank: Rank,
        availability: Availability,
    },
    ProfileUpdated {
        ctx: EventContext,
        identity_id: Uuid,
        display_name: String,
        rank: Rank,
        specialties: Vec<Specialty>,
        bio: String,
    },
    AvailabilityChanged {
        ctx: EventContext,
        identity_id: Uuid,
        previous_availability: Availability,
        current_availability: Availability,
    },
    Deactivated {
        ctx: EventContext,
        identity_id: Uuid,
        reason: String,
    },
}

impl OutboundSmithEvent {
    pub fn subject(&self) -> &'static str {
        match self {
            Self::Onboarded { .. } => "forge.smiths.v1.onboarded",
            Self::ProfileUpdated { .. } => "forge.smiths.v1.profile_updated",
            Self::AvailabilityChanged { .. } => "forge.smiths.v1.availability_changed",
            Self::Deactivated { .. } => "forge.smiths.v1.deactivated",
        }
    }

    pub fn ctx(&self) -> &EventContext {
        match self {
            Self::Onboarded { ctx, .. }
            | Self::ProfileUpdated { ctx, .. }
            | Self::AvailabilityChanged { ctx, .. }
            | Self::Deactivated { ctx, .. } => ctx,
        }
    }
}

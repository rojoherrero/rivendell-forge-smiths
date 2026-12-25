use std::collections::BTreeSet;
use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::domain::errors::DomainError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Steward,
    MasterSmith,
    Smith,
    Patron,
}

impl Role {
    pub fn is_worker(self) -> bool {
        matches!(self, Self::Smith | Self::MasterSmith)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Claims {
    pub identity_id: Uuid,
    pub email: String,
    pub roles: Vec<Role>,
}

impl Claims {
    pub fn has_role(&self, role: Role) -> bool {
        self.roles.contains(&role)
    }

    pub fn can_manage_profiles(&self) -> bool {
        self.has_role(Role::Steward) || self.has_role(Role::MasterSmith)
    }

    pub fn is_worker(&self) -> bool {
        self.roles.iter().copied().any(Role::is_worker)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Rank {
    Apprentice,
    Journeyman,
    Master,
}

impl Rank {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Apprentice => "apprentice",
            Self::Journeyman => "journeyman",
            Self::Master => "master",
        }
    }
}

impl fmt::Display for Rank {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Rank {
    type Err = DomainError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "apprentice" => Ok(Self::Apprentice),
            "journeyman" => Ok(Self::Journeyman),
            "master" => Ok(Self::Master),
            _ => Err(DomainError::Validation(format!("invalid rank: {s}"))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Availability {
    Available,
    Forging,
    Resting,
    Unavailable,
}

impl Availability {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Available => "available",
            Self::Forging => "forging",
            Self::Resting => "resting",
            Self::Unavailable => "unavailable",
        }
    }
}

impl fmt::Display for Availability {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Availability {
    type Err = DomainError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "available" => Ok(Self::Available),
            "forging" => Ok(Self::Forging),
            "resting" => Ok(Self::Resting),
            "unavailable" => Ok(Self::Unavailable),
            _ => Err(DomainError::Validation(format!(
                "invalid availability: {s}"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Specialty {
    Blades,
    Armor,
    MithrilWork,
    Runesmithing,
    Jewelry,
    ArcheryFletching,
    Restoration,
}

impl Specialty {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Blades => "blades",
            Self::Armor => "armor",
            Self::MithrilWork => "mithril_work",
            Self::Runesmithing => "runesmithing",
            Self::Jewelry => "jewelry",
            Self::ArcheryFletching => "archery_fletching",
            Self::Restoration => "restoration",
        }
    }
}

impl fmt::Display for Specialty {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Specialty {
    type Err = DomainError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "blades" => Ok(Self::Blades),
            "armor" => Ok(Self::Armor),
            "mithril_work" => Ok(Self::MithrilWork),
            "runesmithing" => Ok(Self::Runesmithing),
            "jewelry" => Ok(Self::Jewelry),
            "archery_fletching" => Ok(Self::ArcheryFletching),
            "restoration" => Ok(Self::Restoration),
            _ => Err(DomainError::Validation(format!("invalid specialty: {s}"))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Smith {
    pub identity_id: Uuid,
    pub email: String,
    pub display_name: String,
    pub rank: Rank,
    pub availability: Availability,
    pub active: bool,
    pub specialties: Vec<Specialty>,
    pub bio: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub deactivated_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Default)]
pub struct ListSmithsFilter {
    pub active: Option<bool>,
    pub rank: Option<Rank>,
    pub availability: Option<Availability>,
    pub specialty: Option<Specialty>,
    pub limit: i64,
    pub offset: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SmithPage {
    pub items: Vec<Smith>,
    pub total: i64,
}

#[derive(Debug, Clone, Default)]
pub struct ProfilePatch {
    pub display_name: Option<String>,
    pub rank: Option<Rank>,
    pub specialties: Option<Vec<Specialty>>,
    pub bio: Option<String>,
}

impl ProfilePatch {
    pub fn is_empty(&self) -> bool {
        self.display_name.is_none()
            && self.rank.is_none()
            && self.specialties.is_none()
            && self.bio.is_none()
    }

    pub fn validate(&self) -> Result<(), DomainError> {
        if self.is_empty() {
            return Err(DomainError::Validation(
                "at least one field must be provided".to_string(),
            ));
        }

        if let Some(ref name) = self.display_name {
            let trimmed = name.trim();
            if trimmed.is_empty() || trimmed.chars().count() > 120 {
                return Err(DomainError::Validation(
                    "display_name must be between 1 and 120 characters".to_string(),
                ));
            }
        }

        if let Some(ref bio) = self.bio {
            if bio.chars().count() > 500 {
                return Err(DomainError::Validation(
                    "bio must be at most 500 characters".to_string(),
                ));
            }
        }

        Ok(())
    }
}

/// Deduplicates and canonically sorts specialties for deterministic storage & comparisons.
pub fn normalize_specialties(specialties: &[Specialty]) -> Vec<Specialty> {
    let set: BTreeSet<Specialty> = specialties.iter().copied().collect();
    set.into_iter().collect()
}

/// Computes the initial rank derived from identity RBAC roles.
pub fn rank_from_worker_roles(roles: &[Role]) -> Option<Rank> {
    if roles.contains(&Role::MasterSmith) {
        Some(Rank::Master)
    } else if roles.contains(&Role::Smith) {
        Some(Rank::Journeyman)
    } else {
        None
    }
}

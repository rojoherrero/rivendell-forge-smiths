use std::str::FromStr;

use axum::http::HeaderMap;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::adapter::http::error::ApiError;
use crate::domain::errors::DomainError;
use crate::domain::model::{Availability, ListSmithsFilter, ProfilePatch, Rank, Specialty};

#[derive(Serialize)]
pub struct HealthResponse {
    pub status: &'static str,
}

#[derive(Debug, Deserialize)]
pub struct ListSmithsQuery {
    pub active: Option<String>,
    pub rank: Option<String>,
    pub availability: Option<String>,
    pub specialty: Option<String>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

impl ListSmithsQuery {
    pub fn into_filter(self, req_id: &Option<String>) -> Result<ListSmithsFilter, ApiError> {
        let active = match self.active.as_deref() {
            None => None,
            Some("true") => Some(true),
            Some("false") => Some(false),
            Some(other) => {
                return Err(ApiError::new(
                    DomainError::Validation(format!("invalid active filter: {other}")),
                    req_id.clone(),
                ))
            }
        };

        let rank = self
            .rank
            .as_deref()
            .map(|raw| Rank::from_str(raw).map_err(|e| ApiError::new(e, req_id.clone())))
            .transpose()?;

        let availability = self
            .availability
            .as_deref()
            .map(|raw| Availability::from_str(raw).map_err(|e| ApiError::new(e, req_id.clone())))
            .transpose()?;

        let specialty = self
            .specialty
            .as_deref()
            .map(|raw| Specialty::from_str(raw).map_err(|e| ApiError::new(e, req_id.clone())))
            .transpose()?;

        Ok(ListSmithsFilter {
            active,
            rank,
            availability,
            specialty,
            limit: self.limit.unwrap_or(50),
            offset: self.offset.unwrap_or(0),
        })
    }
}

#[derive(Debug, Deserialize)]
pub struct UpdateSmithProfileBody {
    pub display_name: Option<String>,
    pub rank: Option<Rank>,
    pub specialties: Option<Vec<Specialty>>,
    pub bio: Option<String>,
}

impl From<UpdateSmithProfileBody> for ProfilePatch {
    fn from(body: UpdateSmithProfileBody) -> Self {
        Self {
            display_name: body.display_name,
            rank: body.rank,
            specialties: body.specialties,
            bio: body.bio,
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct UpdateAvailabilityBody {
    pub availability: Availability,
}

pub fn header_request_id(headers: &HeaderMap) -> Option<String> {
    headers
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(ToOwned::to_owned)
}

pub fn parse_uuid(raw: &str, req_id: &Option<String>) -> Result<Uuid, ApiError> {
    Uuid::parse_str(raw).map_err(|_| {
        ApiError::new(
            DomainError::Validation("invalid identity_id uuid".to_string()),
            req_id.clone(),
        )
    })
}

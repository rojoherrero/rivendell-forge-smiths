use std::collections::HashMap;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use sqlx::{FromRow, Postgres, QueryBuilder};
use uuid::Uuid;

use crate::domain::errors::DomainError;
use crate::domain::model::{Availability, ListSmithsFilter, Rank, Smith, Specialty};

#[derive(FromRow)]
pub(crate) struct SmithRow {
    pub identity_id: Uuid,
    pub email: String,
    pub display_name: String,
    pub rank: String,
    pub availability: String,
    pub active: bool,
    pub bio: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub deactivated_at: Option<DateTime<Utc>>,
}

#[derive(FromRow)]
pub(crate) struct SpecialtyRow {
    pub identity_id: Uuid,
    pub specialty: String,
}

impl SmithRow {
    pub(crate) fn into_domain(self, specialties: Vec<Specialty>) -> Result<Smith, DomainError> {
        let rank = Rank::from_str(&self.rank)
            .map_err(|e| DomainError::Internal(format!("corrupt rank in db: {e}")))?;
        let availability = Availability::from_str(&self.availability)
            .map_err(|e| DomainError::Internal(format!("corrupt availability in db: {e}")))?;

        Ok(Smith {
            identity_id: self.identity_id,
            email: self.email,
            display_name: self.display_name,
            rank,
            availability,
            active: self.active,
            specialties,
            bio: self.bio,
            created_at: self.created_at,
            updated_at: self.updated_at,
            deactivated_at: self.deactivated_at,
        })
    }
}

pub(crate) fn parse_specialties(raw_rows: Vec<(String,)>) -> Result<Vec<Specialty>, DomainError> {
    let mut specialties = Vec::with_capacity(raw_rows.len());
    for (raw,) in raw_rows {
        specialties.push(
            Specialty::from_str(&raw)
                .map_err(|e| DomainError::Internal(format!("corrupt specialty in db: {e}")))?,
        );
    }
    specialties.sort();
    Ok(specialties)
}

pub(crate) fn hydrate_smiths(
    rows: Vec<SmithRow>,
    spec_rows: Vec<SpecialtyRow>,
) -> Result<Vec<Smith>, DomainError> {
    let mut specs_by_id: HashMap<Uuid, Vec<Specialty>> = HashMap::new();
    for row in spec_rows {
        let spec = Specialty::from_str(&row.specialty)
            .map_err(|e| DomainError::Internal(format!("corrupt specialty in db: {e}")))?;
        specs_by_id.entry(row.identity_id).or_default().push(spec);
    }

    let mut items = Vec::with_capacity(rows.len());
    for row in rows {
        let mut specs = specs_by_id.remove(&row.identity_id).unwrap_or_default();
        specs.sort();
        items.push(row.into_domain(specs)?);
    }
    Ok(items)
}

pub(crate) fn push_list_filters<'a>(
    qb: &mut QueryBuilder<'a, Postgres>,
    filter: &'a ListSmithsFilter,
) {
    let mut has_where = false;
    let mut sep = |qb: &mut QueryBuilder<'a, Postgres>| {
        if has_where {
            qb.push(" AND ");
        } else {
            qb.push(" WHERE ");
            has_where = true;
        }
    };

    if let Some(active) = filter.active {
        sep(qb);
        qb.push("s.active = ").push_bind(active);
    }

    if let Some(rank) = filter.rank {
        sep(qb);
        qb.push("s.rank = ").push_bind(rank.as_str());
    }

    if let Some(availability) = filter.availability {
        sep(qb);
        qb.push("s.availability = ")
            .push_bind(availability.as_str());
    }

    if let Some(specialty) = filter.specialty {
        sep(qb);
        qb.push(
            "EXISTS (SELECT 1 FROM smith_specialties sp WHERE sp.identity_id = s.identity_id AND sp.specialty = ",
        )
        .push_bind(specialty.as_str())
        .push(")");
    }
}

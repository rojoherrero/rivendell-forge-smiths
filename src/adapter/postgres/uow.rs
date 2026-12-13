use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sqlx::{FromRow, PgPool, Postgres, QueryBuilder, Transaction};
use tokio::sync::Notify;
use uuid::Uuid;

use crate::adapter::nats::codec::encode_smith_event;
use crate::domain::errors::DomainError;
use crate::domain::events::OutboundSmithEvent;
use crate::domain::model::{Availability, ListSmithsFilter, Rank, Smith, SmithPage, Specialty};
use crate::domain::ports::{SmithTx, UnitOfWork};

pub struct PostgresUnitOfWork {
    pool: PgPool,
    outbox_notify: Option<Arc<Notify>>,
}

impl PostgresUnitOfWork {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            outbox_notify: None,
        }
    }

    pub fn with_outbox_notify(pool: PgPool, outbox_notify: Arc<Notify>) -> Self {
        Self {
            pool,
            outbox_notify: Some(outbox_notify),
        }
    }
}

#[async_trait]
impl UnitOfWork for PostgresUnitOfWork {
    async fn begin_tx(&self) -> Result<Box<dyn SmithTx>, DomainError> {
        let tx = self
            .pool
            .begin()
            .await
            .map_err(|e| DomainError::Internal(format!("begin postgres tx: {e}")))?;

        Ok(Box::new(PostgresTx {
            tx,
            outbox_notify: self.outbox_notify.clone(),
            enqueued: false,
        }))
    }
}

struct PostgresTx {
    tx: Transaction<'static, Postgres>,
    outbox_notify: Option<Arc<Notify>>,
    enqueued: bool,
}

#[derive(FromRow)]
struct SmithRow {
    identity_id: Uuid,
    email: String,
    display_name: String,
    rank: String,
    availability: String,
    active: bool,
    bio: String,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
    deactivated_at: Option<DateTime<Utc>>,
}

#[derive(FromRow)]
struct SpecialtyRow {
    identity_id: Uuid,
    specialty: String,
}

impl SmithRow {
    fn into_domain(self, specialties: Vec<Specialty>) -> Result<Smith, DomainError> {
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

fn push_list_filters<'a>(qb: &mut QueryBuilder<'a, Postgres>, filter: &'a ListSmithsFilter) {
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

#[async_trait]
impl SmithTx for PostgresTx {
    async fn mark_event_processed(
        &mut self,
        event_id: Uuid,
        event_type: &str,
        processed_at: DateTime<Utc>,
    ) -> Result<bool, DomainError> {
        let inserted: Option<(Uuid,)> = sqlx::query_as(
            "INSERT INTO processed_events (event_id, event_type, processed_at)
             VALUES ($1, $2, $3)
             ON CONFLICT (event_id) DO NOTHING
             RETURNING event_id",
        )
        .bind(event_id)
        .bind(event_type)
        .bind(processed_at)
        .fetch_optional(&mut *self.tx)
        .await
        .map_err(|e| DomainError::Internal(format!("mark_event_processed: {e}")))?;

        Ok(inserted.is_some())
    }

    async fn find_by_id(&mut self, identity_id: Uuid) -> Result<Option<Smith>, DomainError> {
        let row: Option<SmithRow> = sqlx::query_as(
            "SELECT identity_id, email, display_name, rank, availability, active, bio,
                    created_at, updated_at, deactivated_at
             FROM smiths
             WHERE identity_id = $1",
        )
        .bind(identity_id)
        .fetch_optional(&mut *self.tx)
        .await
        .map_err(|e| DomainError::Internal(format!("find_by_id smith: {e}")))?;

        let Some(smith_row) = row else {
            return Ok(None);
        };

        let spec_rows: Vec<(String,)> = sqlx::query_as(
            "SELECT specialty
             FROM smith_specialties
             WHERE identity_id = $1
             ORDER BY specialty ASC",
        )
        .bind(identity_id)
        .fetch_all(&mut *self.tx)
        .await
        .map_err(|e| DomainError::Internal(format!("find_by_id specialties: {e}")))?;

        let mut specialties = Vec::with_capacity(spec_rows.len());
        for (raw,) in spec_rows {
            specialties.push(
                Specialty::from_str(&raw)
                    .map_err(|e| DomainError::Internal(format!("corrupt specialty in db: {e}")))?,
            );
        }
        specialties.sort();

        Ok(Some(smith_row.into_domain(specialties)?))
    }

    async fn list(&mut self, filter: &ListSmithsFilter) -> Result<SmithPage, DomainError> {
        let mut count_qb: QueryBuilder<'_, Postgres> =
            QueryBuilder::new("SELECT COUNT(*) FROM smiths s");
        push_list_filters(&mut count_qb, filter);

        let (total,): (i64,) = count_qb
            .build_query_as()
            .fetch_one(&mut *self.tx)
            .await
            .map_err(|e| DomainError::Internal(format!("count smiths: {e}")))?;

        if total == 0 {
            return Ok(SmithPage {
                items: Vec::new(),
                total: 0,
            });
        }

        let mut list_qb: QueryBuilder<'_, Postgres> = QueryBuilder::new(
            "SELECT s.identity_id, s.email, s.display_name, s.rank, s.availability,
                    s.active, s.bio, s.created_at, s.updated_at, s.deactivated_at
             FROM smiths s",
        );
        push_list_filters(&mut list_qb, filter);
        list_qb
            .push(" ORDER BY s.created_at ASC, s.identity_id ASC LIMIT ")
            .push_bind(filter.limit)
            .push(" OFFSET ")
            .push_bind(filter.offset);

        let rows: Vec<SmithRow> = list_qb
            .build_query_as()
            .fetch_all(&mut *self.tx)
            .await
            .map_err(|e| DomainError::Internal(format!("list smiths: {e}")))?;

        let ids: Vec<Uuid> = rows.iter().map(|r| r.identity_id).collect();
        let spec_rows: Vec<SpecialtyRow> = sqlx::query_as(
            "SELECT identity_id, specialty
             FROM smith_specialties
             WHERE identity_id = ANY($1)
             ORDER BY specialty ASC",
        )
        .bind(&ids)
        .fetch_all(&mut *self.tx)
        .await
        .map_err(|e| DomainError::Internal(format!("list specialties: {e}")))?;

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

        Ok(SmithPage { items, total })
    }

    async fn upsert_smith(&mut self, smith: &Smith) -> Result<(), DomainError> {
        sqlx::query(
            "INSERT INTO smiths (
                identity_id, email, display_name, rank, availability,
                active, bio, created_at, updated_at, deactivated_at
             )
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
             ON CONFLICT (identity_id) DO UPDATE SET
                email = EXCLUDED.email,
                display_name = EXCLUDED.display_name,
                rank = EXCLUDED.rank,
                availability = EXCLUDED.availability,
                active = EXCLUDED.active,
                bio = EXCLUDED.bio,
                updated_at = EXCLUDED.updated_at,
                deactivated_at = EXCLUDED.deactivated_at",
        )
        .bind(smith.identity_id)
        .bind(&smith.email)
        .bind(&smith.display_name)
        .bind(smith.rank.as_str())
        .bind(smith.availability.as_str())
        .bind(smith.active)
        .bind(&smith.bio)
        .bind(smith.created_at)
        .bind(smith.updated_at)
        .bind(smith.deactivated_at)
        .execute(&mut *self.tx)
        .await
        .map_err(|e| DomainError::Internal(format!("upsert_smith: {e}")))?;

        Ok(())
    }

    async fn replace_specialties(
        &mut self,
        identity_id: Uuid,
        specialties: &[Specialty],
    ) -> Result<(), DomainError> {
        sqlx::query("DELETE FROM smith_specialties WHERE identity_id = $1")
            .bind(identity_id)
            .execute(&mut *self.tx)
            .await
            .map_err(|e| DomainError::Internal(format!("delete specialties: {e}")))?;

        for specialty in specialties {
            sqlx::query(
                "INSERT INTO smith_specialties (identity_id, specialty)
                 VALUES ($1, $2)
                 ON CONFLICT DO NOTHING",
            )
            .bind(identity_id)
            .bind(specialty.as_str())
            .execute(&mut *self.tx)
            .await
            .map_err(|e| DomainError::Internal(format!("insert specialty: {e}")))?;
        }

        Ok(())
    }

    async fn enqueue_event(&mut self, event: OutboundSmithEvent) -> Result<(), DomainError> {
        let subject = event.subject();
        let ctx = event.ctx();
        let payload = encode_smith_event(&event);

        sqlx::query(
            "INSERT INTO outbox_events (
                event_id, subject, correlation_id, payload, created_at, next_attempt_at
             )
             VALUES ($1, $2, $3, $4, $5, $5)",
        )
        .bind(ctx.event_id)
        .bind(subject)
        .bind(&ctx.correlation_id)
        .bind(&payload)
        .bind(ctx.occurred_at)
        .execute(&mut *self.tx)
        .await
        .map_err(|e| DomainError::Internal(format!("enqueue outbox event {subject}: {e}")))?;

        self.enqueued = true;
        Ok(())
    }

    async fn commit(self: Box<Self>) -> Result<(), DomainError> {
        self.tx
            .commit()
            .await
            .map_err(|e| DomainError::Internal(format!("commit postgres tx: {e}")))?;

        if self.enqueued {
            if let Some(notify) = self.outbox_notify {
                notify.notify_one();
            }
        }
        Ok(())
    }
}

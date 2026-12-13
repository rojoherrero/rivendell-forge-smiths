use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::domain::errors::DomainError;
use crate::domain::events::OutboundSmithEvent;
use crate::domain::model::{ListSmithsFilter, Smith, SmithPage, Specialty};
use crate::domain::ports::{EventPublisher, SmithTx, UnitOfWork};

#[derive(Default, Clone)]
struct State {
    smiths: HashMap<Uuid, Smith>,
    processed_events: HashSet<Uuid>,
}

#[derive(Default)]
pub struct InMemoryUnitOfWork {
    state: Arc<Mutex<State>>,
}

impl InMemoryUnitOfWork {
    pub fn seed(&self, smith: Smith) {
        self.state
            .lock()
            .unwrap()
            .smiths
            .insert(smith.identity_id, smith);
    }

    pub fn get(&self, identity_id: Uuid) -> Option<Smith> {
        self.state.lock().unwrap().smiths.get(&identity_id).cloned()
    }
}

struct InMemoryTx {
    shared: Arc<Mutex<State>>,
    working: State,
}

#[async_trait]
impl SmithTx for InMemoryTx {
    async fn mark_event_processed(
        &mut self,
        event_id: Uuid,
        _event_type: &str,
        _processed_at: DateTime<Utc>,
    ) -> Result<bool, DomainError> {
        Ok(self.working.processed_events.insert(event_id))
    }

    async fn find_by_id(&mut self, identity_id: Uuid) -> Result<Option<Smith>, DomainError> {
        Ok(self.working.smiths.get(&identity_id).cloned())
    }

    async fn list(&mut self, filter: &ListSmithsFilter) -> Result<SmithPage, DomainError> {
        let mut items: Vec<Smith> = self
            .working
            .smiths
            .values()
            .filter(|s| filter.active.is_none_or(|a| s.active == a))
            .filter(|s| filter.rank.is_none_or(|r| s.rank == r))
            .filter(|s| filter.availability.is_none_or(|a| s.availability == a))
            .filter(|s| {
                filter
                    .specialty
                    .is_none_or(|sp| s.specialties.contains(&sp))
            })
            .cloned()
            .collect();

        items.sort_by_key(|s| (s.created_at, s.identity_id));
        let total = items.len() as i64;
        let offset = filter.offset.max(0) as usize;
        let limit = filter.limit.max(0) as usize;
        let page = items.into_iter().skip(offset).take(limit).collect();

        Ok(SmithPage { items: page, total })
    }

    async fn upsert_smith(&mut self, smith: &Smith) -> Result<(), DomainError> {
        self.working.smiths.insert(smith.identity_id, smith.clone());
        Ok(())
    }

    async fn replace_specialties(
        &mut self,
        identity_id: Uuid,
        specialties: &[Specialty],
    ) -> Result<(), DomainError> {
        if let Some(smith) = self.working.smiths.get_mut(&identity_id) {
            smith.specialties = specialties.to_vec();
        }
        Ok(())
    }

    async fn commit(self: Box<Self>) -> Result<(), DomainError> {
        *self.shared.lock().unwrap() = self.working;
        Ok(())
    }
}

#[async_trait]
impl UnitOfWork for InMemoryUnitOfWork {
    async fn begin_tx(&self) -> Result<Box<dyn SmithTx>, DomainError> {
        let snapshot = self.state.lock().unwrap().clone();
        Ok(Box::new(InMemoryTx {
            shared: Arc::clone(&self.state),
            working: snapshot,
        }))
    }
}

#[derive(Default)]
pub struct InMemoryEventPublisher {
    events: Mutex<Vec<OutboundSmithEvent>>,
}

impl InMemoryEventPublisher {
    pub fn events(&self) -> Vec<OutboundSmithEvent> {
        self.events.lock().unwrap().clone()
    }
}

#[async_trait]
impl EventPublisher for InMemoryEventPublisher {
    async fn publish(&self, event: OutboundSmithEvent) -> Result<(), DomainError> {
        self.events.lock().unwrap().push(event);
        Ok(())
    }
}

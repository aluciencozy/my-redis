use std::{
    collections::{HashMap, VecDeque},
    time::Instant,
};

use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub(super) enum DatabaseError {
    #[error("wrong type")]
    WrongType,

    #[error("list length out of range")]
    ListLengthOutOfRange,
}

enum Value {
    String(Vec<u8>),
    List(VecDeque<Vec<u8>>),
}

pub(super) enum ListEnd {
    Front,
    Back,
}

struct Entry {
    value: Value,
    expires_at: Option<Instant>,
}

#[derive(Default)]
pub(crate) struct Database {
    entries: HashMap<Vec<u8>, Entry>,
}

impl Database {
    pub(crate) fn new() -> Self {
        Self {
            entries: HashMap::new(),
        }
    }

    fn get(&mut self, key: &[u8]) -> Option<&Entry> {
        self.remove_if_expired(key);
        self.entries.get(key)
    }

    fn get_mut(&mut self, key: &[u8]) -> Option<&mut Entry> {
        self.remove_if_expired(key);
        self.entries.get_mut(key)
    }

    pub(super) fn set_string(&mut self, key: Vec<u8>, value: Vec<u8>, expires_at: Option<Instant>) {
        self.entries.insert(
            key,
            Entry {
                value: Value::String(value),
                expires_at,
            },
        );
    }

    pub(super) fn get_string(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, DatabaseError> {
        match self.get(key).map(|entry| &entry.value) {
            Some(Value::String(value)) => Ok(Some(value.clone())),
            Some(Value::List(_)) => Err(DatabaseError::WrongType),
            None => Ok(None),
        }
    }

    pub(crate) fn pop_front(
        &mut self,
        key: &[u8],
        count: usize,
    ) -> Result<Option<Vec<Vec<u8>>>, DatabaseError> {
        let Some(entry) = self.get_mut(key) else {
            return Ok(None);
        };

        let Value::List(list) = &mut entry.value else {
            return Err(DatabaseError::WrongType);
        };

        let count = count.min(list.len());
        let items = list.drain(..count).collect();

        if list.is_empty() {
            self.entries.remove(key);
        }

        Ok(Some(items))
    }

    pub(crate) fn list_len(&mut self, key: &[u8]) -> Result<usize, DatabaseError> {
        match self.get(key) {
            Some(entry) => match &entry.value {
                Value::List(list) => Ok(list.len()),
                _ => Err(DatabaseError::WrongType),
            },
            None => Ok(0),
        }
    }

    pub(super) fn list_range(
        &mut self,
        key: &[u8],
        start: isize,
        stop: isize,
    ) -> Result<Vec<Vec<u8>>, DatabaseError> {
        let Some(entry) = self.get(key) else {
            return Ok(Vec::new());
        };
        let Value::List(list) = &entry.value else {
            return Err(DatabaseError::WrongType);
        };

        let len = isize::try_from(list.len()).map_err(|_| DatabaseError::ListLengthOutOfRange)?;

        let start = if start < 0 {
            (len + start).max(0)
        } else {
            start
        };

        let stop = if stop < 0 { len + stop } else { stop };

        if start >= len || stop < 0 || start > stop {
            return Ok(Vec::new());
        }

        let stop = stop.min(len - 1);

        Ok(list
            .range(start as usize..=stop as usize)
            .cloned()
            .collect())
    }

    pub(super) fn push_list(
        &mut self,
        key: Vec<u8>,
        items: Vec<Vec<u8>>,
        end: ListEnd,
    ) -> Result<usize, DatabaseError> {
        self.remove_if_expired(&key);

        let entry = self.entries.entry(key).or_insert_with(|| Entry {
            value: Value::List(VecDeque::new()),
            expires_at: None,
        });

        let Value::List(list) = &mut entry.value else {
            return Err(DatabaseError::WrongType);
        };

        for item in items {
            match end {
                ListEnd::Front => list.push_front(item),
                ListEnd::Back => list.push_back(item),
            }
        }

        Ok(list.len())
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn remove_if_expired(&mut self, key: &[u8]) {
        let expired = self.entries.get(key).is_some_and(|entry| {
            entry
                .expires_at
                .is_some_and(|expiry| Instant::now() >= expiry)
        });

        if expired {
            self.entries.remove(key);
        }
    }
}

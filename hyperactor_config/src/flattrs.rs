/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Flat attribute storage for message headers.
//!
//! This module provides `Flattrs`, a type optimized for message passing scenarios
//! where headers are often forwarded without inspection. It uses a single contiguous
//! buffer with inline entry lengths for efficient zero-copy passthrough.
//!
//! # Wire Format
//!
//! ```text
//! ┌─────────────┬──────────────────────────────────────────────────┐
//! │ num_entries │ entries...                                       │
//! │ (u16)       │ (key_hash: u64, len: u32, value: [u8])...          │
//! └─────────────┴──────────────────────────────────────────────────┘
//! ```
//!
//! Each entry is self-describing with its length inline, allowing linear scan
//! without a separate index section.
//!
//! - Key IDs are FNV-1a hashes of key names (stable, computed at compile time)
//! - Uses linear search (optimal for typical small header counts of 2-5 entries)
//!
//! # Design Benefits
//!
//! - **Zero-copy passthrough**: Forward the entire buffer without parsing
//! - **Zero-copy serialization**: Uses `Part` for zero-copy through multipart codec
//! - **Simple implementation**: No mode switching, just a single buffer
//! - **Compact wire format**: u64 key IDs instead of string names
//!
//! # Example
//!
//! ```ignore
//! use hyperactor_config::flattrs::Flattrs;
//! use hyperactor_config::attrs::declare_attrs;
//!
//! declare_attrs! {
//!     pub attr TIMESTAMP: u64;
//!     pub attr REQUEST_ID: String;
//! }
//!
//! let mut headers = Flattrs::new();
//! headers.set(TIMESTAMP, 1234567890u64);
//! headers.set(REQUEST_ID, "req-123".to_string());
//!
//! // Lazy deserialization on access
//! let ts: Option<u64> = headers.get(TIMESTAMP);
//! ```

use bytes::Bytes;
use bytes::BytesMut;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_multipart::Part;

use crate::attrs::AttrValue;
use crate::attrs::Attrs;
use crate::attrs::Key;

/// Header size: num_entries as u16
const HEADER_SIZE: usize = 2;

/// Entry header size: key_hash (u64) + len (u32) = 12 bytes
const ENTRY_HEADER_SIZE: usize = 12;

/// Flat attribute storage for message headers.
///
/// Uses a single contiguous buffer with inline entry lengths.
/// Each entry is `[key_hash: u64][len: u32][value: bytes]`.
/// Linear scan is used for lookup, which is optimal for small N.
#[derive(Clone)]
pub struct Flattrs {
    /// The buffer containing all entries.
    /// Format: [num_entries: u16][entries...]
    /// Each entry: [key_hash: u64][len: u32][value: bytes]
    buffer: BytesMut,
}

impl Default for Flattrs {
    fn default() -> Self {
        Self::new()
    }
}

/// A structural error in an encoded [`Flattrs`] buffer.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum FlattrsValidationError {
    /// The buffer does not contain the complete entry-count header.
    #[error("flattrs buffer is missing its entry-count header")]
    MissingHeader,

    /// The header count does not match the complete entries in the buffer.
    #[error("flattrs declares {declared} entries but contains {parsed} complete entries")]
    EntryCountMismatch {
        /// The entry count stored in the header.
        declared: usize,
        /// The number of complete entries parsed from the buffer.
        parsed: usize,
    },

    /// Bytes remain after the declared entries.
    #[error("flattrs buffer has {trailing} trailing bytes")]
    TrailingBytes {
        /// The number of bytes after the declared entries.
        trailing: usize,
    },
}

impl Flattrs {
    /// Create a new empty Flattrs.
    pub fn new() -> Self {
        let mut buffer = BytesMut::with_capacity(HEADER_SIZE);
        buffer.extend_from_slice(&0u16.to_le_bytes());
        Self { buffer }
    }

    /// Create from a `Part`.
    pub fn from_part(part: Part) -> Self {
        Self {
            buffer: BytesMut::from(part.into_bytes().as_ref()),
        }
    }

    /// Convert to wire format for transmission.
    ///
    /// Returns a [`Part`] for zero-copy serialization through the multipart codec.
    pub fn to_part(&self) -> Part {
        Part::from(Bytes::copy_from_slice(&self.buffer))
    }

    /// Return the encoded buffer length without copying it.
    pub fn encoded_len(&self) -> usize {
        self.buffer.len()
    }

    /// Validate the private wire structure without interpreting entry values.
    ///
    /// This checks for a complete count header, the declared number of complete
    /// entries, and exact buffer consumption. Callers may layer additional
    /// policy such as key uniqueness or size bounds on top.
    pub fn validate_wire(&self) -> Result<(), FlattrsValidationError> {
        if self.buffer.len() < HEADER_SIZE {
            return Err(FlattrsValidationError::MissingHeader);
        }

        let declared = self.len();
        let mut parsed = 0;
        let mut parsed_bytes = HEADER_SIZE;
        for (_, value) in self.iter() {
            parsed += 1;
            parsed_bytes += ENTRY_HEADER_SIZE + value.len();
        }
        if parsed != declared {
            return Err(FlattrsValidationError::EntryCountMismatch { declared, parsed });
        }
        if parsed_bytes != self.buffer.len() {
            return Err(FlattrsValidationError::TrailingBytes {
                trailing: self.buffer.len().saturating_sub(parsed_bytes),
            });
        }
        Ok(())
    }

    /// Serialize a value and store it.
    ///
    /// If the key already exists:
    /// - Same size value: overwrite in place (no shifting)
    /// - Different size: remove old entry and append new one
    pub fn set<T: Serialize>(&mut self, key: Key<T>, value: T) {
        let key_hash = key.key_hash();
        let serialized = bincode::serde::encode_to_vec(&value, bincode::config::legacy())
            .expect("serialization failed");
        self.set_serialized(key_hash, &serialized);
    }

    /// Set an entry by its `(key_hash, serialized_value)` pair,
    /// replacing any existing entry under the same `key_hash`.
    /// Collision semantics match [`set`](Self::set): in-place
    /// overwrite when the new value is the same size, otherwise
    /// compact-and-append. A later write under the same key hash is
    /// the value returned by [`get`](Self::get).
    ///
    /// This is the lower-level companion to the typed
    /// [`set`](Self::set) API,
    /// intended for callers that already have a key hash and
    /// pre-serialized bytes in hand — for example, copying
    /// entries across `Flattrs` buffers without re-deserializing,
    /// or stamping typed `Attrs` entries through a crate boundary
    /// where the concrete `Key<T>` is out of scope. Most callers
    /// should prefer [`set`](Self::set).
    pub fn set_serialized(&mut self, key_hash: u64, serialized: &[u8]) {
        // If key exists, either overwrite in place or compact + append.
        if let Some((offset, old_len)) = self.find_entry_location(key_hash) {
            if serialized.len() == old_len {
                // Same size - overwrite value in place
                let value_start = offset + ENTRY_HEADER_SIZE;
                self.buffer[value_start..value_start + old_len].copy_from_slice(serialized);
                return;
            }

            // Different size - remove old entry by shifting
            let entry_size = ENTRY_HEADER_SIZE + old_len;
            let end = offset + entry_size;

            if end < self.buffer.len() {
                self.buffer.copy_within(end.., offset);
            }
            self.buffer.truncate(self.buffer.len() - entry_size);

            // Decrement entry count since `self.append_entry` will increment it
            let count = self.len();
            self.buffer[0..2].copy_from_slice(&((count - 1) as u16).to_le_bytes());
        }

        self.append_entry(key_hash, serialized);
    }

    /// Get a value, deserializing from the buffer.
    ///
    /// Uses linear search which is optimal for the typical small
    /// number of headers (2-5 entries).
    pub fn get<T: AttrValue + DeserializeOwned>(&self, key: Key<T>) -> Option<T> {
        let key_hash = key.key_hash();
        let value_bytes = self.find_value(key_hash)?;
        bincode::serde::decode_from_slice(value_bytes, bincode::config::legacy())
            .map(|(v, _)| v)
            .ok()
    }

    /// Check if a key exists.
    #[inline]
    pub fn contains_key<T>(&self, key: Key<T>) -> bool {
        self.find_value(key.key_hash()).is_some()
    }

    /// Returns true if empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns the number of entries.
    #[inline]
    pub fn len(&self) -> usize {
        if self.buffer.len() < HEADER_SIZE {
            return 0;
        }
        u16::from_le_bytes([self.buffer[0], self.buffer[1]]) as usize
    }

    /// Convert from an existing Attrs by serializing all values.
    pub fn from_attrs(attrs: &Attrs) -> Self {
        let mut flattrs = Self::new();
        for (name, value) in attrs.iter() {
            let key_hash = crate::attrs::fnv1a_hash(name.as_bytes());
            let serialized = value.serialize_bincode();
            flattrs.append_entry(key_hash, &serialized);
        }
        flattrs
    }

    /// Iterate over all entries as `(key_hash, value_bytes)` pairs.
    ///
    /// The byte slice is borrowed from the buffer — the caller must
    /// not hold the returned slice across a mutation of this
    /// `Flattrs`. Intended for generic copy paths that need to
    /// transfer entries without knowing their typed schema (e.g.
    /// filter-and-copy helpers keyed by meta marker). Callers that
    /// need typed access should use the typed [`get`](Self::get) API.
    pub fn iter(&self) -> FlattrsIter<'_> {
        FlattrsIter {
            buffer: &self.buffer,
            remaining: self.len(),
            offset: HEADER_SIZE,
        }
    }

    /// Find the value bytes for a given key_hash by scanning entries.
    fn find_value(&self, key_hash: u64) -> Option<&[u8]> {
        if self.buffer.len() < HEADER_SIZE {
            return None;
        }

        let num_entries = u16::from_le_bytes([self.buffer[0], self.buffer[1]]) as usize;
        let mut offset = HEADER_SIZE;

        for _ in 0..num_entries {
            if offset + ENTRY_HEADER_SIZE > self.buffer.len() {
                return None;
            }

            let entry_key_hash =
                u64::from_le_bytes(self.buffer[offset..offset + 8].try_into().unwrap_or([0; 8]));
            let entry_len = u32::from_le_bytes(
                self.buffer[offset + 8..offset + 12]
                    .try_into()
                    .unwrap_or([0; 4]),
            ) as usize;

            let value_start = offset + ENTRY_HEADER_SIZE;
            let value_end = value_start + entry_len;

            if value_end > self.buffer.len() {
                return None;
            }

            if entry_key_hash == key_hash {
                return Some(&self.buffer[value_start..value_end]);
            }

            offset = value_end;
        }

        None
    }

    /// Find the location (offset, value_len) of an entry by key_hash.
    fn find_entry_location(&self, key_hash: u64) -> Option<(usize, usize)> {
        if self.buffer.len() < HEADER_SIZE {
            return None;
        }

        let num_entries = u16::from_le_bytes([self.buffer[0], self.buffer[1]]) as usize;
        let mut offset = HEADER_SIZE;

        for _ in 0..num_entries {
            if offset + ENTRY_HEADER_SIZE > self.buffer.len() {
                return None;
            }

            let entry_key_hash =
                u64::from_le_bytes(self.buffer[offset..offset + 8].try_into().unwrap_or([0; 8]));
            let entry_len = u32::from_le_bytes(
                self.buffer[offset + 8..offset + 12]
                    .try_into()
                    .unwrap_or([0; 4]),
            ) as usize;

            if entry_key_hash == key_hash {
                return Some((offset, entry_len));
            }

            offset += ENTRY_HEADER_SIZE + entry_len;
        }

        None
    }

    /// Append a new entry to the buffer.
    fn append_entry(&mut self, key_hash: u64, value: &[u8]) {
        let len = self.len();
        self.buffer[0..2].copy_from_slice(&((len + 1) as u16).to_le_bytes());

        // Append entry: key_hash + len + value
        self.buffer.extend_from_slice(&key_hash.to_le_bytes());
        self.buffer
            .extend_from_slice(&(value.len() as u32).to_le_bytes());
        self.buffer.extend_from_slice(value);
    }
}

/// Iterator over `Flattrs` entries as `(key_hash, value_bytes)`.
///
/// Produced by [`Flattrs::iter`].
pub struct FlattrsIter<'a> {
    buffer: &'a [u8],
    remaining: usize,
    offset: usize,
}

impl<'a> Iterator for FlattrsIter<'a> {
    type Item = (u64, &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        if self.offset + ENTRY_HEADER_SIZE > self.buffer.len() {
            return None;
        }
        let key_hash = u64::from_le_bytes(
            self.buffer[self.offset..self.offset + 8]
                .try_into()
                .unwrap_or([0; 8]),
        );
        let entry_len = u32::from_le_bytes(
            self.buffer[self.offset + 8..self.offset + 12]
                .try_into()
                .unwrap_or([0; 4]),
        ) as usize;
        let value_start = self.offset + ENTRY_HEADER_SIZE;
        let value_end = value_start + entry_len;
        if value_end > self.buffer.len() {
            return None;
        }
        let value = &self.buffer[value_start..value_end];
        self.offset = value_end;
        self.remaining -= 1;
        Some((key_hash, value))
    }
}

impl From<Attrs> for Flattrs {
    fn from(attrs: Attrs) -> Self {
        Self::from_attrs(&attrs)
    }
}

impl From<&Attrs> for Flattrs {
    fn from(attrs: &Attrs) -> Self {
        Self::from_attrs(attrs)
    }
}

impl std::fmt::Debug for Flattrs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Flattrs").field("len", &self.len()).finish()
    }
}

/// Equality over the `(key hash, serialized bytes)` entries, independent of
/// their order in the buffer.
impl PartialEq for Flattrs {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len()
            && self
                .iter()
                .all(|(key_hash, value)| other.find_value(key_hash) == Some(value))
    }
}

impl Eq for Flattrs {}

impl std::fmt::Display for Flattrs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use crate::attrs::lookup_key_info;

        let mut offset = HEADER_SIZE;
        let mut first = true;

        for _ in 0..self.len() {
            let key_hash = u64::from_le_bytes(self.buffer[offset..offset + 8].try_into().unwrap());
            let entry_len =
                u32::from_le_bytes(self.buffer[offset + 8..offset + 12].try_into().unwrap())
                    as usize;
            let value_bytes = &self.buffer[offset + ENTRY_HEADER_SIZE..][..entry_len];

            if !first {
                write!(f, ",")?;
            }
            first = false;

            let info =
                lookup_key_info(key_hash).expect("key should be registered via declare_attrs!");

            let value = (info.deserialize_bincode)(value_bytes).expect("value should deserialize");
            write!(f, "{}={}", info.name, (info.display)(value.as_ref()))?;

            offset += ENTRY_HEADER_SIZE + entry_len;
        }

        Ok(())
    }
}

impl Serialize for Flattrs {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.to_part().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Flattrs {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let part: Part = Deserialize::deserialize(deserializer)?;
        Ok(Self::from_part(part))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::attrs::declare_attrs;

    declare_attrs! {
        attr TEST_U64: u64;
        attr TEST_STRING: String;
        attr TEST_BOOL: bool;
    }

    #[test]
    fn test_basic_set_get() {
        let mut attrs = Flattrs::new();

        attrs.set(TEST_U64, 42u64);
        attrs.set(TEST_STRING, "hello".to_string());
        attrs.set(TEST_BOOL, true);

        assert_eq!(attrs.get(TEST_U64), Some(42u64));
        assert_eq!(attrs.get(TEST_STRING), Some("hello".to_string()));
        assert_eq!(attrs.get(TEST_BOOL), Some(true));
    }

    #[test]
    fn test_missing_key() {
        let attrs = Flattrs::new();
        assert_eq!(attrs.get::<u64>(TEST_U64), None);
    }

    #[test]
    fn equality_ignores_entry_order() {
        let mut first = Flattrs::new();
        first.set(TEST_U64, 42u64);
        first.set(TEST_BOOL, true);
        let mut second = Flattrs::new();
        second.set(TEST_BOOL, true);
        second.set(TEST_U64, 42u64);
        assert_eq!(first, second, "the same entries in a different order");

        second.set(TEST_U64, 43u64);
        assert_ne!(first, second, "a differing value");
        let mut subset = Flattrs::new();
        subset.set(TEST_U64, 42u64);
        assert_ne!(first, subset, "a missing entry");
    }

    #[test]
    fn default_is_valid_and_mutable() {
        let mut attrs = Flattrs::default();
        assert_eq!(attrs.validate_wire(), Ok(()));
        attrs.set(TEST_U64, 42u64);
        assert_eq!(attrs.get(TEST_U64), Some(42u64));
    }

    #[test]
    fn validate_wire_rejects_malformed_buffers() {
        let mut valid = Flattrs::new();
        valid.set(TEST_U64, 42u64);
        assert_eq!(valid.validate_wire(), Ok(()));
        assert_eq!(valid.encoded_len(), valid.to_part().len());

        assert_eq!(
            Flattrs::from_part(Part::from(Vec::<u8>::new())).validate_wire(),
            Err(FlattrsValidationError::MissingHeader),
        );
        assert_eq!(
            Flattrs::from_part(Part::from(vec![1, 0])).validate_wire(),
            Err(FlattrsValidationError::EntryCountMismatch {
                declared: 1,
                parsed: 0,
            }),
        );
        assert_eq!(
            Flattrs::from_part(Part::from(vec![0, 0, 1])).validate_wire(),
            Err(FlattrsValidationError::TrailingBytes { trailing: 1 }),
        );

        let mut truncated_value = 1u16.to_le_bytes().to_vec();
        truncated_value.extend_from_slice(&TEST_U64.key_hash().to_le_bytes());
        truncated_value.extend_from_slice(&1u32.to_le_bytes());
        assert_eq!(
            Flattrs::from_part(Part::from(truncated_value)).validate_wire(),
            Err(FlattrsValidationError::EntryCountMismatch {
                declared: 1,
                parsed: 0,
            }),
        );

        let mut truncated_second_entry = 2u16.to_le_bytes().to_vec();
        truncated_second_entry.extend_from_slice(&TEST_U64.key_hash().to_le_bytes());
        truncated_second_entry.extend_from_slice(&0u32.to_le_bytes());
        truncated_second_entry.extend_from_slice(&[0; 4]);
        assert_eq!(
            Flattrs::from_part(Part::from(truncated_second_entry)).validate_wire(),
            Err(FlattrsValidationError::EntryCountMismatch {
                declared: 2,
                parsed: 1,
            }),
        );
    }

    #[test]
    fn test_set_replaces_existing() {
        let mut attrs = Flattrs::new();
        attrs.set(TEST_U64, 42u64);
        attrs.set(TEST_U64, 100u64);
        assert_eq!(attrs.get(TEST_U64), Some(100u64));
        assert_eq!(attrs.len(), 1);
    }

    #[test]
    fn test_set_replaces_different_size() {
        let mut attrs = Flattrs::new();
        attrs.set(TEST_STRING, "short".to_string());
        attrs.set(TEST_STRING, "a much longer string".to_string());
        assert_eq!(
            attrs.get(TEST_STRING),
            Some("a much longer string".to_string())
        );
        assert_eq!(attrs.len(), 1);
    }

    // Same-key re-set, same serialized size: later value wins,
    // entry count stays at 1.
    #[test]
    fn test_set_serialized_overwrites_existing_same_size() {
        let mut attrs = Flattrs::new();
        let key_hash = TEST_U64.key_hash();
        let first = bincode::serde::encode_to_vec(42u64, bincode::config::legacy()).unwrap();
        attrs.set_serialized(key_hash, &first);
        assert_eq!(attrs.get(TEST_U64), Some(42u64));
        assert_eq!(attrs.len(), 1);

        let second = bincode::serde::encode_to_vec(100u64, bincode::config::legacy()).unwrap();
        assert_eq!(first.len(), second.len(), "same-size precondition");
        attrs.set_serialized(key_hash, &second);

        assert_eq!(attrs.get(TEST_U64), Some(100u64));
        assert_eq!(attrs.len(), 1);
    }

    // Same-key re-set, different serialized size: later value
    // wins, entry count stays at 1.
    #[test]
    fn test_set_serialized_overwrites_existing_different_size() {
        let mut attrs = Flattrs::new();
        let key_hash = TEST_STRING.key_hash();
        let short =
            bincode::serde::encode_to_vec("short".to_string(), bincode::config::legacy()).unwrap();
        attrs.set_serialized(key_hash, &short);
        assert_eq!(attrs.get(TEST_STRING), Some("short".to_string()));
        assert_eq!(attrs.len(), 1);

        let long = bincode::serde::encode_to_vec(
            "a much longer string".to_string(),
            bincode::config::legacy(),
        )
        .unwrap();
        assert_ne!(short.len(), long.len(), "different-size precondition");
        attrs.set_serialized(key_hash, &long);

        assert_eq!(
            attrs.get(TEST_STRING),
            Some("a much longer string".to_string())
        );
        assert_eq!(attrs.len(), 1);
    }

    // `set<T>` and `set_serialized` observe each other's writes
    // under the same key hash.
    #[test]
    fn test_set_serialized_interops_with_typed_set() {
        let mut attrs = Flattrs::new();
        attrs.set(TEST_U64, 1u64);
        attrs.set_serialized(
            TEST_U64.key_hash(),
            &bincode::serde::encode_to_vec(2u64, bincode::config::legacy()).unwrap(),
        );
        assert_eq!(attrs.get(TEST_U64), Some(2u64));
        assert_eq!(attrs.len(), 1);

        let mut attrs = Flattrs::new();
        attrs.set_serialized(
            TEST_U64.key_hash(),
            &bincode::serde::encode_to_vec(1u64, bincode::config::legacy()).unwrap(),
        );
        attrs.set(TEST_U64, 2u64);
        assert_eq!(attrs.get(TEST_U64), Some(2u64));
        assert_eq!(attrs.len(), 1);
    }

    // `set_serialized` on a novel key appends a new entry.
    #[test]
    fn test_set_serialized_new_key_appends() {
        let mut attrs = Flattrs::new();
        attrs.set_serialized(
            TEST_U64.key_hash(),
            &bincode::serde::encode_to_vec(7u64, bincode::config::legacy()).unwrap(),
        );
        attrs.set_serialized(
            TEST_STRING.key_hash(),
            &bincode::serde::encode_to_vec("x".to_string(), bincode::config::legacy()).unwrap(),
        );
        assert_eq!(attrs.get(TEST_U64), Some(7u64));
        assert_eq!(attrs.get(TEST_STRING), Some("x".to_string()));
        assert_eq!(attrs.len(), 2);
    }

    #[test]
    fn test_contains_key() {
        let mut attrs = Flattrs::new();

        assert!(!attrs.contains_key(TEST_U64));
        attrs.set(TEST_U64, 42u64);
        assert!(attrs.contains_key(TEST_U64));
    }

    #[test]
    fn test_serde_roundtrip() {
        let mut attrs = Flattrs::new();
        attrs.set(TEST_U64, 42u64);
        attrs.set(TEST_STRING, "hello".to_string());

        let serialized =
            bincode::serde::encode_to_vec(&attrs, bincode::config::legacy()).expect("serialize");
        let deserialized: Flattrs =
            bincode::serde::decode_from_slice(&serialized, bincode::config::legacy())
                .map(|(v, _)| v)
                .expect("deserialize");

        assert_eq!(deserialized.get(TEST_U64), Some(42u64));
        assert_eq!(deserialized.get(TEST_STRING), Some("hello".to_string()));
        assert_eq!(deserialized.len(), 2);
    }

    #[test]
    fn test_wire_roundtrip() {
        let mut attrs = Flattrs::new();
        attrs.set(TEST_U64, 42u64);
        attrs.set(TEST_STRING, "hello".to_string());

        let wire = attrs.to_part();
        let received = Flattrs::from_part(wire);

        assert_eq!(received.get(TEST_U64), Some(42u64));
        assert_eq!(received.get(TEST_STRING), Some("hello".to_string()));
        assert_eq!(received.len(), 2);
    }

    #[test]
    fn test_multiple_keys() {
        let mut attrs = Flattrs::new();
        attrs.set(TEST_U64, 1u64);
        attrs.set(TEST_STRING, "two".to_string());
        attrs.set(TEST_BOOL, true);

        assert_eq!(attrs.get(TEST_U64), Some(1u64));
        assert_eq!(attrs.get(TEST_STRING), Some("two".to_string()));
        assert_eq!(attrs.get(TEST_BOOL), Some(true));
        assert_eq!(attrs.len(), 3);
    }

    #[test]
    fn test_is_empty() {
        let attrs = Flattrs::new();
        assert!(attrs.is_empty());

        let mut attrs2 = Flattrs::new();
        attrs2.set(TEST_U64, 42u64);
        assert!(!attrs2.is_empty());
    }

    #[test]
    fn test_display() {
        use crate::attrs::Attrs;

        // Empty displays as empty string
        let empty_flattrs = Flattrs::new();
        let empty_attrs = Attrs::new();
        assert_eq!(format!("{}", empty_flattrs), format!("{}", empty_attrs));
        assert_eq!(format!("{}", empty_flattrs), "");

        // Single entry - Flattrs and Attrs should display the same
        let mut single_flattrs = Flattrs::new();
        single_flattrs.set(TEST_U64, 42u64);
        let mut single_attrs = Attrs::new();
        single_attrs.set(TEST_U64, 42u64);
        assert_eq!(format!("{}", single_flattrs), format!("{}", single_attrs));
        assert_eq!(
            format!("{}", single_flattrs),
            "hyperactor_config::flattrs::tests::test_u64=42"
        );

        // Multiple entries - Flattrs maintains insertion order, Attrs uses HashMap order
        // So we only compare to the expected string for Flattrs
        let mut multi_flattrs = Flattrs::new();
        multi_flattrs.set(TEST_U64, 1u64);
        multi_flattrs.set(TEST_STRING, "hello".to_string());
        assert_eq!(
            format!("{}", multi_flattrs),
            "hyperactor_config::flattrs::tests::test_u64=1,hyperactor_config::flattrs::tests::test_string=hello"
        );
    }
}

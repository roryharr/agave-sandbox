//! The hot index: the newest version of every account changed since the latest full snapshot, one
//! entry per pubkey.
//!
//! Changes are split into layers at snapshot request roots. Sealing a layer at the root a snapshot
//! is requested for gives an exact cut at that root, even though the snapshot is handled later.

use {
    crate::account_info::AccountInfo,
    dashmap::DashMap,
    solana_clock::Slot,
    solana_pubkey::Pubkey,
    std::sync::RwLock,
};

/// Where the newest version of an account is
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HotLocation {
    /// In the write cache, at the entry's slot
    Cached,
    /// In the storage at `storage_slot`
    Stored {
        storage_slot: Slot,
        info: AccountInfo,
    },
    /// Zero lamport: the account was closed
    Tombstone,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HotEntry {
    /// The slot this version was written in
    pub(crate) slot: Slot,
    pub(crate) location: HotLocation,
}

#[derive(Debug, Default)]
struct HotLayer {
    /// The root this layer was sealed at, or None for the active layer
    sealed_at: Option<Slot>,
    entries: DashMap<Pubkey, HotEntry, ahash::RandomState>,
}

#[derive(Debug, Default)]
struct HotLayers {
    /// Oldest first, and the last is the active layer. Empty until tracking starts, so nothing is
    /// tracked when no snapshots are taken.
    layers: Vec<HotLayer>,
    /// The full snapshot slot the layers hold every change since, if known
    full_snapshot_slot: Option<Slot>,
}

#[derive(Debug, Default)]
pub(crate) struct HotIndex {
    inner: RwLock<HotLayers>,
}

impl HotIndex {
    /// Records the accounts of root `slot`, given as (pubkey, is zero lamport). Roots must be
    /// inserted in slot order.
    pub(crate) fn insert_root(
        &self,
        slot: Slot,
        accounts: impl IntoIterator<Item = (Pubkey, bool)>,
    ) {
        let inner = self.inner.read().unwrap();
        let Some(active) = inner.layers.last() else {
            return;
        };
        for (pubkey, is_zero_lamport) in accounts {
            let location = if is_zero_lamport {
                HotLocation::Tombstone
            } else {
                HotLocation::Cached
            };
            active.entries.insert(pubkey, HotEntry { slot, location });
        }
    }

    /// Records that the cached versions at `slot` of `accounts` were flushed to storage
    pub(crate) fn flushed<'a>(
        &self,
        slot: Slot,
        accounts: impl IntoIterator<Item = (&'a Pubkey, AccountInfo)>,
    ) {
        let layers = &self.inner.read().unwrap().layers;
        if layers.is_empty() {
            return;
        }
        for (pubkey, info) in accounts {
            for layer in layers.iter().rev() {
                if let Some(mut entry) = layer.entries.get_mut(pubkey)
                    && entry.slot == slot
                {
                    if entry.location == HotLocation::Cached {
                        entry.location = HotLocation::Stored {
                            storage_slot: slot,
                            info,
                        };
                    }
                    break;
                }
            }
        }
    }

    /// Records that `accounts`, given as (storage slot, pubkey, new location), were moved by shrink
    /// to the storage at `target_slot`
    pub(crate) fn shrunk<'a>(
        &self,
        target_slot: Slot,
        accounts: impl IntoIterator<Item = (Slot, &'a Pubkey, AccountInfo)>,
    ) {
        let layers = &self.inner.read().unwrap().layers;
        if layers.is_empty() {
            return;
        }
        for (old_slot, pubkey, info) in accounts {
            for layer in layers.iter().rev() {
                if let Some(mut entry) = layer.entries.get_mut(pubkey)
                    && let HotLocation::Stored { storage_slot, .. } = entry.location
                    && storage_slot == old_slot
                {
                    entry.location = HotLocation::Stored {
                        storage_slot: target_slot,
                        info,
                    };
                    break;
                }
            }
        }
    }

    /// Starts tracking changes since the full snapshot at `full_snapshot_slot`, from `entries`:
    /// the changes since it already in storage, as at startup from snapshots
    pub(crate) fn enable(
        &self,
        full_snapshot_slot: Slot,
        entries: impl IntoIterator<Item = (Pubkey, HotEntry)>,
    ) {
        let mut inner = self.inner.write().unwrap();
        assert!(inner.layers.is_empty(), "hot index is already tracking");
        inner.layers.push(HotLayer {
            sealed_at: None,
            entries: entries.into_iter().collect(),
        });
        inner.full_snapshot_slot = Some(full_snapshot_slot);
    }

    /// Seals the active layer at root `slot`, which a snapshot was just requested for, and starts
    /// tracking if it hasn't yet
    pub(crate) fn seal(&self, slot: Slot) {
        let layers = &mut self.inner.write().unwrap().layers;
        if let Some(active) = layers.last_mut() {
            active.sealed_at = Some(slot);
        }
        layers.push(HotLayer::default());
    }

    /// Merges the layers sealed at or before `slot`, for an incremental snapshot at `slot`.
    ///
    /// Returns the full snapshot slot and the newest version of every account changed since it,
    /// up to `slot`. Returns None if the hot index doesn't hold every change since a full
    /// snapshot up to `slot`.
    pub(crate) fn merge_sealed(&self, slot: Slot) -> Option<(Slot, Vec<(Pubkey, HotEntry)>)> {
        let mut inner = self.inner.write().unwrap();
        let num_sealed = Self::num_sealed_at_or_before(&inner.layers, slot);
        if num_sealed > 1 {
            let mut merged = inner
                .layers
                .drain(..num_sealed)
                .collect::<Vec<_>>()
                .into_iter();
            let mut base = merged.next().unwrap();
            for layer in merged {
                // Newer layers come later, so their entries replace older ones
                for (pubkey, entry) in layer.entries {
                    base.entries.insert(pubkey, entry);
                }
                base.sealed_at = layer.sealed_at;
            }
            inner.layers.insert(0, base);
        }
        let full_snapshot_slot = inner.full_snapshot_slot?;
        let base = inner.layers.first()?;
        (base.sealed_at == Some(slot)).then(|| {
            let entries = base
                .entries
                .iter()
                .map(|item| (*item.key(), *item.value()))
                .collect();
            (full_snapshot_slot, entries)
        })
    }

    /// Drops the layers sealed at or before `slot`, which a full snapshot at `slot` now holds
    pub(crate) fn remove_sealed(&self, slot: Slot) {
        let mut inner = self.inner.write().unwrap();
        let num_sealed = Self::num_sealed_at_or_before(&inner.layers, slot);
        inner.layers.drain(..num_sealed);
        inner.full_snapshot_slot = Some(slot);
    }

    fn num_sealed_at_or_before(layers: &[HotLayer], slot: Slot) -> usize {
        layers
            .iter()
            .take_while(|layer| layer.sealed_at.is_some_and(|sealed_at| sealed_at <= slot))
            .count()
    }

    /// Returns the number of entries in all layers, and the number of layers
    pub(crate) fn size(&self) -> (usize, usize) {
        let layers = &self.inner.read().unwrap().layers;
        let len = layers.iter().map(|layer| layer.entries.len()).sum();
        (len, layers.len())
    }

    #[cfg(test)]
    fn get(&self, pubkey: &Pubkey) -> Vec<HotEntry> {
        let layers = &self.inner.read().unwrap().layers;
        layers
            .iter()
            .filter_map(|layer| layer.entries.get(pubkey).map(|entry| *entry))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use {super::*, crate::account_info::StorageLocation};

    fn info(offset: u32) -> AccountInfo {
        AccountInfo::new(StorageLocation::AccountsFile(0, offset), false)
    }

    #[test]
    fn test_untracked_until_sealed() {
        let hot = HotIndex::default();
        hot.insert_root(1, [(Pubkey::new_unique(), false)]);
        assert_eq!(hot.size(), (0, 0));
        hot.seal(1);
        hot.insert_root(2, [(Pubkey::new_unique(), false)]);
        assert_eq!(hot.size(), (1, 1));
    }

    #[test]
    fn test_newest_wins() {
        let hot = HotIndex::default();
        hot.seal(0);
        let pubkey = Pubkey::new_unique();
        hot.insert_root(1, [(pubkey, false)]);
        hot.insert_root(2, [(pubkey, true)]);
        assert_eq!(
            hot.get(&pubkey),
            [HotEntry {
                slot: 2,
                location: HotLocation::Tombstone
            }]
        );
    }

    #[test]
    fn test_flushed_and_shrunk() {
        let hot = HotIndex::default();
        hot.seal(0);
        let pubkey = Pubkey::new_unique();
        let closed = Pubkey::new_unique();
        hot.insert_root(1, [(pubkey, false), (closed, true)]);
        hot.seal(1);
        hot.insert_root(2, [(pubkey, false)]);

        // Only the version at the flushed slot moves
        hot.flushed(1, [(&pubkey, info(10)), (&closed, info(20))]);
        let stored_1 = HotLocation::Stored {
            storage_slot: 1,
            info: info(10),
        };
        assert_eq!(
            hot.get(&pubkey),
            [
                HotEntry {
                    slot: 1,
                    location: stored_1
                },
                HotEntry {
                    slot: 2,
                    location: HotLocation::Cached
                },
            ]
        );
        assert_eq!(hot.get(&closed)[0].location, HotLocation::Tombstone);

        // Shrink moves the version in the shrunk storage only
        hot.flushed(2, [(&pubkey, info(30))]);
        hot.shrunk(0, [(1, &pubkey, info(40))]);
        assert_eq!(
            hot.get(&pubkey),
            [
                HotEntry {
                    slot: 1,
                    location: HotLocation::Stored {
                        storage_slot: 0,
                        info: info(40)
                    }
                },
                HotEntry {
                    slot: 2,
                    location: HotLocation::Stored {
                        storage_slot: 2,
                        info: info(30)
                    }
                },
            ]
        );
    }

    #[test]
    fn test_merge_and_remove_sealed() {
        let hot = HotIndex::default();
        let pubkey = Pubkey::new_unique();
        let other = Pubkey::new_unique();
        hot.seal(0);
        hot.insert_root(1, [(pubkey, false), (other, false)]);
        hot.seal(1);
        hot.insert_root(2, [(pubkey, true)]);
        hot.seal(2);
        hot.insert_root(3, [(pubkey, false)]);
        hot.seal(3);
        assert_eq!(hot.size(), (4, 4));

        // The incremental at 2 merges the layers up to 2, but no full snapshot is known
        assert_eq!(hot.merge_sealed(2), None);
        assert_eq!(hot.size(), (3, 3));
        assert_eq!(
            hot.get(&pubkey),
            [
                HotEntry {
                    slot: 2,
                    location: HotLocation::Tombstone
                },
                HotEntry {
                    slot: 3,
                    location: HotLocation::Cached
                },
            ]
        );

        // The full at 2 drops them
        hot.remove_sealed(2);
        assert_eq!(hot.size(), (1, 2));
        assert_eq!(hot.get(&other), []);

        // The incremental at 3 holds the changes since the full at 2
        hot.seal(4);
        let (full_snapshot_slot, entries) = hot.merge_sealed(3).unwrap();
        assert_eq!(full_snapshot_slot, 2);
        assert_eq!(
            entries,
            [(
                pubkey,
                HotEntry {
                    slot: 3,
                    location: HotLocation::Cached
                }
            )]
        );
        // Nothing was sealed at 5, as no snapshot was requested there
        assert_eq!(hot.merge_sealed(5), None);
    }

    #[test]
    fn test_enable() {
        let hot = HotIndex::default();
        let pubkey = Pubkey::new_unique();
        let entry = HotEntry {
            slot: 5,
            location: HotLocation::Tombstone,
        };
        hot.enable(4, [(pubkey, entry)]);
        hot.seal(6);
        assert_eq!(hot.merge_sealed(6), Some((4, vec![(pubkey, entry)])));
    }
}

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
    std::sync::{Arc, Mutex, RwLock},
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

pub(crate) type HotEntries = DashMap<Pubkey, HotEntry, ahash::RandomState>;

#[derive(Debug, Default)]
struct Layers {
    /// The sealed layers, with the root each was sealed at, oldest first
    sealed: Vec<(Slot, Arc<HotEntries>)>,
    /// The changes since the newest seal. None until tracking starts, so nothing is tracked when
    /// no snapshots are taken.
    active: Option<Arc<HotEntries>>,
}

impl Layers {
    /// Returns the layers, newest first
    fn newest_first(&self) -> impl Iterator<Item = &Arc<HotEntries>> {
        self.active
            .iter()
            .chain(self.sealed.iter().rev().map(|(_, entries)| entries))
    }

    fn num_sealed_at_or_before(&self, slot: Slot) -> usize {
        self.sealed
            .iter()
            .take_while(|(sealed_at, _)| *sealed_at <= slot)
            .count()
    }
}

/// Locks are taken in field order. `layers` is only held briefly, so loads and replay never wait
/// on flushing, shrinking or capturing a snapshot.
#[derive(Debug, Default)]
pub(crate) struct HotIndex {
    /// The full snapshot slot the layers hold every change since, if known. Held while changing
    /// existing entries (flush, shrink) or merging or removing layers, so those never overlap.
    maintenance: Mutex<Option<Slot>>,
    layers: RwLock<Layers>,
}

impl HotIndex {
    /// Records the accounts of root `slot`, given as (pubkey, is zero lamport). Roots must be
    /// inserted in slot order.
    pub(crate) fn insert_root(
        &self,
        slot: Slot,
        accounts: impl IntoIterator<Item = (Pubkey, bool)>,
    ) {
        let layers = self.layers.read().unwrap();
        let Some(active) = layers.active.as_ref() else {
            return;
        };
        for (pubkey, is_zero_lamport) in accounts {
            let location = if is_zero_lamport {
                HotLocation::Tombstone
            } else {
                HotLocation::Cached
            };
            active.insert(pubkey, HotEntry { slot, location });
        }
    }

    /// Calls `f` with the newest entry for `pubkey`, if any layer has one, while its layer's
    /// entry is locked
    pub(crate) fn get_and_then<R>(
        &self,
        pubkey: &Pubkey,
        f: impl FnOnce(&HotEntry) -> R,
    ) -> Option<R> {
        let layers = self.layers.read().unwrap();
        layers
            .newest_first()
            .find_map(|layer| layer.get(pubkey))
            .map(|entry| f(&entry))
    }

    /// Calls `f` with every layer, newest first, while no other caller changes existing entries
    fn with_layers<R>(&self, f: impl FnOnce(&[Arc<HotEntries>]) -> R) -> R {
        let _maintenance = self.maintenance.lock().unwrap();
        let layers: Vec<_> = self
            .layers
            .read()
            .unwrap()
            .newest_first()
            .cloned()
            .collect();
        f(&layers)
    }

    /// Records that the cached versions at `slot` of `accounts` were flushed to storage
    pub(crate) fn flushed<'a>(
        &self,
        slot: Slot,
        accounts: impl IntoIterator<Item = (&'a Pubkey, AccountInfo)>,
    ) {
        self.with_layers(|layers| {
            if layers.is_empty() {
                return;
            }
            for (pubkey, info) in accounts {
                for layer in layers {
                    if let Some(mut entry) = layer.get_mut(pubkey)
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
        })
    }

    /// Records that `accounts`, given as (storage slot, pubkey, new location), were moved by shrink
    /// to the storage at `target_slot`
    pub(crate) fn shrunk<'a>(
        &self,
        target_slot: Slot,
        accounts: impl IntoIterator<Item = (Slot, &'a Pubkey, AccountInfo)>,
    ) {
        self.with_layers(|layers| {
            if layers.is_empty() {
                return;
            }
            for (old_slot, pubkey, info) in accounts {
                for layer in layers {
                    if let Some(mut entry) = layer.get_mut(pubkey)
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
        })
    }

    /// Starts tracking changes since the full snapshot at `full_snapshot_slot`, from `entries`:
    /// the changes since it already in storage, as at startup from snapshots
    pub(crate) fn enable(
        &self,
        full_snapshot_slot: Slot,
        entries: impl IntoIterator<Item = (Pubkey, HotEntry)>,
    ) {
        let mut maintenance = self.maintenance.lock().unwrap();
        let mut layers = self.layers.write().unwrap();
        assert!(
            layers.active.is_none() && layers.sealed.is_empty(),
            "hot index is already tracking"
        );
        layers.active = Some(Arc::new(entries.into_iter().collect()));
        *maintenance = Some(full_snapshot_slot);
    }

    /// Seals the active layer at root `slot`, which a snapshot was just requested for, and starts
    /// tracking if it hasn't yet
    pub(crate) fn seal(&self, slot: Slot) {
        let mut layers = self.layers.write().unwrap();
        if let Some(entries) = layers.active.replace(Arc::default()) {
            layers.sealed.push((slot, entries));
        }
    }

    /// Merges the layers sealed at or before `slot`, for an incremental snapshot at `slot`.
    ///
    /// Calls `f` with the full snapshot slot and the newest version of every account changed
    /// since it, up to `slot`. Flushing and shrinking wait for `f`, but replay and loads don't.
    /// Returns None if the hot index doesn't hold every change since a full snapshot up to `slot`.
    pub(crate) fn merge_sealed<R>(
        &self,
        slot: Slot,
        f: impl FnOnce(Slot, &HotEntries) -> R,
    ) -> Option<R> {
        let maintenance = self.maintenance.lock().unwrap();
        let to_merge: Vec<_> = {
            let layers = self.layers.read().unwrap();
            let num_sealed = layers.num_sealed_at_or_before(slot);
            layers.sealed[..num_sealed].to_vec()
        };
        let (sealed_at, base) = to_merge.last().map(|(sealed_at, _)| *sealed_at).zip(
            to_merge.first().map(|(_, base)| Arc::clone(base)),
        )?;
        if to_merge.len() > 1 {
            // Merge into the oldest layer in place. Lookups see a merged entry only after its
            // newer layer, which is still listed until the merge is done, so they are unaffected.
            for (_, layer) in &to_merge[1..] {
                for item in layer.iter() {
                    base.insert(*item.key(), *item.value());
                }
            }
            let mut layers = self.layers.write().unwrap();
            layers
                .sealed
                .splice(..to_merge.len(), [(sealed_at, Arc::clone(&base))]);
        }
        let full_snapshot_slot = (*maintenance)?;
        (sealed_at == slot).then(|| f(full_snapshot_slot, &base))
    }

    /// Drops the layers sealed at or before `slot`, which a full snapshot at `slot` now holds
    pub(crate) fn remove_sealed(&self, slot: Slot) {
        let mut maintenance = self.maintenance.lock().unwrap();
        let mut layers = self.layers.write().unwrap();
        let num_sealed = layers.num_sealed_at_or_before(slot);
        layers.sealed.drain(..num_sealed);
        *maintenance = Some(slot);
    }

    /// Returns the number of entries in all layers, and the number of layers
    pub(crate) fn size(&self) -> (usize, usize) {
        let layers = self.layers.read().unwrap();
        layers
            .newest_first()
            .fold((0, 0), |(len, num_layers), layer| {
                (len + layer.len(), num_layers + 1)
            })
    }

    /// Returns `pubkey`'s entry in each layer, oldest first
    #[cfg(test)]
    fn get(&self, pubkey: &Pubkey) -> Vec<HotEntry> {
        let layers = self.layers.read().unwrap();
        let mut entries: Vec<_> = layers
            .newest_first()
            .filter_map(|layer| layer.get(pubkey).map(|entry| *entry))
            .collect();
        entries.reverse();
        entries
    }
}

#[cfg(test)]
mod tests {
    use {super::*, crate::account_info::StorageLocation};

    fn info(offset: u32) -> AccountInfo {
        AccountInfo::new(StorageLocation::AccountsFile(0, offset), false)
    }

    /// Merges for an incremental at `slot`, returning the full snapshot slot and the entries
    fn merge_sealed(hot: &HotIndex, slot: Slot) -> Option<(Slot, Vec<(Pubkey, HotEntry)>)> {
        hot.merge_sealed(slot, |full_snapshot_slot, entries| {
            let entries = entries
                .iter()
                .map(|item| (*item.key(), *item.value()))
                .collect();
            (full_snapshot_slot, entries)
        })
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
        assert_eq!(merge_sealed(&hot, 2), None);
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
        let (full_snapshot_slot, entries) = merge_sealed(&hot, 3).unwrap();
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
        assert_eq!(merge_sealed(&hot, 5), None);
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
        assert_eq!(merge_sealed(&hot, 6), Some((4, vec![(pubkey, entry)])));
    }
}

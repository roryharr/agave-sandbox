//! The hot index: the newest version of every account changed since the latest full snapshot, one
//! entry per pubkey.
//!
//! Changes are split into layers at snapshot request roots. Sealing a layer at the root a snapshot
//! is requested for gives an exact cut at that root, even though the snapshot is handled later.

use {
    crate::{account_info::AccountInfo, is_zero_lamport::IsZeroLamport},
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

/// The newest alive version in storage older than an entry's own version
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Below {
    /// Not known to the entry's layer: look in older layers, then the main index
    Unknown,
    /// There is none
    Nothing,
    Stored { storage_slot: Slot, info: AccountInfo },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HotEntry {
    /// The slot this version was written in
    pub(crate) slot: Slot,
    pub(crate) location: HotLocation,
    pub(crate) below: Below,
}

impl HotEntry {
    /// Returns the newest alive version in storage, this one or an older one
    fn newest_stored(&self) -> Below {
        match self.location {
            HotLocation::Stored { storage_slot, info } => Below::Stored { storage_slot, info },
            HotLocation::Cached | HotLocation::Tombstone => self.below,
        }
    }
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
        self.newest_first_with_seals().map(|(_, entries)| entries)
    }

    /// Returns the layers with the root each was sealed at (None for the active one), newest first
    fn newest_first_with_seals(&self) -> impl Iterator<Item = (Option<Slot>, &Arc<HotEntries>)> {
        self.active.iter().map(|entries| (None, entries)).chain(
            self.sealed
                .iter()
                .rev()
                .map(|(sealed_at, entries)| (Some(*sealed_at), entries)),
        )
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
            let mut entry = HotEntry {
                slot,
                location,
                below: Below::Unknown,
            };
            if let Some(mut existing) = active.get_mut(&pubkey) {
                entry.below = existing.newest_stored();
                *existing = entry;
            } else {
                active.insert(pubkey, entry);
            }
        }
    }

    /// Calls `f` with the slot of `pubkey`'s newest version and its newest alive version in
    /// storage, if any layer has the account, while the newest version's entry is locked
    pub(crate) fn get_and_then<R>(
        &self,
        pubkey: &Pubkey,
        f: impl FnOnce(Slot, Below) -> R,
    ) -> Option<R> {
        let layers = self.layers.read().unwrap();
        let mut newest_first = layers.newest_first();
        let entry = newest_first.find_map(|layer| layer.get(pubkey))?;
        let stored = match entry.newest_stored() {
            Below::Unknown => newest_first
                .filter_map(|layer| layer.get(pubkey).map(|entry| entry.newest_stored()))
                .find(|below| *below != Below::Unknown)
                .unwrap_or(Below::Unknown),
            stored => stored,
        };
        Some(f(entry.slot, stored))
    }

    /// Returns every account in the hot index
    pub(crate) fn pubkeys(&self) -> ahash::HashSet<Pubkey> {
        let layers = self.layers.read().unwrap();
        layers
            .newest_first()
            .flat_map(|layer| layer.iter().map(|item| *item.key()))
            .collect()
    }

    /// Calls `f` with every layer and the root it was sealed at (None for the active one), newest
    /// first, while no other caller changes existing entries
    fn with_layers<R>(&self, f: impl FnOnce(&[(Option<Slot>, Arc<HotEntries>)]) -> R) -> R {
        let _maintenance = self.maintenance.lock().unwrap();
        let layers: Vec<_> = self
            .layers
            .read()
            .unwrap()
            .newest_first_with_seals()
            .map(|(sealed_at, entries)| (sealed_at, Arc::clone(entries)))
            .collect();
        f(&layers)
    }

    /// Returns the index, in `layers` (newest first), of the layer holding root `slot`
    fn layer_of(layers: &[(Option<Slot>, Arc<HotEntries>)], slot: Slot) -> Option<usize> {
        layers
            .iter()
            .rposition(|(sealed_at, _)| sealed_at.is_none_or(|sealed_at| slot <= sealed_at))
    }

    /// Returns the newest alive version in storage of `pubkey` in `layers` (newest first)
    fn newest_stored(layers: &[(Option<Slot>, Arc<HotEntries>)], pubkey: &Pubkey) -> Below {
        layers
            .iter()
            .filter_map(|(_, layer)| layer.get(pubkey).map(|entry| entry.newest_stored()))
            .find(|below| *below != Below::Unknown)
            .unwrap_or(Below::Unknown)
    }

    /// Returns the version that flushing `pubkey` at root `slot` supersedes: the newest alive one
    /// in storage. Unknown if the hot index doesn't know it: look in the main index.
    fn superseded_in(
        layers: &[(Option<Slot>, Arc<HotEntries>)],
        slot: Slot,
        pubkey: &Pubkey,
    ) -> Below {
        let Some(index) = Self::layer_of(layers, slot) else {
            return Below::Unknown;
        };
        let below = match layers[index].1.get(pubkey) {
            Some(entry) if entry.slot >= slot => entry.below,
            // Not tracked when rooted
            _ => return Below::Unknown,
        };
        match below {
            Below::Unknown => Self::newest_stored(&layers[index + 1..], pubkey),
            below => below,
        }
    }

    /// Returns the version that flushing `pubkey` at root `slot` will supersede
    pub(crate) fn superseded(&self, slot: Slot, pubkey: &Pubkey) -> Below {
        self.with_layers(|layers| Self::superseded_in(layers, slot, pubkey))
    }

    /// Records that the cached versions at `slot` of `accounts` were flushed to storage at
    /// `info`, and returns the version each supersedes, as `superseded` does
    pub(crate) fn flushed<'a>(
        &self,
        slot: Slot,
        accounts: impl IntoIterator<Item = (&'a Pubkey, AccountInfo)>,
    ) -> Vec<Below> {
        self.with_layers(|layers| {
            let index = Self::layer_of(layers, slot);
            accounts
                .into_iter()
                .map(|(pubkey, info)| {
                    let superseded = Self::superseded_in(layers, slot, pubkey);
                    let Some(index) = index else {
                        return superseded;
                    };
                    let Some(mut entry) = layers[index].1.get_mut(pubkey) else {
                        return superseded;
                    };
                    let stored = if info.is_zero_lamport() {
                        Below::Nothing
                    } else {
                        Below::Stored {
                            storage_slot: slot,
                            info,
                        }
                    };
                    if entry.slot == slot {
                        if entry.location == HotLocation::Cached {
                            entry.location = HotLocation::Stored {
                                storage_slot: slot,
                                info,
                            };
                        }
                        // This version is now the newest in storage, or, if a tombstone, leaves
                        // nothing alive there
                        entry.below = Below::Nothing;
                    } else if entry.slot > slot {
                        // A newer root replaced this version in its layer
                        entry.below = stored;
                    }
                    superseded
                })
                .collect()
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
                for (_, layer) in layers {
                    let Some(mut entry) = layer.get_mut(pubkey) else {
                        continue;
                    };
                    if let HotLocation::Stored { storage_slot, .. } = entry.location
                        && storage_slot == old_slot
                    {
                        entry.location = HotLocation::Stored {
                            storage_slot: target_slot,
                            info,
                        };
                        break;
                    }
                    if let Below::Stored { storage_slot, .. } = entry.below
                        && storage_slot == old_slot
                    {
                        entry.below = Below::Stored {
                            storage_slot: target_slot,
                            info,
                        };
                        break;
                    }
                }
            }
        })
    }

    /// Returns a hot index tracking changes since the full snapshot at `full_snapshot_slot`
    pub(crate) fn new_tracking(full_snapshot_slot: Slot) -> Self {
        let hot = Self::default();
        hot.enable(full_snapshot_slot, []);
        hot
    }

    /// Tracks changes since the full snapshot at `full_snapshot_slot` from now on, starting from
    /// `entries`: the changes since it already in storage, as at startup from snapshots. Drops
    /// whatever was tracked before.
    pub(crate) fn enable(
        &self,
        full_snapshot_slot: Slot,
        entries: impl IntoIterator<Item = (Pubkey, HotEntry)>,
    ) {
        let mut maintenance = self.maintenance.lock().unwrap();
        let mut layers = self.layers.write().unwrap();
        layers.sealed.clear();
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
                    let mut entry = *item.value();
                    if let Some(mut existing) = base.get_mut(item.key()) {
                        if entry.below == Below::Unknown {
                            entry.below = existing.newest_stored();
                        }
                        *existing = entry;
                    } else {
                        base.insert(*item.key(), entry);
                    }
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

    /// Merges the layers sealed at or before `slot`, which a full snapshot at `slot` now holds,
    /// into the main index with `f`, called with each account and its newest version in storage,
    /// then drops them. Every root up to `slot` must be flushed.
    pub(crate) fn remove_sealed(&self, slot: Slot, mut f: impl FnMut(&Pubkey, Below)) {
        // Merging the layers holds the maintenance lock, so they don't change until dropped
        self.merge_sealed(slot, |_, _| ());
        let mut maintenance = self.maintenance.lock().unwrap();
        let base = {
            let layers = self.layers.read().unwrap();
            let num_sealed = layers.num_sealed_at_or_before(slot);
            assert!(num_sealed <= 1, "sealed layers up to {slot} were not merged");
            layers.sealed.first().filter(|_| num_sealed == 1).map(|(_, base)| Arc::clone(base))
        };
        if let Some(base) = base {
            // Lookups still find these in the hot index until dropped below
            for item in base.iter() {
                f(item.key(), item.value().newest_stored());
            }
            let mut layers = self.layers.write().unwrap();
            layers.sealed.remove(0);
        }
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
                location: HotLocation::Tombstone,
                below: Below::Unknown,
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
                    location: stored_1,
                    below: Below::Nothing,
                },
                HotEntry {
                    slot: 2,
                    location: HotLocation::Cached,
                    below: Below::Unknown,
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
                    },
                    below: Below::Nothing,
                },
                HotEntry {
                    slot: 2,
                    location: HotLocation::Stored {
                        storage_slot: 2,
                        info: info(30)
                    },
                    below: Below::Nothing,
                },
            ]
        );
    }

    #[test]
    fn test_superseded() {
        let hot = HotIndex::default();
        hot.seal(0);
        let pubkey = Pubkey::new_unique();
        let stored = |storage_slot, offset| Below::Stored {
            storage_slot,
            info: info(offset),
        };

        // Not known: the main index has it
        hot.insert_root(1, [(pubkey, false)]);
        assert_eq!(hot.flushed(1, [(&pubkey, info(10))]), [Below::Unknown]);

        // Replaced in its layer before being flushed
        hot.insert_root(2, [(pubkey, false)]);
        hot.insert_root(3, [(pubkey, false)]);
        assert_eq!(hot.superseded(2, &pubkey), stored(1, 10));
        assert_eq!(hot.flushed(2, [(&pubkey, info(20))]), [stored(1, 10)]);
        assert_eq!(hot.superseded(3, &pubkey), stored(2, 20));

        // In an older layer
        hot.seal(3);
        hot.insert_root(4, [(pubkey, false)]);
        assert_eq!(hot.flushed(3, [(&pubkey, info(30))]), [stored(2, 20)]);
        assert_eq!(hot.superseded(4, &pubkey), stored(3, 30));

        // Shrink moves it
        hot.shrunk(0, [(3, &pubkey, info(31))]);
        assert_eq!(hot.superseded(4, &pubkey), stored(0, 31));

        // A flushed tombstone leaves nothing
        hot.insert_root(5, [(pubkey, true)]);
        hot.insert_root(6, [(pubkey, false)]);
        let zero = AccountInfo::new(StorageLocation::AccountsFile(0, 50), true);
        hot.flushed(4, [(&pubkey, info(40))]);
        assert_eq!(hot.flushed(5, [(&pubkey, zero)]), [stored(4, 40)]);
        assert_eq!(hot.superseded(6, &pubkey), Below::Nothing);

        // Merging keeps what the newer layer didn't know
        hot.seal(6);
        hot.insert_root(7, [(pubkey, false)]);
        hot.seal(7);
        hot.flushed(6, [(&pubkey, info(60))]);
        merge_sealed(&hot, 7);
        assert_eq!(hot.superseded(7, &pubkey), stored(6, 60));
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
                    location: HotLocation::Tombstone,
                    below: Below::Unknown,
                },
                HotEntry {
                    slot: 3,
                    location: HotLocation::Cached,
                    below: Below::Unknown,
                },
            ]
        );

        // The full at 2 merges them into the main index and drops them
        let mut merged = Vec::new();
        hot.remove_sealed(2, |pubkey, stored| merged.push((*pubkey, stored)));
        merged.sort_by_key(|(pubkey, _)| *pubkey);
        let mut expected = vec![(pubkey, Below::Unknown), (other, Below::Unknown)];
        expected.sort_by_key(|(pubkey, _)| *pubkey);
        assert_eq!(merged, expected);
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
                    location: HotLocation::Cached,
                    below: Below::Unknown,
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
            below: Below::Unknown,
        };
        hot.enable(4, [(pubkey, entry)]);
        hot.seal(6);
        assert_eq!(merge_sealed(&hot, 6), Some((4, vec![(pubkey, entry)])));
    }
}

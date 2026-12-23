use {
    super::{
        DiskIndexValue, IndexValue, SlotListItem,
        bucket_map_holder::{Age, AtomicAge, BucketMapHolder},
    },
    crate::{account_info::AccountInfo, is_zero_lamport::IsZeroLamport},
    solana_clock::Slot,
    std::{
        fmt::Debug,
        ops::{Deref, DerefMut},
        sync::{
            RwLock, RwLockReadGuard, RwLockWriteGuard,
            atomic::{AtomicBool, Ordering},
        },
    },
};

/// one entry in the in-mem accounts index
/// Represents the value for an account key in the in-memory accounts index
#[derive(Debug)]
pub struct AccountMapEntry<T> {
    /// the newest version of the account: the slot it was stored in, and where
    item: RwLock<SlotListItem<T>>,
    /// synchronization metadata for in-memory state since last flush to disk accounts index
    meta: AccountMapEntryMeta,
}

// Ensure the size of AccountMapEntry never changes unexpectedly
const _: () = assert!(size_of::<AccountMapEntry<AccountInfo>>() == 40);

impl<T: IndexValue> AccountMapEntry<T> {
    pub fn new(item: SlotListItem<T>, meta: AccountMapEntryMeta) -> Self {
        Self {
            item: RwLock::new(item),
            meta,
        }
    }

    pub fn dirty(&self) -> bool {
        self.meta.dirty.load(Ordering::Acquire)
    }

    pub fn mark_dirty(&self) {
        self.meta.dirty.store(true, Ordering::Release)
    }

    /// set dirty to false, return true if was dirty
    pub fn clear_dirty(&self) -> bool {
        self.meta
            .dirty
            .compare_exchange(true, false, Ordering::AcqRel, Ordering::Relaxed)
            .is_ok()
    }

    pub fn age(&self) -> Age {
        self.meta.age.load(Ordering::Acquire)
    }

    pub fn set_age(&self, value: Age) {
        self.meta.age.store(value, Ordering::Release)
    }

    /// set age to 'next_age' if 'self.age' is 'expected_age'
    pub fn try_exchange_age(&self, next_age: Age, expected_age: Age) {
        let _ = self.meta.age.compare_exchange(
            expected_age,
            next_age,
            Ordering::AcqRel,
            Ordering::Relaxed,
        );
    }

    /// Acquire a read lock on the item
    ///
    /// Do not call any locking function (`read_item`, `write_item`) on the same `AccountMapEntry`
    /// until the guard they return is dropped.
    pub fn read_item(&self) -> ItemReadGuard<'_, T> {
        ItemReadGuard(self.item.read().unwrap())
    }

    /// Acquire a write lock on the item
    ///
    /// Do not call any locking function (`read_item`, `write_item`) on the same `AccountMapEntry`
    /// until the guard they return is dropped.
    pub fn write_item(&self) -> ItemWriteGuard<'_, T> {
        ItemWriteGuard(self.item.write().unwrap())
    }
}

/// Holds the item lock for reading and provides read access to it.
#[derive(Debug)]
pub struct ItemReadGuard<'a, T>(RwLockReadGuard<'a, SlotListItem<T>>);

impl<T> Deref for ItemReadGuard<'_, T> {
    type Target = SlotListItem<T>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<T> ItemReadGuard<'_, T> {
    /// Returns the item, borrowed from this lock
    pub fn locked_item(&self) -> LockedSlotListItem<'_, T> {
        LockedSlotListItem(&self.0)
    }
}

/// An index item borrowed from its entry's read lock
///
/// Only an `ItemReadGuard` makes one, so holding one proves the lock is held.
#[derive(Debug, Clone, Copy)]
pub struct LockedSlotListItem<'a, T>(&'a SlotListItem<T>);

impl<T: Copy> LockedSlotListItem<'_, T> {
    pub fn slot(&self) -> Slot {
        self.0.0
    }

    pub fn info(&self) -> T {
        self.0.1
    }
}

/// Holds the item lock for writing and provides write access to it.
#[derive(Debug)]
pub struct ItemWriteGuard<'a, T>(RwLockWriteGuard<'a, SlotListItem<T>>);

impl<T> Deref for ItemWriteGuard<'_, T> {
    type Target = SlotListItem<T>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<T> DerefMut for ItemWriteGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

/// data per entry in in-mem accounts index
/// used to keep track of consistency with disk index
#[derive(Debug, Default)]
pub struct AccountMapEntryMeta {
    /// true if entry in in-mem idx has changes and needs to be written to disk
    dirty: AtomicBool,
    /// 'age' at which this entry should be purged from the cache (implements lru)
    age: AtomicAge,
}

impl AccountMapEntryMeta {
    pub fn new_dirty<T: IndexValue, U: DiskIndexValue + From<T> + Into<T>>(
        storage: &BucketMapHolder<T, U>,
        is_cached: bool,
    ) -> Self {
        AccountMapEntryMeta {
            dirty: AtomicBool::new(true),
            age: AtomicAge::new(storage.future_age_to_flush(is_cached)),
        }
    }
    pub fn new_clean<T: IndexValue, U: DiskIndexValue + From<T> + Into<T>>(
        storage: &BucketMapHolder<T, U>,
    ) -> Self {
        AccountMapEntryMeta {
            dirty: AtomicBool::new(false),
            age: AtomicAge::new(storage.future_age_to_flush(false)),
        }
    }
}

/// can be used to pre-allocate structures for insertion into accounts index outside of lock
pub enum PreAllocatedAccountMapEntry<T: IndexValue> {
    Entry(Box<AccountMapEntry<T>>),
    Raw(SlotListItem<T>),
}

impl<T: IndexValue> IsZeroLamport for PreAllocatedAccountMapEntry<T> {
    fn is_zero_lamport(&self) -> bool {
        match self {
            PreAllocatedAccountMapEntry::Entry(entry) => entry.read_item().1.is_zero_lamport(),
            PreAllocatedAccountMapEntry::Raw(raw) => raw.1.is_zero_lamport(),
        }
    }
}

impl<T: IndexValue> From<PreAllocatedAccountMapEntry<T>> for SlotListItem<T> {
    fn from(source: PreAllocatedAccountMapEntry<T>) -> SlotListItem<T> {
        match source {
            PreAllocatedAccountMapEntry::Entry(entry) => *entry.read_item(),
            PreAllocatedAccountMapEntry::Raw(raw) => raw,
        }
    }
}

impl<T: IndexValue> PreAllocatedAccountMapEntry<T> {
    /// create an entry holding (slot, account_info)
    ///
    /// This code is called when the first entry [ie. (slot,account_info)] for a pubkey is inserted into the index.
    pub fn new<U: DiskIndexValue + From<T> + Into<T>>(
        slot: Slot,
        account_info: T,
        storage: &BucketMapHolder<T, U>,
        store_raw: bool,
    ) -> PreAllocatedAccountMapEntry<T> {
        if store_raw {
            Self::Raw((slot, account_info))
        } else {
            Self::Entry(Self::allocate(slot, account_info, storage))
        }
    }

    fn allocate<U: DiskIndexValue + From<T> + Into<T>>(
        slot: Slot,
        account_info: T,
        storage: &BucketMapHolder<T, U>,
    ) -> Box<AccountMapEntry<T>> {
        let meta = AccountMapEntryMeta::new_dirty(storage, false);
        Box::new(AccountMapEntry::new((slot, account_info), meta))
    }

    pub fn into_account_map_entry<U: DiskIndexValue + From<T> + Into<T>>(
        self,
        storage: &BucketMapHolder<T, U>,
    ) -> Box<AccountMapEntry<T>> {
        match self {
            Self::Entry(entry) => entry,
            Self::Raw((slot, account_info)) => Self::allocate(slot, account_info, storage),
        }
    }
}

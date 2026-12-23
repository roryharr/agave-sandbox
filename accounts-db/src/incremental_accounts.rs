//! The accounts of an incremental snapshot, captured from the hot index: the newest version of
//! every account changed since the latest full snapshot, grouped by the slot it was written in.

use {
    crate::{
        account_info::Offset,
        account_storage::stored_account_info::StoredAccountInfo,
        account_storage_entry::AccountStorageEntry,
        append_vec::AppendVecAccountWriter,
    },
    solana_clock::Slot,
    solana_pubkey::Pubkey,
    std::{io, sync::Arc},
};

/// The accounts of an incremental snapshot written in one slot
#[derive(Debug)]
pub struct IncrementalSlot {
    slot: Slot,
    /// The storages holding the accounts, each with their offsets in ascending order
    stored: Vec<(Arc<AccountStorageEntry>, Vec<Offset>)>,
    /// The accounts that were closed
    tombstones: Vec<Pubkey>,
}

impl IncrementalSlot {
    /// Each storage's offsets must be in ascending order, so it is read in order
    pub(crate) fn new(
        slot: Slot,
        stored: Vec<(Arc<AccountStorageEntry>, Vec<Offset>)>,
        tombstones: Vec<Pubkey>,
    ) -> Self {
        debug_assert!(
            stored
                .iter()
                .all(|(_storage, offsets)| offsets.is_sorted())
        );
        Self {
            slot,
            stored,
            tombstones,
        }
    }

    pub fn slot(&self) -> Slot {
        self.slot
    }

    /// The accounts closed in this slot
    pub fn tombstones(&self) -> &[Pubkey] {
        &self.tombstones
    }

    pub fn len(&self) -> usize {
        let num_stored: usize = self.stored.iter().map(|(_, offsets)| offsets.len()).sum();
        num_stored + self.tombstones.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Writes the accounts as AppendVec records, the format of storages in snapshot archives.
    /// A closed account is written as a zero-lamport account.
    pub fn write_to(&self, output: impl io::Write) -> io::Result<()> {
        let mut writer = AppendVecAccountWriter::new(output);
        for (storage, offsets) in &self.stored {
            for offset in offsets {
                storage
                    .accounts
                    .get_stored_account_callback(*offset, |stored| writer.write_account(&stored))
                    .map_err(io::Error::other)??;
            }
        }
        for pubkey in &self.tombstones {
            writer.write_account(&StoredAccountInfo {
                pubkey,
                lamports: 0,
                owner: &Pubkey::default(),
                data: &[],
                executable: false,
                rent_epoch: 0,
            })?;
        }
        writer.flush()
    }
}

/// The accounts of an incremental snapshot, by slot in ascending order
#[derive(Debug, Default)]
pub struct IncrementalAccounts {
    slots: Vec<IncrementalSlot>,
}

impl IncrementalAccounts {
    pub(crate) fn new(slots: Vec<IncrementalSlot>) -> Self {
        debug_assert!(slots.is_sorted_by_key(|slot| slot.slot));
        Self { slots }
    }

    pub fn slots(&self) -> &[IncrementalSlot] {
        &self.slots
    }

    /// Returns the number of accounts in all slots
    pub fn num_accounts(&self) -> usize {
        self.slots.iter().map(IncrementalSlot::len).sum()
    }
}

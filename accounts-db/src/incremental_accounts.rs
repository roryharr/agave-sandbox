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

#[derive(Debug)]
pub(crate) enum IncrementalAccount {
    /// The account at `offset` in `storage`
    Stored {
        storage: Arc<AccountStorageEntry>,
        offset: Offset,
    },
    /// The account was closed
    Tombstone(Pubkey),
}

/// The accounts of an incremental snapshot written in one slot
#[derive(Debug)]
pub struct IncrementalSlot {
    slot: Slot,
    accounts: Vec<IncrementalAccount>,
}

impl IncrementalSlot {
    pub(crate) fn new(slot: Slot, mut accounts: Vec<IncrementalAccount>) -> Self {
        // Read each storage in offset order
        accounts.sort_unstable_by_key(|account| match account {
            IncrementalAccount::Stored { storage, offset } => (0, storage.id(), *offset),
            IncrementalAccount::Tombstone(_) => (1, 0, 0),
        });
        Self { slot, accounts }
    }

    pub fn slot(&self) -> Slot {
        self.slot
    }

    pub fn len(&self) -> usize {
        self.accounts.len()
    }

    pub fn is_empty(&self) -> bool {
        self.accounts.is_empty()
    }

    /// Writes the accounts as AppendVec records, the format of storages in snapshot archives.
    /// A closed account is written as a zero-lamport account.
    pub fn write_to(&self, output: impl io::Write) -> io::Result<()> {
        let mut writer = AppendVecAccountWriter::new(output);
        for account in &self.accounts {
            match account {
                IncrementalAccount::Stored { storage, offset } => {
                    storage
                        .accounts
                        .get_stored_account_callback(*offset, |stored| {
                            writer.write_account(&stored)
                        })
                        .map_err(io::Error::other)??;
                }
                IncrementalAccount::Tombstone(pubkey) => {
                    writer.write_account(&StoredAccountInfo {
                        pubkey,
                        lamports: 0,
                        owner: &Pubkey::default(),
                        data: &[],
                        executable: false,
                        rent_epoch: 0,
                    })?;
                }
            }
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

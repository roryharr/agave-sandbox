//! [`AccountData`], the opaque handle to an account's data bytes.

use {
    crate::AccountData,
    solana_account_info::debug_account_data::*,
    std::{fmt, mem::MaybeUninit, ptr, sync::Arc},
};

impl AccountData {
    pub fn as_slice(&self) -> &[u8] {
        &self.data
    }

    pub fn len(&self) -> usize {
        self.data.len()
    }

    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    /// Iterates the bytes as contiguous chunks whose concatenation is
    /// `as_slice()`, without requiring the whole range to be contiguous.
    pub fn data_chunks(&self) -> DataChunks<'_> {
        DataChunks::single(self.as_slice())
    }

    /// Returns true if the underlying bytes are shared with another clone.
    pub fn is_shared(&self) -> bool {
        Arc::strong_count(&self.data) > 1
    }

    /// Returns true if `self` and `other` share the same underlying bytes,
    /// i.e. they are clones of each other.
    pub fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.data, &other.data)
    }

    pub fn capacity(&self) -> usize {
        self.data.capacity()
    }

    fn make_mut(&mut self) -> &mut Vec<u8> {
        Arc::make_mut(&mut self.data)
    }

    /// Returns the bytes for in-place mutation if they are not shared.
    pub fn get_mut(&mut self) -> Option<&mut [u8]> {
        Arc::get_mut(&mut self.data).map(Vec::as_mut_slice)
    }

    /// Returns a mutable view of the bytes, copying them first if shared.
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        self.make_mut().as_mut_slice()
    }

    pub fn reserve(&mut self, additional: usize) {
        if let Some(data) = Arc::get_mut(&mut self.data) {
            data.reserve(additional)
        } else {
            // Allocate the final capacity up front so the bytes are copied
            // once, instead of make_mut's copy followed by a reallocation.
            let mut data = Vec::with_capacity(self.data.len().saturating_add(additional));
            data.extend_from_slice(&self.data);
            self.data = Arc::new(data);
        }
    }

    pub fn resize(&mut self, new_len: usize, value: u8) {
        self.make_mut().resize(new_len, value)
    }

    pub fn extend_from_slice(&mut self, data: &[u8]) {
        self.make_mut().extend_from_slice(data)
    }

    pub fn set_data_from_slice(&mut self, new_data: &[u8]) {
        // If the buffer isn't shared, we're going to memcpy in place.
        let Some(data) = Arc::get_mut(&mut self.data) else {
            // If the buffer is shared, the cheapest thing to do is to clone the
            // incoming slice and replace the buffer.
            self.data = Arc::new(new_data.to_vec());
            return;
        };

        let new_len = new_data.len();

        // Reserve additional capacity if needed. Here we make the assumption
        // that growing the current buffer is cheaper than doing a whole new
        // allocation to make `new_data` owned.
        //
        // This assumption holds true during CPI, especially when the account
        // size doesn't change but the account is only changed in place. And
        // it's also true when the account is grown by a small margin (the
        // realloc limit is quite low), in which case the allocator can just
        // update the allocation metadata without moving.
        //
        // Shrinking and copying in place is always faster than making
        // `new_data` owned, since shrinking boils down to updating the Vec's
        // length.

        data.reserve(new_len.saturating_sub(data.len()));

        // Safety:
        // We just reserved enough capacity. We set data::len to 0 to avoid
        // possible UB on panic (dropping uninitialized elements), do the copy,
        // finally set the new length once everything is initialized.
        #[allow(clippy::uninit_vec)]
        // this is a false positive, the lint doesn't currently special case set_len(0)
        unsafe {
            data.set_len(0);
            ptr::copy_nonoverlapping(new_data.as_ptr(), data.as_mut_ptr(), new_len);
            data.set_len(new_len);
        };
    }

    pub fn spare_capacity_mut(&mut self) -> &mut [MaybeUninit<u8>] {
        self.make_mut().spare_capacity_mut()
    }

    pub(crate) fn into_vec(mut self) -> Vec<u8> {
        std::mem::take(self.make_mut())
    }
}

impl fmt::Debug for AccountData {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut f = f.debug_struct("AccountData");
        f.field("len", &self.len());
        debug_account_data(self.as_slice(), &mut f);
        f.finish()
    }
}

impl From<Vec<u8>> for AccountData {
    fn from(data: Vec<u8>) -> Self {
        Self {
            data: Arc::new(data),
        }
    }
}

impl From<Arc<Vec<u8>>> for AccountData {
    fn from(data: Arc<Vec<u8>>) -> Self {
        Self { data }
    }
}

/// Iterator over account data as contiguous chunks.
///
/// The concatenation of the chunks is the account data. Consumers that can
/// process the data incrementally (hashing, writing to a file) should iterate
/// chunks instead of requiring one contiguous slice, so that a chunked
/// underlying representation doesn't have to materialize.
#[derive(Debug)]
pub struct DataChunks<'a> {
    chunk: Option<&'a [u8]>,
}

impl<'a> DataChunks<'a> {
    /// A single contiguous chunk.
    pub fn single(data: &'a [u8]) -> Self {
        Self { chunk: Some(data) }
    }
}

impl<'a> Iterator for DataChunks<'a> {
    type Item = &'a [u8];

    fn next(&mut self) -> Option<Self::Item> {
        self.chunk.take()
    }
}

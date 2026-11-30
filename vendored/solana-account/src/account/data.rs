//! [`AccountData`], the opaque handle to an account's data bytes.

use {
    crate::AccountData,
    solana_account_info::debug_account_data::*,
    std::{
        fmt,
        mem::MaybeUninit,
        ptr,
        sync::{Arc, OnceLock},
    },
};

/// The representation behind an [`AccountData`].
///
/// The bytes are either one contiguous buffer or a sequence of segments
/// referencing shared sources. Fragmented data reads zero-copy through
/// `data_chunks()`; callers that need one contiguous slice (`as_slice()`)
/// cause a lazily-cached materialization. All mutating methods produce
/// contiguous data, copying the segments together first if needed.
#[derive(Clone)]
pub(crate) enum Repr {
    /// One contiguous heap buffer holding all the data.
    Contiguous(Arc<Vec<u8>>),
    /// The data split across segments referencing shared sources.
    #[cfg_attr(not(feature = "dev-context-only-utils"), allow(dead_code))]
    Fragmented(Arc<SegmentList>),
}

/// Ordered segments whose concatenation is the account data.
pub(crate) struct SegmentList {
    /// Non-empty segments; their lengths sum to `len`.
    pub(crate) segments: Vec<Segment>,
    pub(crate) len: usize,
    /// Lazily materialized contiguous copy, for callers that need one slice.
    pub(crate) contiguous: OnceLock<Box<[u8]>>,
}

/// A byte range into a shared source.
#[derive(Clone, Debug)]
pub(crate) struct Segment {
    pub(crate) source: SegmentSource,
    pub(crate) offset: usize,
    pub(crate) len: usize,
}

/// Backing bytes shared by segments, potentially across many [`AccountData`]s.
#[derive(Clone, Debug)]
pub(crate) enum SegmentSource {
    /// Plain heap bytes: readable but not gather-mappable. Only built by
    /// the dev-context test constructor today.
    #[cfg_attr(not(feature = "dev-context-only-utils"), allow(dead_code))]
    Owned(Arc<Vec<u8>>),
    /// Memfd-backed and page-aligned: mappable into a kernel-COW gather.
    #[cfg(target_os = "linux")]
    Memfd(Arc<super::gather::MemfdSource>),
}

impl Segment {
    fn as_slice(&self) -> &[u8] {
        match &self.source {
            SegmentSource::Owned(bytes) => &bytes[self.offset..self.offset + self.len],
            #[cfg(target_os = "linux")]
            SegmentSource::Memfd(source) => &source.as_slice()[self.offset..self.offset + self.len],
        }
    }
}

impl SegmentList {
    /// The whole logical byte range as one slice, materializing it on first
    /// use if there is more than one segment.
    fn as_contiguous_slice(&self) -> &[u8] {
        match self.segments.as_slice() {
            [] => &[],
            [segment] => segment.as_slice(),
            _ => self.contiguous.get_or_init(|| {
                let mut bytes = Vec::with_capacity(self.len);
                for segment in &self.segments {
                    bytes.extend_from_slice(segment.as_slice());
                }
                bytes.into_boxed_slice()
            }),
        }
    }
}

impl AccountData {
    pub fn as_slice(&self) -> &[u8] {
        match &self.repr {
            Repr::Contiguous(data) => data,
            Repr::Fragmented(list) => list.as_contiguous_slice(),
        }
    }

    pub fn len(&self) -> usize {
        match &self.repr {
            Repr::Contiguous(data) => data.len(),
            Repr::Fragmented(list) => list.len,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Iterates the bytes as contiguous chunks whose concatenation is
    /// `as_slice()`, without requiring the whole range to be contiguous.
    pub fn data_chunks(&self) -> DataChunks<'_> {
        match &self.repr {
            Repr::Contiguous(data) => DataChunks::single(data),
            Repr::Fragmented(list) => DataChunks {
                inner: DataChunksInner::Segments(list.segments.iter()),
            },
        }
    }

    /// Returns true if mutating will copy the bytes: they are either shared
    /// with another clone or not held in one contiguous buffer.
    ///
    /// Serialization relies on this to never map a buffer writable into the
    /// VM while other clones can observe it.
    pub fn is_shared(&self) -> bool {
        match &self.repr {
            Repr::Contiguous(data) => Arc::strong_count(data) > 1,
            Repr::Fragmented(_) => true,
        }
    }

    /// True when `as_slice` would assemble (and cache) a contiguous copy of
    /// the bytes instead of returning a view of existing memory.
    pub fn as_slice_would_copy(&self) -> bool {
        match &self.repr {
            Repr::Contiguous(_) => false,
            Repr::Fragmented(list) => list.segments.len() > 1 && list.contiguous.get().is_none(),
        }
    }

    /// Returns true if `self` and `other` share the same underlying bytes,
    /// i.e. they are clones of each other.
    pub fn ptr_eq(&self, other: &Self) -> bool {
        match (&self.repr, &other.repr) {
            (Repr::Contiguous(left), Repr::Contiguous(right)) => Arc::ptr_eq(left, right),
            (Repr::Fragmented(left), Repr::Fragmented(right)) => Arc::ptr_eq(left, right),
            _ => false,
        }
    }

    /// The size of the contiguous buffer, i.e. `len()` plus any spare
    /// capacity usable without reallocating. Fragmented data has none.
    pub fn capacity(&self) -> usize {
        match &self.repr {
            Repr::Contiguous(data) => data.capacity(),
            Repr::Fragmented(list) => list.len,
        }
    }

    pub(crate) fn to_contiguous_vec(&self, additional_capacity: usize) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(self.len().saturating_add(additional_capacity));
        for chunk in self.data_chunks() {
            bytes.extend_from_slice(chunk);
        }
        bytes
    }

    fn make_mut(&mut self) -> &mut Vec<u8> {
        if let Repr::Fragmented(_) = &self.repr {
            self.repr = Repr::Contiguous(Arc::new(self.to_contiguous_vec(0)));
        }
        match &mut self.repr {
            Repr::Contiguous(data) => Arc::make_mut(data),
            Repr::Fragmented(_) => unreachable!("made contiguous above"),
        }
    }

    /// Returns the bytes for in-place mutation if they are held in one
    /// contiguous buffer that is not shared.
    pub fn get_mut(&mut self) -> Option<&mut [u8]> {
        match &mut self.repr {
            Repr::Contiguous(data) => Arc::get_mut(data).map(Vec::as_mut_slice),
            Repr::Fragmented(_) => None,
        }
    }

    /// Returns a mutable view of the bytes, copying them first if shared.
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        self.make_mut().as_mut_slice()
    }

    pub fn reserve(&mut self, additional: usize) {
        if let Repr::Contiguous(data) = &mut self.repr {
            if let Some(data) = Arc::get_mut(data) {
                data.reserve(additional);
                return;
            }
        }
        // Allocate the final capacity up front so the bytes are copied
        // once, instead of make_mut's copy followed by a reallocation.
        self.repr = Repr::Contiguous(Arc::new(self.to_contiguous_vec(additional)));
    }

    pub fn resize(&mut self, new_len: usize, value: u8) {
        self.make_mut().resize(new_len, value)
    }

    pub fn extend_from_slice(&mut self, data: &[u8]) {
        self.make_mut().extend_from_slice(data)
    }

    pub fn set_data_from_slice(&mut self, new_data: &[u8]) {
        // If the buffer isn't shared, we're going to memcpy in place.
        let Repr::Contiguous(data) = &mut self.repr else {
            self.repr = Repr::Contiguous(Arc::new(new_data.to_vec()));
            return;
        };
        let Some(data) = Arc::get_mut(data) else {
            // If the buffer is shared, the cheapest thing to do is to clone the
            // incoming slice and replace the buffer.
            self.repr = Repr::Contiguous(Arc::new(new_data.to_vec()));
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

    /// Builds fragmented data with one segment per chunk, for testing the
    /// fragmented paths. Production fragmented data is only created by the
    /// paged copy-on-write machinery.
    #[cfg(feature = "dev-context-only-utils")]
    pub fn from_chunks_for_tests(chunks: &[&[u8]]) -> Self {
        let segments: Vec<_> = chunks
            .iter()
            .filter(|chunk| !chunk.is_empty())
            .map(|chunk| Segment {
                source: SegmentSource::Owned(Arc::new(chunk.to_vec())),
                offset: 0,
                len: chunk.len(),
            })
            .collect();
        let len = segments.iter().map(|segment| segment.len).sum();
        Self {
            repr: Repr::Fragmented(Arc::new(SegmentList {
                segments,
                len,
                contiguous: OnceLock::new(),
            })),
        }
    }
}

impl PartialEq for AccountData {
    fn eq(&self, other: &Self) -> bool {
        if self.ptr_eq(other) {
            return true;
        }
        if self.len() != other.len() {
            return false;
        }
        // Compare chunkwise; the two sides may be chunked differently, so
        // advance through both chunk sequences comparing the overlap.
        let mut left_chunks = self.data_chunks();
        let mut right_chunks = other.data_chunks();
        let mut left: &[u8] = &[];
        let mut right: &[u8] = &[];
        loop {
            while left.is_empty() {
                match left_chunks.next() {
                    Some(chunk) => left = chunk,
                    // Chunk lengths sum to the (equal) data lengths on both
                    // sides, so the right side is exhausted too.
                    None => return true,
                }
            }
            while right.is_empty() {
                match right_chunks.next() {
                    Some(chunk) => right = chunk,
                    None => return true,
                }
            }
            let overlap = left.len().min(right.len());
            if left[..overlap] != right[..overlap] {
                return false;
            }
            left = &left[overlap..];
            right = &right[overlap..];
        }
    }
}

impl Eq for AccountData {}

impl Default for AccountData {
    fn default() -> Self {
        Self {
            repr: Repr::Contiguous(Arc::default()),
        }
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
            repr: Repr::Contiguous(Arc::new(data)),
        }
    }
}

impl From<Arc<Vec<u8>>> for AccountData {
    fn from(data: Arc<Vec<u8>>) -> Self {
        Self {
            repr: Repr::Contiguous(data),
        }
    }
}

#[cfg(feature = "wincode")]
// SAFETY: TYPE_META is left Dynamic; size_of and write delegate to the
// slice schema, which writes exactly the bytes it sizes.
unsafe impl<C: wincode::config::Config> wincode::SchemaWrite<C> for AccountData {
    type Src = Self;

    // The wire format is the plain byte-vector schema (length prefix plus
    // bytes), independent of the in-memory representation. It must not
    // change: snapshots serialize accounts through this.
    fn size_of(src: &Self::Src) -> wincode::WriteResult<usize> {
        <[u8] as wincode::SchemaWrite<C>>::size_of(src.as_slice())
    }

    fn write(writer: impl wincode::io::Writer, src: &Self::Src) -> wincode::WriteResult<()> {
        <[u8] as wincode::SchemaWrite<C>>::write(writer, src.as_slice())
    }
}

#[cfg(feature = "wincode")]
// SAFETY: TYPE_META is left Dynamic; read initializes dst exactly when it
// returns Ok, delegating to the byte-vector schema.
unsafe impl<'de, C: wincode::config::Config> wincode::SchemaRead<'de, C> for AccountData {
    type Dst = Self;

    fn read(
        reader: impl wincode::io::Reader<'de>,
        dst: &mut MaybeUninit<Self::Dst>,
    ) -> wincode::ReadResult<()> {
        let bytes = <Vec<u8> as wincode::SchemaRead<'de, C>>::get(reader)?;
        dst.write(Self::from(bytes));
        Ok(())
    }
}

#[cfg(feature = "frozen-abi")]
impl solana_frozen_abi::abi_example::AbiExample for AccountData {
    fn example() -> Self {
        Self::from(<Arc<Vec<u8>> as solana_frozen_abi::abi_example::AbiExample>::example())
    }
}

#[cfg(feature = "stable-abi")]
impl solana_frozen_abi::stable_abi::StableAbi for AccountData {
    // Sample exactly like the previous `Arc<Vec<u8>>` representation so the
    // abi digests of containing types don't change.
    fn random_with_context(
        rng: &mut (impl solana_frozen_abi::rand::RngCore + ?Sized),
        _ctx: (),
    ) -> Self {
        Self::from(<Arc<Vec<u8>> as solana_frozen_abi::stable_abi::StableAbi>::random(rng))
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
    inner: DataChunksInner<'a>,
}

#[derive(Debug)]
enum DataChunksInner<'a> {
    Single(Option<&'a [u8]>),
    Segments(std::slice::Iter<'a, Segment>),
}

impl<'a> DataChunks<'a> {
    /// A single contiguous chunk.
    pub fn single(data: &'a [u8]) -> Self {
        Self {
            inner: DataChunksInner::Single(Some(data)),
        }
    }
}

impl<'a> Iterator for DataChunks<'a> {
    type Item = &'a [u8];

    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.inner {
            DataChunksInner::Single(chunk) => chunk.take(),
            DataChunksInner::Segments(segments) => segments.next().map(Segment::as_slice),
        }
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{Account, AccountSharedData},
        solana_pubkey::Pubkey,
    };

    fn fragmented(chunks: &[&[u8]]) -> AccountData {
        let account_data = AccountData::from_chunks_for_tests(chunks);
        assert!(matches!(account_data.repr, Repr::Fragmented(_)));
        account_data
    }

    #[test]
    fn test_fragmented_read() {
        let account_data = fragmented(&[b"hello", b" ", b"world"]);
        assert_eq!(account_data.len(), 11);
        assert!(!account_data.is_empty());
        assert_eq!(
            account_data.data_chunks().collect::<Vec<_>>(),
            [b"hello".as_slice(), b" ", b"world"]
        );
        // as_slice materializes (and caches) one contiguous copy
        assert_eq!(account_data.as_slice(), b"hello world");
        assert_eq!(
            account_data.as_slice().as_ptr(),
            account_data.as_slice().as_ptr()
        );
    }

    #[test]
    fn test_fragmented_single_segment_reads_without_materializing() {
        let account_data = fragmented(&[b"hello"]);
        let Repr::Fragmented(list) = &account_data.repr else {
            unreachable!()
        };
        assert_eq!(account_data.as_slice(), b"hello");
        assert!(list.contiguous.get().is_none());
    }

    #[test]
    fn test_fragmented_eq() {
        let contiguous = AccountData::from(b"hello world".to_vec());
        assert_eq!(fragmented(&[b"hello", b" ", b"world"]), contiguous);
        assert_eq!(contiguous, fragmented(&[b"hello", b" ", b"world"]));
        // same bytes, different chunk boundaries
        assert_eq!(
            fragmented(&[b"hel", b"lo world"]),
            fragmented(&[b"hello ", b"world"])
        );
        assert_ne!(
            fragmented(&[b"hello", b" ", "worlD".as_bytes()]),
            contiguous
        );
        // same length, difference within a chunk overlap
        assert_ne!(
            fragmented(&[b"hel", b"lo world"]),
            fragmented(&[b"hellO ", b"world"])
        );
        assert_ne!(
            fragmented(&[b"hello"]),
            AccountData::from(b"hello world".to_vec())
        );
    }

    #[test]
    fn test_fragmented_is_shared_and_mutation_materializes() {
        let account_data = fragmented(&[b"hello", b" ", b"world"]);
        // fragmented data always copies on mutation, so it reports shared
        assert!(account_data.is_shared());
        assert!(account_data.clone().get_mut().is_none());

        let mut resized = account_data.clone();
        resized.resize(13, b'!');
        assert!(matches!(resized.repr, Repr::Contiguous(_)));
        assert!(!resized.is_shared());
        assert_eq!(resized.as_slice(), b"hello world!!");

        let mut extended = account_data.clone();
        extended.extend_from_slice(b"!!");
        assert_eq!(extended.as_slice(), b"hello world!!");

        let mut mutated = account_data.clone();
        mutated.as_mut_slice()[0] = b'H';
        assert_eq!(mutated.as_slice(), b"Hello world");

        let mut replaced = account_data.clone();
        replaced.set_data_from_slice(b"bye");
        assert_eq!(replaced.as_slice(), b"bye");

        let mut reserved = account_data.clone();
        reserved.reserve(100);
        assert!(reserved.capacity() >= 111);
        assert_eq!(reserved.as_slice(), b"hello world");

        // the original is untouched throughout
        assert_eq!(account_data.as_slice(), b"hello world");
    }

    #[test]
    fn test_fragmented_ptr_eq() {
        let account_data = fragmented(&[b"hello", b" ", b"world"]);
        let clone = account_data.clone();
        assert!(account_data.ptr_eq(&clone));
        assert!(!account_data.ptr_eq(&fragmented(&[b"hello", b" ", b"world"])));
        // equal bytes, different representation
        let contiguous = AccountData::from(b"hello world".to_vec());
        assert!(!account_data.ptr_eq(&contiguous));
        assert_eq!(account_data, contiguous);
    }

    #[test]
    fn test_fragmented_into_vec() {
        let mut account = AccountSharedData::empty(1, &Pubkey::new_unique());
        account.data = fragmented(&[b"hello", b" ", b"world"]);
        let converted = Account::from(account);
        assert_eq!(converted.data, b"hello world");
    }
}

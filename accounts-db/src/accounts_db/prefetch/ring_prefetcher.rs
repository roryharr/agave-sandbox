//! The prefetch thread on io_uring. Each pass of its loop does two things:
//! - dispatch: takes up to `MAX_PUBKEYS_PER_PASS` pubkeys and pushes a read of each account that
//!   is not cached or already being read
//! - handle completions: handles completed reads, and waits briefly for one only when the queue
//!   is empty
//!
//! Each account is read in up to two steps. The first reads its meta entry, which is at most a
//! page and holds nearly every account in full. If it does not, the second reads the data entry
//! straight into the account's own buffer. That read runs on an iowq thread because copying a
//! large account would otherwise stall the ring for milliseconds.
//!
//! The ring is `agave_fs`'s `RingFileReader`. It runs each read and hands it back when it
//! completes, and the thread stores its account in the read cache with
//! `PrefetchesInFlight::finish`.

use {
    super::{
        AccountRead, PrefetchAccountsStats, PrefetchAccountsStatsSub, PrefetchDb,
        PrefetchesInFlight,
    },
    crate::{
        account_storage::meta_entry_read::META_ENTRY_BUFFER_SIZE,
        accounts_db::ring_account_read::{Completed, ReadOp},
        accounts_file::AccountsFileError,
    },
    agave_fs::RingFileReader,
    log::*,
    shaq::mpmc::Consumer,
    solana_account::AccountSharedData,
    solana_pubkey::Pubkey,
    std::{
        collections::VecDeque,
        io, mem,
        num::NonZeroUsize,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::{Duration, Instant},
    },
};

/// Maximum number of reads in flight at once. This prevents the prefetcher from using all of the
/// disk's bandwidth. At 100µs per read from disk, 64 in flight is at most 640K reads per second.
/// Mainnet peaked at 64 at an epoch boundary when the cap was 256.
const MAX_IN_FLIGHT: u32 = 64;
/// How long to wait for a completion when reads are in flight and the queue is empty. Pubkeys
/// that arrive during the wait are not seen until it ends, so it is kept short.
const COMPLETION_WAIT: Duration = Duration::from_micros(10);
/// Experiment: how long each submit setting runs before the sweep moves to the next
const SWEEP_STEP: Duration = Duration::from_secs(15 * 60);
/// Experiment: the number of submit batch depths swept, 1 to 64 in powers of 2
const SWEEP_NUM_DEPTHS: u64 = 7;
/// Maximum number of pubkeys a pass takes from the queue. Completions are handled every
/// `submit_batch` reads and at the end of each pass, so this bounds how long they wait behind
/// pubkeys that push no read. It can exceed `MAX_IN_FLIGHT` because it counts pubkeys and not reads. Once
/// `MAX_IN_FLIGHT` reads are in flight, the prefetch of another account is dropped.
const MAX_PUBKEYS_PER_PASS: NonZeroUsize = NonZeroUsize::new(128).unwrap();
/// How long an idle thread waits for pubkeys before checking whether to exit
const IDLE_WAIT: Duration = Duration::from_millis(10);
/// Meta entry reads faster than this were likely served from the page cache. Page cache reads take
/// a few µs and disk reads about 100µs.
const PAGE_CACHE_READ_US: u64 = 20;

/// A read account, or why it could not be read
type CompletedAccount = (AccountRead, Result<AccountSharedData, AccountsFileError>);

pub struct RingPrefetcher {
    /// each read in flight carries its account's state
    reader: RingFileReader<ReadOp>,
    /// reads pushed since the last submit
    num_queued: usize,
    /// Number of queued reads that are submitted together. Each submit is a syscall, so a pass
    /// submits once per this many reads and once at its end, not once per read. Swept.
    submit_batch: usize,
    /// whether follow-up reads are submitted as soon as `reap` queues them, or with the next batch.
    /// Swept.
    submit_follow_ups_inline: bool,
    /// when the submit sweep started
    sweep_start: Instant,
    completed: VecDeque<CompletedAccount>,
    /// what this pass did so far
    pass_stats: PrefetchAccountsStatsSub,
    /// Meta entry read buffers, one per read in flight and allocated once. Data that does not fit
    /// is read into a buffer of its own, which becomes the account's.
    meta_entry_buffers: Vec<Vec<u8>>,
    db: PrefetchDb,
    stats: Arc<PrefetchAccountsStats>,
    in_flight: PrefetchesInFlight,
}

impl RingPrefetcher {
    pub fn new(db: PrefetchDb, stats: Arc<PrefetchAccountsStats>) -> io::Result<Self> {
        let reader = RingFileReader::new(MAX_IN_FLIGHT)?;
        Ok(Self {
            reader,
            num_queued: 0,
            submit_batch: 0,
            submit_follow_ups_inline: false,
            sweep_start: Instant::now(),
            completed: VecDeque::with_capacity(MAX_IN_FLIGHT as usize),
            pass_stats: PrefetchAccountsStatsSub::default(),
            meta_entry_buffers: (0..MAX_IN_FLIGHT)
                .map(|_| Vec::with_capacity(META_ENTRY_BUFFER_SIZE))
                .collect(),
            db,
            stats,
            in_flight: PrefetchesInFlight::default(),
        })
    }

    /// Runs until `exit` is set. Dropping the reader then waits for the reads in flight.
    pub fn run(mut self, consumer: &Consumer<Pubkey>, exit: &AtomicBool) {
        if let Err(err) = self.do_run(consumer, exit) {
            error!("prefetch thread stopped: {err}");
        }
    }

    fn do_run(&mut self, consumer: &Consumer<Pubkey>, exit: &AtomicBool) -> io::Result<()> {
        while !exit.load(Ordering::Relaxed) {
            self.update_submit_sweep();
            let pubkeys = if self.in_flight.is_empty() {
                // nothing in flight means no completions to handle, so block until pubkeys arrive
                match consumer.reserve_read_batch_timeout(MAX_PUBKEYS_PER_PASS, IDLE_WAIT) {
                    Ok(pubkeys) => Some(pubkeys),
                    // timed out: wait again
                    Err(_) => continue,
                }
            } else {
                consumer.try_reserve_read_batch(MAX_PUBKEYS_PER_PASS)
            };

            // a short batch means the queue is empty
            let queue_empty = pubkeys
                .as_ref()
                .is_none_or(|pubkeys| pubkeys.len() < MAX_PUBKEYS_PER_PASS.get());

            if let Some(pubkeys) = pubkeys {
                // the batch holds its queue slots until it drops, before waiting on the ring
                self.dispatch(pubkeys.iter().copied())?;
            }
            if queue_empty && !self.in_flight.is_empty() {
                // nothing else to do, so wait briefly for a read to complete
                self.pass_stats.num_submits += 1;
                self.reader.submit_and_wait(COMPLETION_WAIT)?;
                // the wait submitted any queued reads too
                self.num_queued = 0;
            }
            self.submit_and_handle_completions()?;
            let pass_stats = mem::take(&mut self.pass_stats);
            self.stats.accumulate_sub_stats(pass_stats);
        }
        Ok(())
    }

    /// Experiment: moves to the next submit setting every `SWEEP_STEP`. Each of the 14 settings
    /// runs once per cycle: every batch depth with follow-ups submitted inline, then every batch
    /// depth without.
    fn update_submit_sweep(&mut self) {
        let step = self.sweep_start.elapsed().as_secs() / SWEEP_STEP.as_secs();
        let submit_batch = 1 << (step % SWEEP_NUM_DEPTHS);
        let submit_follow_ups_inline = (step / SWEEP_NUM_DEPTHS).is_multiple_of(2);
        if (submit_batch, submit_follow_ups_inline)
            != (self.submit_batch, self.submit_follow_ups_inline)
        {
            info!(
                "prefetch submit sweep: batch depth {submit_batch}, follow-ups submitted inline \
                 {submit_follow_ups_inline}"
            );
            self.submit_batch = submit_batch;
            self.submit_follow_ups_inline = submit_follow_ups_inline;
        }
        self.pass_stats.submit_batch = self.submit_batch;
        self.pass_stats.submit_follow_ups_inline = self.submit_follow_ups_inline;
    }

    /// Pushes a read of each account that is not cached or already being read
    fn dispatch(&mut self, pubkeys: impl ExactSizeIterator<Item = Pubkey>) -> io::Result<()> {
        self.pass_stats.num_received += pubkeys.len() as u64;
        for pubkey in pubkeys {
            if let Some(account) = self.in_flight.start(&self.db, pubkey, &mut self.pass_stats) {
                self.push_read(account)?;
            }
        }
        Ok(())
    }

    /// Pushes a read of the account's meta entry
    fn push_read(&mut self, account: AccountRead) -> io::Result<()> {
        self.pass_stats.max_in_flight = self.pass_stats.max_in_flight.max(self.in_flight.len());
        // a buffer from the pool of one per read in flight
        let buffer = self
            .meta_entry_buffers
            .pop()
            .unwrap_or_else(|| Vec::with_capacity(META_ENTRY_BUFFER_SIZE));
        let (pubkey, slot) = (account.pubkey, account.slot);
        match ReadOp::try_new_meta_entry_read(account, buffer) {
            Ok(read) => match self.reader.try_push(read) {
                Ok(()) => self.num_queued += 1,
                // the reader is full, so drop this prefetch
                Err(read) => {
                    self.meta_entry_buffers.push(read.buf);
                    self.pass_stats.num_dropped_io_uring_queue_full += 1;
                    self.in_flight
                        .finish(&self.db, pubkey, slot, None, &mut self.pass_stats);
                }
            },
            Err(_) => {
                self.pass_stats.num_past_end += 1;
                self.in_flight
                    .finish(&self.db, pubkey, slot, None, &mut self.pass_stats);
            }
        }
        if self.num_queued >= self.submit_batch {
            self.submit_and_handle_completions()?;
        }
        Ok(())
    }

    /// Submits queued reads, then handles every completed read. Page cache hits complete during the
    /// submit, so their accounts finish without waiting for the next pass.
    fn submit_and_handle_completions(&mut self) -> io::Result<()> {
        if self.in_flight.is_empty() {
            return Ok(());
        }
        self.submit()?;
        self.reader.reap(|read| {
            let op = read.context;
            // from push to completion, so it includes time queued
            let read_us = op.pushed().elapsed().as_micros() as u64;
            Self::count_read(&mut self.pass_stats, op.is_data_read(), read_us);
            let (completed, meta_entry_buffer) = op.complete(read.res, read.buf);
            self.meta_entry_buffers.extend(meta_entry_buffer);
            match completed {
                Completed::Account(account, account_data) => {
                    self.completed.push_back((account, account_data));
                    None
                }
                Completed::NextRead(next_read) => {
                    self.num_queued += 1;
                    Some(next_read)
                }
            }
        })?;
        if self.submit_follow_ups_inline && self.num_queued > 0 {
            // Submit follow-up reads now rather than with the next batch, which may be a pass away.
            // Their completions are handled by the next reap.
            self.submit()?;
        }
        while let Some((account, account_data)) = self.completed.pop_front() {
            // a failed read is left to a load on the critical path
            self.in_flight.finish(
                &self.db,
                account.pubkey,
                account.slot,
                account_data.ok(),
                &mut self.pass_stats,
            );
        }
        Ok(())
    }

    /// Submits the queued reads, if there are any
    fn submit(&mut self) -> io::Result<()> {
        if self.num_queued == 0 {
            return Ok(());
        }
        self.pass_stats.num_submits += 1;
        self.reader.submit()?;
        self.num_queued = 0;
        Ok(())
    }

    /// Counts a completed read and how long it took
    fn count_read(pass_stats: &mut PrefetchAccountsStatsSub, is_data_read: bool, read_us: u64) {
        if is_data_read {
            pass_stats.num_data_reads += 1;
        } else if read_us < PAGE_CACHE_READ_US {
            pass_stats.num_page_cache_reads += 1;
        } else {
            pass_stats.num_disk_reads += 1;
        }
        pass_stats.read_us += read_us;
        pass_stats.max_read_us = pass_stats.max_read_us.max(read_us);
    }
}

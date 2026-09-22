use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use pm_orderbook::recorded::{
    RecordedBookAction, ReferenceReplayDependency, ReferenceRootInput, MAX_RECORDED_BOOK_ACTIONS,
};
use pm_orderbook::{DirtyReason, OrderBook};
use thiserror::Error;

use crate::discovery::{DiscoveredMarket, SubscriptionDiff, SubscriptionSet};
use crate::reference_evidence::{
    ReferenceAssetEvidence, ReferenceBookState, ReferenceCausalContext, ReferenceDisposition,
    ReferenceIngressFence, ReferenceJournalCheckpoint, ReferenceJournalHandle,
    ReferenceJournalRecord, ReferenceLineageDescriptor, ReferenceLineageStatus,
    ReferenceMaterializedAnchor, ReferenceMutationSource, ReferenceTransition, WsCausalContext,
    REFERENCE_JOURNAL_SCHEMA_VERSION,
};

/// A validated change to the asset ids represented by a [`BookSet`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BookSetUpdate {
    /// Asset ids that are no longer part of the desired subscription.
    pub removed_assets: Vec<String>,
    /// Asset ids newly added to the desired subscription.
    pub added_assets: Vec<String>,
}

/// Frozen pre-retirement book authority retained only long enough to publish an immutable
/// reference-proof archive. It is never reinserted into the live catalog or book set.
#[derive(Clone, Debug)]
pub(crate) struct RetiredReferenceAsset {
    pub(crate) book: OrderBook,
    lineage: ReferenceLineageDescriptor,
    global_invalidation_epoch: u64,
    journal: ReferenceJournalHandle,
    retirement_boundary: ReferenceJournalCheckpoint,
}

/// Frozen projections and the first real closing record. The live book is already mutated;
/// only the independent verifier may reconstruct the complete pre-closure book from these inputs.
#[derive(Clone, Debug)]
pub(crate) struct ClosedReferencePrefix {
    pub(crate) prefix: ReferenceLineageDescriptor,
    pub(crate) closure: ReferenceJournalRecord,
    pub(crate) journal: ReferenceJournalHandle,
}

const MAX_PENDING_CLOSED_PREFIXES: usize = 256;

impl RetiredReferenceAsset {
    pub(crate) fn root_causal_seq(&self) -> Option<u64> {
        self.lineage.root_causal_seq
    }

    /// Captures a fresh ingress/checkpoint fence around the frozen pre-retirement lineage.
    ///
    /// The journal handle remains live after catalog retirement, so a publisher retry can wait
    /// for accepted raw/journal records to become durable without reviving the retired book.
    pub(crate) fn fenced_reference_evidence(
        &self,
        fence_started_at_ms: u64,
    ) -> ReferenceAssetEvidence {
        let current = self.journal.checkpoint();
        let mut checkpoint = self.retirement_boundary.clone();
        checkpoint.persisted_causal_seq = current
            .persisted_causal_seq
            .min(checkpoint.accepted_causal_seq);
        checkpoint.writer_alive = current.writer_alive;
        checkpoint.raw = current.raw.clone();
        let boundary_is_durable = checkpoint.persisted_causal_seq == checkpoint.accepted_causal_seq
            && current.raw.persisted_record_id == current.raw.accepted_record_id
            && current.raw.ingress_completed_seq == current.raw.ingress_started_seq
            && checkpoint.raw.gap_epoch == self.retirement_boundary.raw.gap_epoch;
        let ingress_fence = boundary_is_durable.then_some(ReferenceIngressFence {
            started_at_ms: fence_started_at_ms,
            ingress_seq: current.raw.ingress_started_seq,
        });
        ReferenceAssetEvidence {
            global_invalidation_epoch: self.global_invalidation_epoch,
            lineage: self.lineage.clone(),
            journal: checkpoint,
            ingress_fence,
        }
    }
}

impl BookSetUpdate {
    /// Whether the desired WebSocket asset set stayed unchanged.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.removed_assets.is_empty() && self.added_assets.is_empty()
    }
}

/// A discovery update could not be applied to the current book collection.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum BookSetError {
    /// Two conditions attempted to own the same globally unique asset id.
    #[error(
        "asset {asset_id} is assigned to both condition {existing_market} and {incoming_market}"
    )]
    AssetCollision {
        /// Conflicting asset id.
        asset_id: String,
        /// Condition already associated with the asset.
        existing_market: String,
        /// Condition in the incoming market.
        incoming_market: String,
    },
    /// An added condition was already present.
    #[error("subscription diff tried to add existing condition {condition_id}")]
    AddedConditionAlreadyPresent {
        /// Duplicate condition id.
        condition_id: String,
    },
    /// A removed condition was absent.
    #[error("subscription diff tried to remove missing condition {condition_id}")]
    RemovedConditionMissing {
        /// Missing condition id.
        condition_id: String,
    },
    /// A changed condition did not match the version currently installed.
    #[error("subscription diff for condition {condition_id} is stale")]
    StaleChangedCondition {
        /// Condition id whose previous value did not match.
        condition_id: String,
    },
}

/// In-memory order books keyed by Polymarket outcome asset id.
///
/// The market map is retained alongside the books so a T2.1 [`SubscriptionDiff`] can be applied
/// atomically and unknown messages can be related back to every asset in a condition.
#[derive(Clone, Debug, Default)]
pub struct BookSet {
    books: BTreeMap<String, OrderBook>,
    markets: BTreeMap<String, DiscoveredMarket>,
    reference_evidence: ReferenceEvidenceStore,
}

#[derive(Clone, Debug, Default)]
struct ReferenceEvidenceStore {
    journal: Option<ReferenceJournalHandle>,
    next_causal_seq: u64,
    global_invalidation_epoch: u64,
    lineages: BTreeMap<String, ReferenceLineageDescriptor>,
    replay_spans: BTreeMap<String, ReferenceReplaySpan>,
    ready_anchors: BTreeMap<(String, u64), ReferenceMaterializedAnchor>,
    closed_prefixes: VecDeque<ClosedReferencePrefix>,
    // None generation denotes a known disconnected stream awaiting its next subscription.
    transport_replay_stream: Option<(Option<u64>, String, u64)>,
}

#[derive(Clone, Debug)]
struct ReferenceReplaySpan {
    origin: u64,
    tail_state: ReferenceBookState,
    condition_id: String,
    raw_gap_epoch: u64,
    min_raw: Option<u64>,
    max_raw: Option<u64>,
}

/// Recording ownership of a saved transport episode. An unhealthy enabled writer is not Disabled.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum RecordingContinuity {
    Disabled,
    Enabled { run_id: String, gap_epoch: u64 },
}

/// Cloneable, synchronized access to the one live [`BookSet`] shared by WS and REST resync.
///
/// Locks are held only while applying in-memory state transitions. In particular, the resync
/// worker releases the write lock before awaiting REST, so WebSocket updates can still reach the
/// T1.3 fail-closed state machine while a snapshot is in flight.
#[derive(Clone, Debug)]
pub struct SharedBookSet {
    inner: Arc<RwLock<BookSet>>,
}

impl SharedBookSet {
    /// Wraps a book collection for shared WS/resync access.
    #[must_use]
    pub fn new(books: BookSet) -> Self {
        Self {
            inner: Arc::new(RwLock::new(books)),
        }
    }

    /// Acquires read-only access, retaining state even if another task previously panicked.
    pub fn read(&self) -> RwLockReadGuard<'_, BookSet> {
        self.inner
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Acquires mutable access, retaining state even if another task previously panicked.
    pub fn write(&self) -> RwLockWriteGuard<'_, BookSet> {
        self.inner
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl From<BookSet> for SharedBookSet {
    fn from(books: BookSet) -> Self {
        Self::new(books)
    }
}

impl BookSet {
    /// Creates an empty collection.
    #[must_use]
    pub fn new() -> Self {
        Self {
            books: BTreeMap::new(),
            markets: BTreeMap::new(),
            reference_evidence: ReferenceEvidenceStore::default(),
        }
    }

    /// Creates one resyncing book for each asset in the supplied markets.
    pub fn from_markets<I>(markets: I) -> Result<Self, BookSetError>
    where
        I: IntoIterator<Item = DiscoveredMarket>,
    {
        let markets = markets
            .into_iter()
            .map(|market| (market.condition_id.clone(), market))
            .collect::<BTreeMap<_, _>>();
        Self::from_market_map(markets, None)
    }

    /// Creates books from the latest T2.1 subscription set.
    pub fn from_subscriptions(subscriptions: &SubscriptionSet) -> Result<Self, BookSetError> {
        Self::from_markets(subscriptions.markets().values().cloned())
    }

    fn from_market_map(
        markets: BTreeMap<String, DiscoveredMarket>,
        previous_books: Option<&BTreeMap<String, OrderBook>>,
    ) -> Result<Self, BookSetError> {
        let mut books: BTreeMap<String, OrderBook> = BTreeMap::new();
        for market in markets.values() {
            for asset_id in market.asset_ids() {
                if let Some(existing) = books.get(asset_id) {
                    return Err(BookSetError::AssetCollision {
                        asset_id: asset_id.to_owned(),
                        existing_market: existing.market().to_owned(),
                        incoming_market: market.condition_id.clone(),
                    });
                }

                let book = previous_books
                    .and_then(|previous| previous.get(asset_id))
                    .filter(|book| book.market() == market.condition_id)
                    .cloned()
                    .unwrap_or_else(|| {
                        OrderBook::new(asset_id.to_owned(), market.condition_id.clone())
                    });
                books.insert(asset_id.to_owned(), book);
            }
        }
        Ok(Self {
            books,
            markets,
            reference_evidence: ReferenceEvidenceStore::default(),
        })
    }

    /// Installs the companion causal journal before live mutations begin.
    pub fn install_reference_journal(&mut self, journal: ReferenceJournalHandle) {
        let run_id = journal.run_id().to_owned();
        self.reference_evidence.journal = Some(journal);
        self.reference_evidence.next_causal_seq = 0;
        self.reference_evidence.global_invalidation_epoch = 0;
        self.reference_evidence.lineages = self
            .books
            .keys()
            .map(|asset_id| {
                (
                    asset_id.clone(),
                    ReferenceLineageDescriptor::incomplete(
                        run_id.clone(),
                        "awaiting_verified_ws_root",
                    ),
                )
            })
            .collect();
        self.reference_evidence.replay_spans.clear();
        for asset in self.asset_ids() {
            self.record_pristine_origin(&asset);
        }
    }

    fn record_pristine_origin(&mut self, asset: &str) {
        let Some(book) = self.books.get(asset) else {
            return;
        };
        if *book != OrderBook::new(asset, book.market()) {
            return;
        }
        let state = ReferenceBookState::capture(book);
        self.record_reference_ws_mutation(
            asset,
            ReferenceTransition {
                replay_actions: vec![RecordedBookAction::PristineEmpty],
                mutation_started_at_ms: crate::reference_evidence::mutation_started_at_ms(),
                source: ReferenceMutationSource::AssetGenesis,
                disposition: ReferenceDisposition::BootstrapOrigin,
                connection_generation: None,
                context: None,
                before: state.clone(),
                after: state,
                barrier_reason: None,
            },
        );
    }

    /// Returns one atomic evidence snapshot for Redis publication.
    #[must_use]
    pub fn reference_evidence(&self, asset_id: &str) -> Option<ReferenceAssetEvidence> {
        let journal = self.reference_evidence.journal.as_ref()?;
        let lineage = self.reference_evidence.lineages.get(asset_id)?.clone();
        Some(ReferenceAssetEvidence {
            global_invalidation_epoch: self.reference_evidence.global_invalidation_epoch,
            lineage,
            journal: journal.checkpoint(),
            ingress_fence: None,
        })
    }

    pub(crate) fn remember_reference_anchor(
        &mut self,
        asset_id: &str,
        root: u64,
        anchor: ReferenceMaterializedAnchor,
    ) {
        let owned = self
            .reference_evidence
            .lineages
            .get(asset_id)
            .is_some_and(|lineage| lineage.root_causal_seq == Some(root))
            || self
                .reference_evidence
                .closed_prefixes
                .iter()
                .any(|closed| {
                    closed.closure.asset_id == asset_id
                        && closed.prefix.root_causal_seq == Some(root)
                });
        if owned {
            self.reference_evidence
                .ready_anchors
                .insert((asset_id.to_owned(), root), anchor);
        }
        self.prune_reference_anchors();
    }

    fn prune_reference_anchors(&mut self) {
        self.reference_evidence
            .ready_anchors
            .retain(|(asset, root), _| {
                self.reference_evidence
                    .lineages
                    .get(asset)
                    .is_some_and(|lineage| lineage.root_causal_seq == Some(*root))
                    || self
                        .reference_evidence
                        .closed_prefixes
                        .iter()
                        .any(|closed| {
                            closed.closure.asset_id == *asset
                                && closed.prefix.root_causal_seq == Some(*root)
                        })
            });
    }

    pub(crate) fn take_closed_reference_prefixes(
        &mut self,
    ) -> Vec<(ClosedReferencePrefix, ReferenceMaterializedAnchor)> {
        let mut ready = Vec::new();
        for closed in self.reference_evidence.closed_prefixes.drain(..) {
            let key = (
                closed.closure.asset_id.clone(),
                closed.prefix.root_causal_seq.unwrap_or(0),
            );
            if let Some(anchor) = self.reference_evidence.ready_anchors.get(&key).cloned() {
                ready.push((closed, anchor));
            } else {
                tracing::warn!(asset_id = %key.0, root_causal_seq = key.1,
                    event_type = "closed_prefix_anchor_missing", "closed prefix lacks an Applied Ready anchor");
            }
        }
        self.prune_reference_anchors();
        ready
    }

    /// A normal full WS book can extend an already verified lineage, including metadata that
    /// the wire snapshot omits but the prior book retains. Recovery still establishes a new root.
    pub(crate) fn can_extend_reference_ws_book(
        &self,
        asset_id: &str,
        context: &WsCausalContext,
        before: &ReferenceBookState,
        after: &ReferenceBookState,
    ) -> bool {
        self.reference_evidence
            .lineages
            .get(asset_id)
            .is_some_and(|lineage| {
                lineage.is_complete()
                    && lineage.root_causal_seq.is_some_and(|root| root > 0)
                    && lineage.tail_state.as_ref() == Some(before)
                    && lineage.run_id == context.raw.run_id
                    && lineage.connection_generation == Some(context.connection_generation)
                    && lineage.raw_gap_epoch == Some(context.raw.gap_epoch)
                    && before.is_verified()
                    && after.is_verified()
                    && (before.recovery_incarnation, before.recovery_revision)
                        == (after.recovery_incarnation, after.recovery_revision)
            })
    }

    /// Captures a publisher-only ingress fence around the book/lineage/checkpoint snapshot.
    /// The caller samples `fence_started_at_ms` before acquiring this `BookSet` read lock.
    #[must_use]
    pub(crate) fn fenced_reference_evidence(
        &self,
        asset_id: &str,
        fence_started_at_ms: u64,
    ) -> Option<ReferenceAssetEvidence> {
        let journal = self.reference_evidence.journal.as_ref()?;
        let first = journal.ingress_sequences();
        let lineage = self.reference_evidence.lineages.get(asset_id)?.clone();
        let checkpoint = journal.checkpoint();
        let second = journal.ingress_sequences();
        let ingress_fence =
            (first == second && first.0 == first.1).then_some(ReferenceIngressFence {
                started_at_ms: fence_started_at_ms,
                ingress_seq: first.0,
            });
        Some(ReferenceAssetEvidence {
            global_invalidation_epoch: self.reference_evidence.global_invalidation_epoch,
            lineage,
            journal: checkpoint,
            ingress_fence,
        })
    }

    /// Monotonic latch changed whenever one journal gap invalidates all assets or a lifecycle
    /// boundary deliberately installs all-asset barriers. Redis uses it to force a full DEL
    /// sweep instead of waiting for each otherwise-idle asset to emit a new publication intent.
    #[must_use]
    pub(crate) fn reference_global_invalidation_epoch(&self) -> u64 {
        self.reference_evidence.global_invalidation_epoch
    }

    /// Whether both append-only evidence writers are currently able to extend a proof.
    #[must_use]
    pub(crate) fn reference_writers_healthy(&self) -> Option<bool> {
        let checkpoint = self.reference_evidence.journal.as_ref()?.checkpoint();
        Some(checkpoint.writer_alive && checkpoint.raw.writer_alive)
    }

    /// Latest process-wide raw-recording gap epoch, used as a publisher safety latch.
    #[must_use]
    pub(crate) fn reference_raw_gap_epoch(&self) -> Option<u64> {
        Some(
            self.reference_evidence
                .journal
                .as_ref()?
                .checkpoint()
                .raw
                .gap_epoch,
        )
    }

    pub(crate) fn reference_evidence_failure_notify(&self) -> Option<Arc<tokio::sync::Notify>> {
        Some(
            self.reference_evidence
                .journal
                .as_ref()?
                .evidence_failure_notify(),
        )
    }

    /// Records one WS mutation while this `BookSet` remains protected by its write lock.
    pub fn record_reference_ws_mutation(
        &mut self,
        asset_id: &str,
        transition: ReferenceTransition,
    ) {
        let ReferenceTransition {
            replay_actions,
            mutation_started_at_ms,
            source,
            mut disposition,
            connection_generation,
            context,
            before,
            after,
            mut barrier_reason,
        } = transition;
        let Some(journal) = self.reference_evidence.journal.clone() else {
            return;
        };
        let causal_seq = self.reference_evidence.next_causal_seq.saturating_add(1);
        self.reference_evidence.next_causal_seq = causal_seq;
        let condition_id = self
            .books
            .get(asset_id)
            .map(|book| book.market().to_owned())
            .unwrap_or_default();
        let connection_generation = connection_generation.or_else(|| {
            context
                .as_ref()
                .map(ReferenceCausalContext::connection_generation)
        });
        let checkpoint = journal.checkpoint();
        let raw = context.as_ref().and_then(ReferenceCausalContext::raw);
        let input_valid = raw.is_none_or(|raw| {
            raw.raw_record_id > 0
                && raw.run_id == journal.run_id()
                && raw.gap_epoch == checkpoint.raw.gap_epoch
        });
        let needs_input = replay_actions.iter().any(|action| {
            matches!(
                action,
                RecordedBookAction::ApplyBook
                    | RecordedBookAction::CompleteResync
                    | RecordedBookAction::CompleteWsSession
                    | RecordedBookAction::PriceChange
                    | RecordedBookAction::TickSize
                    | RecordedBookAction::LastTrade
            )
        });
        let actions_valid = (!needs_input || context.is_some())
            && !replay_actions.is_empty()
            && replay_actions.len() <= MAX_RECORDED_BOOK_ACTIONS
            && (replay_actions != [RecordedBookAction::Noop] || before == after)
            && mutation_started_at_ms > 0
            && input_valid
            && checkpoint.writer_alive
            && checkpoint.raw.writer_alive;
        let previous_span = self
            .reference_evidence
            .replay_spans
            .get(asset_id)
            .filter(|span| {
                actions_valid
                    && span.condition_id == condition_id
                    && span.tail_state == before
                    && span.raw_gap_epoch == checkpoint.raw.gap_epoch
            })
            .cloned();
        let recovery_commit = after.is_verified()
            && replay_actions.iter().any(|action| {
                matches!(
                    action,
                    RecordedBookAction::CompleteResync
                        | RecordedBookAction::CompleteWsSession
                        | RecordedBookAction::Finalize
                )
            });
        let public_continuity =
            self.reference_evidence
                .lineages
                .get(asset_id)
                .is_some_and(|lineage| {
                    lineage.is_complete()
                        && lineage.tail_state.as_ref() == Some(&before)
                        && lineage.connection_generation == connection_generation
                        && lineage.raw_gap_epoch == Some(checkpoint.raw.gap_epoch)
                });
        let compound = disposition != ReferenceDisposition::VerifiedRoot
            && recovery_commit
            && previous_span.is_some()
            && (source != ReferenceMutationSource::WsQuietFinalize || !public_continuity);
        if compound {
            disposition = ReferenceDisposition::VerifiedRoot;
            barrier_reason = None;
        }
        let bootstrap_origin = compound.then(|| previous_span.as_ref().unwrap().origin);
        let record = ReferenceJournalRecord {
            replay_actions: Some(replay_actions.clone()),
            bootstrap_origin,
            schema_version: REFERENCE_JOURNAL_SCHEMA_VERSION,
            run_id: journal.run_id().to_owned(),
            causal_seq,
            mutation_started_at_ms: Some(mutation_started_at_ms),
            asset_id: asset_id.to_owned(),
            condition_id: condition_id.clone(),
            source,
            disposition,
            connection_generation,
            context: context.clone(),
            before: before.clone(),
            after: after.clone(),
            barrier_reason: barrier_reason.clone(),
        };
        if let Err(error) = journal.try_record(record.clone()) {
            let reason = match error {
                crate::reference_evidence::ReferenceJournalError::QueueFull => "journal_queue_full",
                crate::reference_evidence::ReferenceJournalError::WriterClosed => {
                    "journal_writer_closed"
                }
            };
            for lineage in self.reference_evidence.lineages.values_mut() {
                *lineage = ReferenceLineageDescriptor::incomplete(journal.run_id(), reason);
            }
            self.reference_evidence.replay_spans.clear();
            self.bump_reference_global_invalidation_epoch();
            tracing::error!(
                component = "reference_journal",
                source = "pm_marketdata",
                event_type = reason,
                asset_id,
                causal_seq,
                "causal journal gap invalidated every reference lineage"
            );
            return;
        }

        let genesis = disposition == ReferenceDisposition::BootstrapOrigin
            && replay_actions == [RecordedBookAction::PristineEmpty]
            && self
                .books
                .get(asset_id)
                .is_some_and(|book| *book == OrderBook::new(asset_id, &condition_id));
        let standalone = disposition == ReferenceDisposition::VerifiedRoot
            && !compound
            && after.is_verified()
            && context.is_some();
        let mut span = if actions_valid && (genesis || standalone) {
            Some(ReferenceReplaySpan {
                origin: causal_seq,
                tail_state: after.clone(),
                condition_id: condition_id.clone(),
                raw_gap_epoch: checkpoint.raw.gap_epoch,
                min_raw: None,
                max_raw: None,
            })
        } else {
            previous_span
        };
        if let Some(span) = &mut span {
            span.tail_state = after.clone();
            if let Some(raw) = raw {
                span.min_raw = Some(
                    span.min_raw
                        .map_or(raw.raw_record_id, |id| id.min(raw.raw_record_id)),
                );
                span.max_raw = Some(
                    span.max_raw
                        .map_or(raw.raw_record_id, |id| id.max(raw.raw_record_id)),
                );
            }
            self.reference_evidence
                .replay_spans
                .insert(asset_id.to_owned(), span.clone());
        } else {
            self.reference_evidence.replay_spans.remove(asset_id);
        }
        if disposition == ReferenceDisposition::BootstrapOrigin {
            return;
        }

        if mutation_started_at_ms > 0
            && barrier_reason.as_deref() != Some("asset_retired")
            && (matches!(
                disposition,
                ReferenceDisposition::VerifiedRoot | ReferenceDisposition::Barrier
            ) || barrier_reason.is_some())
        {
            if let Some(prefix) = self
                .reference_evidence
                .lineages
                .get(asset_id)
                .filter(|lineage| {
                    lineage.is_complete()
                        && lineage.root_causal_seq.is_some_and(|root| root > 0)
                        && lineage.tail_state.as_ref() == Some(&before)
                        && lineage.run_id == journal.run_id()
                })
                .cloned()
            {
                if self.reference_evidence.closed_prefixes.len() < MAX_PENDING_CLOSED_PREFIXES {
                    self.reference_evidence
                        .closed_prefixes
                        .push_back(ClosedReferencePrefix {
                            prefix,
                            closure: record,
                            journal: journal.clone(),
                        });
                } else {
                    tracing::error!(
                        asset_id,
                        causal_seq,
                        event_type = "closed_prefix_capture_overflow",
                        "closed prefix cannot be archived; bounded capture queue is full"
                    );
                }
            }
        }

        if disposition == ReferenceDisposition::VerifiedRoot {
            let Some(span) = span else {
                self.invalidate_reference_lineage(
                    asset_id,
                    journal.run_id(),
                    "root_without_replay_origin",
                );
                return;
            };
            let root_input = raw.map_or(ReferenceRootInput::JournalCommit { causal_seq }, |raw| {
                ReferenceRootInput::MainRaw {
                    raw_record_id: raw.raw_record_id,
                }
            });
            self.reference_evidence.lineages.insert(
                asset_id.to_owned(),
                ReferenceLineageDescriptor {
                    replay_dependency: Some(ReferenceReplayDependency {
                        origin_causal_seq: span.origin,
                        min_raw_record_id: span.min_raw,
                    }),
                    root_input: Some(root_input),
                    status: ReferenceLineageStatus::Complete,
                    lineage_truncated: false,
                    run_id: journal.run_id().to_owned(),
                    connection_generation,
                    root_causal_seq: Some(causal_seq),
                    tail_causal_seq: Some(causal_seq),
                    root_raw_record_id: raw.map(|raw| raw.raw_record_id),
                    tail_raw_record_id: raw.map(|raw| raw.raw_record_id),
                    max_raw_record_id: span.max_raw,
                    raw_gap_epoch: Some(span.raw_gap_epoch),
                    root_state: Some(after.clone()),
                    tail_state: Some(after),
                },
            );
            return;
        }

        if disposition == ReferenceDisposition::Barrier || barrier_reason.is_some() {
            self.invalidate_reference_lineage(
                asset_id,
                journal.run_id(),
                barrier_reason.as_deref().unwrap_or("explicit_barrier"),
            );
            return;
        }

        let Some(lineage) = self.reference_evidence.lineages.get_mut(asset_id) else {
            return;
        };
        let context_is_compatible = context.as_ref().is_some_and(|context| {
            context.raw().is_some_and(|raw| {
                raw.run_id == lineage.run_id
                    && Some(context.connection_generation()) == lineage.connection_generation
                    && Some(raw.gap_epoch) == lineage.raw_gap_epoch
            })
        });
        let deterministic_quiet_finalize = source == ReferenceMutationSource::WsQuietFinalize
            && context.is_none()
            && lineage.is_complete()
            && connection_generation == lineage.connection_generation;
        if !lineage.is_complete() || (!context_is_compatible && !deterministic_quiet_finalize) {
            *lineage = ReferenceLineageDescriptor::incomplete(
                journal.run_id(),
                "mutation_without_compatible_complete_lineage",
            );
            return;
        }
        if lineage.tail_state.as_ref() != Some(&before) {
            *lineage = ReferenceLineageDescriptor::incomplete(
                journal.run_id(),
                "mutation_before_state_did_not_match_lineage_tail",
            );
            return;
        }
        lineage.tail_causal_seq = Some(causal_seq);
        if let Some(raw) = context.as_ref().and_then(ReferenceCausalContext::raw) {
            lineage.tail_raw_record_id = Some(raw.raw_record_id);
            lineage.max_raw_record_id = Some(
                lineage
                    .max_raw_record_id
                    .unwrap_or_default()
                    .max(raw.raw_record_id),
            );
        }
        if let (Some(dependency), Some(span)) = (&mut lineage.replay_dependency, span.as_ref()) {
            dependency.min_raw_record_id = span.min_raw;
        }
        lineage.tail_state = Some(after);
    }

    /// Writes an explicit fail-closed barrier for one mapped asset.
    pub fn record_reference_barrier(
        &mut self,
        asset_id: &str,
        source: ReferenceMutationSource,
        before: ReferenceBookState,
        after: ReferenceBookState,
        reason: impl Into<String>,
        mutation_started_at_ms: u64,
    ) {
        self.record_reference_barrier_actions(
            asset_id,
            source,
            before,
            after,
            reason,
            mutation_started_at_ms,
            vec![RecordedBookAction::Noop],
        );
    }

    /// Records an atomic barrier and its exact engine calls.
    #[allow(clippy::too_many_arguments)]
    pub fn record_reference_barrier_actions(
        &mut self,
        asset_id: &str,
        source: ReferenceMutationSource,
        before: ReferenceBookState,
        after: ReferenceBookState,
        reason: impl Into<String>,
        mutation_started_at_ms: u64,
        replay_actions: Vec<RecordedBookAction>,
    ) {
        let reason = reason.into();
        self.record_reference_ws_mutation(
            asset_id,
            ReferenceTransition {
                replay_actions,
                mutation_started_at_ms,
                source,
                disposition: ReferenceDisposition::Barrier,
                connection_generation: None,
                context: None,
                before,
                after,
                barrier_reason: Some(reason),
            },
        );
    }

    /// Invalidates every mapped asset without changing order-book state.
    pub fn record_reference_barriers_for_all(
        &mut self,
        source: ReferenceMutationSource,
        reason: &str,
    ) {
        let mutation_started_at_ms = crate::reference_evidence::mutation_started_at_ms();
        self.bump_reference_global_invalidation_epoch();
        let states = self
            .books
            .iter()
            .map(|(asset_id, book)| (asset_id.clone(), ReferenceBookState::capture(book)))
            .collect::<Vec<_>>();
        for (asset_id, state) in states {
            self.record_reference_barrier(
                &asset_id,
                source,
                state.clone(),
                state,
                reason,
                mutation_started_at_ms,
            );
        }
    }

    fn invalidate_reference_lineage(&mut self, asset_id: &str, run_id: &str, reason: &str) {
        self.reference_evidence.lineages.insert(
            asset_id.to_owned(),
            ReferenceLineageDescriptor::incomplete(run_id.to_owned(), reason.to_owned()),
        );
    }

    fn bump_reference_global_invalidation_epoch(&mut self) {
        self.reference_evidence.global_invalidation_epoch = self
            .reference_evidence
            .global_invalidation_epoch
            .saturating_add(1);
    }

    /// Number of asset books.
    #[must_use]
    pub fn len(&self) -> usize {
        self.books.len()
    }

    /// Whether no asset books are configured.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.books.is_empty()
    }

    /// Reads a book by asset id.
    #[must_use]
    pub fn get(&self, asset_id: &str) -> Option<&OrderBook> {
        self.books.get(asset_id)
    }

    /// Mutably reads a book by asset id.
    pub fn get_mut(&mut self, asset_id: &str) -> Option<&mut OrderBook> {
        self.books.get_mut(asset_id)
    }

    /// Iterates over `(asset_id, book)` pairs in deterministic asset-id order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &OrderBook)> {
        self.books
            .iter()
            .map(|(asset_id, book)| (asset_id.as_str(), book))
    }

    /// Mutably iterates over `(asset_id, book)` pairs in deterministic asset-id order.
    pub fn iter_mut(&mut self) -> impl Iterator<Item = (&str, &mut OrderBook)> {
        self.books
            .iter_mut()
            .map(|(asset_id, book)| (asset_id.as_str(), book))
    }

    /// Current discovery metadata keyed by condition id.
    #[must_use]
    pub const fn markets(&self) -> &BTreeMap<String, DiscoveredMarket> {
        &self.markets
    }

    /// Sorted asset ids used to build the market-channel subscription payload.
    #[must_use]
    pub fn asset_ids(&self) -> Vec<String> {
        self.books.keys().cloned().collect()
    }

    /// Sorted asset ids belonging to one condition.
    #[must_use]
    pub fn assets_for_market(&self, market: &str) -> Vec<String> {
        self.markets
            .get(market)
            .map(|entry| entry.asset_ids().into_iter().map(str::to_owned).collect())
            .unwrap_or_default()
    }

    /// Marks every configured book dirty and returns all affected asset ids.
    pub fn mark_all_dirty(&mut self, reason: DirtyReason) -> Vec<String> {
        let mut affected = Vec::with_capacity(self.books.len());
        for (asset_id, book) in &mut self.books {
            book.mark_dirty(reason.clone());
            affected.push(asset_id.clone());
        }
        affected
    }

    fn current_raw_stream(&self) -> Option<(String, u64)> {
        let checkpoint = self.reference_evidence.journal.as_ref()?.checkpoint();
        (checkpoint.writer_alive && checkpoint.raw.writer_alive)
            .then_some((checkpoint.raw.run_id, checkpoint.raw.gap_epoch))
    }

    pub(crate) fn recording_continuity(&self) -> Option<RecordingContinuity> {
        let Some(journal) = &self.reference_evidence.journal else {
            return Some(RecordingContinuity::Disabled);
        };
        let checkpoint = journal.checkpoint();
        (checkpoint.writer_alive
            && checkpoint.raw.writer_alive
            && checkpoint.run_id == checkpoint.raw.run_id)
            .then_some(RecordingContinuity::Enabled {
                run_id: checkpoint.raw.run_id,
                gap_epoch: checkpoint.raw.gap_epoch,
            })
    }

    pub(crate) fn invalidate_transport_gap_replay(&mut self) {
        for asset in self.asset_ids() {
            let started = crate::reference_evidence::mutation_started_at_ms();
            let book = self.books.get_mut(&asset).unwrap();
            if !book.has_transport_gap_replay() {
                continue;
            }
            let before = ReferenceBookState::capture(book);
            book.invalidate_resync_replay_proof();
            let after = ReferenceBookState::capture(book);
            self.record_reference_barrier_actions(
                &asset,
                ReferenceMutationSource::WsContinuityBarrier,
                before,
                after,
                "transport_replay_invalidated",
                started,
                vec![RecordedBookAction::InvalidateReplay],
            );
        }
    }

    /// Authorizes only a successful subscription; an unexpected generation/raw gap revokes any
    /// waiting finite-gap recovery before the new stream can append more evidence.
    pub(crate) fn subscribe_transport_replay(&mut self, generation: u64) {
        let current = self.current_raw_stream();
        let previous_matches = self
            .reference_evidence
            .transport_replay_stream
            .as_ref()
            .is_some_and(|(previous, run, gap)| {
                previous.is_none_or(|previous| previous == generation)
                    && current.as_ref() == Some(&(run.clone(), *gap))
            });
        if !previous_matches {
            self.invalidate_transport_gap_replay();
        }
        self.reference_evidence.transport_replay_stream =
            current.map(|(run, gap)| (Some(generation), run, gap));
    }

    pub(crate) fn validate_transport_replay_stream(&mut self, generation: u64) -> bool {
        let current = self.current_raw_stream();
        let valid = self
            .reference_evidence
            .transport_replay_stream
            .as_ref()
            .is_some_and(|(owner, run, gap)| {
                *owner == Some(generation) && current.as_ref() == Some(&(run.clone(), *gap))
            });
        if !valid {
            self.invalidate_transport_gap_replay();
        }
        valid
    }

    pub(crate) fn validate_transport_replay_frame(
        &mut self,
        generation: Option<u64>,
        receipt: Option<&crate::RawRecordingReceipt>,
    ) {
        let valid = generation
            .is_some_and(|generation| self.validate_transport_replay_stream(generation))
            && self
                .reference_evidence
                .transport_replay_stream
                .as_ref()
                .is_some_and(|(_, run, gap)| {
                    receipt.is_some_and(|raw| {
                        raw.raw_record_id > 0 && raw.run_id == *run && raw.gap_epoch == *gap
                    })
                });
        if !valid {
            self.invalidate_transport_gap_replay();
        }
    }

    /// A main-WS disconnect freezes the old stream's frontier and clears its queue. Recording
    /// failures or unowned streams use the existing hard fence instead of this finite domain.
    pub(crate) fn mark_transport_disconnected_with_reference(
        &mut self,
        generation: u64,
    ) -> Vec<String> {
        let mutation_started_at_ms = crate::reference_evidence::mutation_started_at_ms();
        let current = self.current_raw_stream();
        let trusted_stream = self
            .reference_evidence
            .transport_replay_stream
            .as_ref()
            .is_some_and(|(owner, run, gap)| {
                owner.is_none_or(|owner| owner == generation)
                    && current.as_ref() == Some(&(run.clone(), *gap))
            });
        let mut transitions = Vec::new();
        for (asset, book) in &mut self.books {
            let before = ReferenceBookState::capture(book);
            if !trusted_stream {
                book.invalidate_resync_replay_proof();
            }
            book.mark_transport_disconnected();
            transitions.push((asset.clone(), before, ReferenceBookState::capture(book)));
        }
        self.reference_evidence.transport_replay_stream = if trusted_stream {
            self.current_raw_stream().map(|(run, gap)| (None, run, gap))
        } else {
            None
        };
        if !transitions.is_empty() {
            self.bump_reference_global_invalidation_epoch();
        }
        let assets = transitions
            .iter()
            .map(|(asset, _, _)| asset.clone())
            .collect();
        for (asset, before, after) in transitions {
            self.record_reference_barrier_actions(
                &asset,
                ReferenceMutationSource::WsContinuityBarrier,
                before,
                after,
                "main_ws_disconnected",
                mutation_started_at_ms,
                if trusted_stream {
                    vec![RecordedBookAction::TransportDisconnected]
                } else {
                    vec![
                        RecordedBookAction::InvalidateReplay,
                        RecordedBookAction::TransportDisconnected,
                    ]
                },
            );
        }
        assets
    }

    /// Invalidates replay coverage and marks every configured book dirty.
    pub fn mark_all_dirty_after_continuity_gap(&mut self, reason: DirtyReason) -> Vec<String> {
        let mut affected = Vec::with_capacity(self.books.len());
        for (asset_id, book) in &mut self.books {
            book.invalidate_resync_replay_proof_for_new_fault();
            book.mark_dirty_preserving_verified_floor(reason.clone());
            affected.push(asset_id.clone());
        }
        affected
    }

    /// Marks every book dirty and atomically records a reference-lineage barrier per asset.
    pub fn mark_all_dirty_after_continuity_gap_with_reference(
        &mut self,
        reason: DirtyReason,
        source: ReferenceMutationSource,
        barrier_reason: &str,
    ) -> Vec<String> {
        let mutation_started_at_ms = crate::reference_evidence::mutation_started_at_ms();
        let before = self
            .books
            .iter()
            .map(|(asset_id, book)| (asset_id.clone(), ReferenceBookState::capture(book)))
            .collect::<BTreeMap<_, _>>();
        let affected = self.mark_all_dirty_after_continuity_gap(reason.clone());
        if !affected.is_empty() {
            self.bump_reference_global_invalidation_epoch();
        }
        for asset_id in &affected {
            let Some(before) = before.get(asset_id).cloned() else {
                continue;
            };
            let Some(after) = self.books.get(asset_id).map(ReferenceBookState::capture) else {
                continue;
            };
            self.record_reference_barrier_actions(
                asset_id,
                source,
                before,
                after,
                barrier_reason,
                mutation_started_at_ms,
                vec![
                    RecordedBookAction::InvalidateReplayForNewFault,
                    RecordedBookAction::MarkDirtyPreservingFloor {
                        reason: reason.clone(),
                    },
                ],
            );
        }
        affected
    }

    /// Marks the configured subset dirty and returns asset ids that had a mapping.
    pub fn mark_assets_dirty<I>(&mut self, asset_ids: I, reason: DirtyReason) -> Vec<String>
    where
        I: IntoIterator,
        I::Item: AsRef<str>,
    {
        let mut affected = BTreeSet::new();
        for asset_id in asset_ids {
            let asset_id = asset_id.as_ref();
            if let Some(book) = self.books.get_mut(asset_id) {
                book.mark_dirty(reason.clone());
                affected.insert(asset_id.to_owned());
            }
        }
        affected.into_iter().collect()
    }

    /// Invalidates replay coverage and marks the configured subset dirty.
    pub fn mark_assets_dirty_after_continuity_gap<I>(
        &mut self,
        asset_ids: I,
        reason: DirtyReason,
    ) -> Vec<String>
    where
        I: IntoIterator,
        I::Item: AsRef<str>,
    {
        let mut affected = BTreeSet::new();
        for asset_id in asset_ids {
            let asset_id = asset_id.as_ref();
            if let Some(book) = self.books.get_mut(asset_id) {
                book.invalidate_resync_replay_proof_for_new_fault();
                book.mark_dirty_preserving_verified_floor(reason.clone());
                affected.insert(asset_id.to_owned());
            }
        }
        affected.into_iter().collect()
    }

    /// Marks a subset dirty and atomically records a reference-lineage barrier per mapped asset.
    pub fn mark_assets_dirty_after_continuity_gap_with_reference<I>(
        &mut self,
        asset_ids: I,
        reason: DirtyReason,
        source: ReferenceMutationSource,
        barrier_reason: &str,
    ) -> Vec<String>
    where
        I: IntoIterator,
        I::Item: AsRef<str>,
    {
        let mutation_started_at_ms = crate::reference_evidence::mutation_started_at_ms();
        let asset_ids = asset_ids
            .into_iter()
            .map(|asset_id| asset_id.as_ref().to_owned())
            .collect::<Vec<_>>();
        let before = asset_ids
            .iter()
            .filter_map(|asset_id| {
                self.books
                    .get(asset_id)
                    .map(|book| (asset_id.clone(), ReferenceBookState::capture(book)))
            })
            .collect::<BTreeMap<_, _>>();
        let affected = self.mark_assets_dirty_after_continuity_gap(&asset_ids, reason.clone());
        for asset_id in &affected {
            let Some(before) = before.get(asset_id).cloned() else {
                continue;
            };
            let Some(after) = self.books.get(asset_id).map(ReferenceBookState::capture) else {
                continue;
            };
            self.record_reference_barrier_actions(
                asset_id,
                source,
                before,
                after,
                barrier_reason,
                mutation_started_at_ms,
                vec![
                    RecordedBookAction::InvalidateReplayForNewFault,
                    RecordedBookAction::MarkDirtyPreservingFloor {
                        reason: reason.clone(),
                    },
                ],
            );
        }
        affected
    }

    /// Applies one T2.1 diff atomically while retaining unchanged book state.
    ///
    /// Books for unsubscribed assets are marked dirty before being retired. Newly subscribed
    /// assets begin in `Resyncing`, ready for the server's initial `book` event.
    pub fn apply_subscription_diff(
        &mut self,
        diff: &SubscriptionDiff,
    ) -> Result<BookSetUpdate, BookSetError> {
        self.apply_subscription_diff_with_retired_evidence(diff)
            .map(|(update, _)| update)
    }

    /// Applies a subscription diff and returns frozen proof authority for every removed asset.
    /// Live callers hand these snapshots to the Redis publisher before dropping the last handle.
    pub(crate) fn apply_subscription_diff_with_retired_evidence(
        &mut self,
        diff: &SubscriptionDiff,
    ) -> Result<(BookSetUpdate, BTreeMap<String, RetiredReferenceAsset>), BookSetError> {
        let mut next_markets = self.markets.clone();

        for market in &diff.removed {
            if next_markets.remove(&market.condition_id).is_none() {
                return Err(BookSetError::RemovedConditionMissing {
                    condition_id: market.condition_id.clone(),
                });
            }
        }

        for changed in &diff.changed {
            match next_markets.get(&changed.previous.condition_id) {
                Some(current) if current == &changed.previous => {}
                _ => {
                    return Err(BookSetError::StaleChangedCondition {
                        condition_id: changed.previous.condition_id.clone(),
                    });
                }
            }
            next_markets.remove(&changed.previous.condition_id);
            next_markets.insert(
                changed.current.condition_id.clone(),
                changed.current.clone(),
            );
        }

        for market in &diff.added {
            if next_markets.contains_key(&market.condition_id) {
                return Err(BookSetError::AddedConditionAlreadyPresent {
                    condition_id: market.condition_id.clone(),
                });
            }
            next_markets.insert(market.condition_id.clone(), market.clone());
        }

        let previous_assets = self.books.keys().cloned().collect::<BTreeSet<_>>();
        let mut next = Self::from_market_map(next_markets, Some(&self.books))?;
        let next_assets = next.books.keys().cloned().collect::<BTreeSet<_>>();
        let removed_assets = previous_assets
            .iter()
            .filter(|asset| {
                next.books
                    .get(*asset)
                    .is_none_or(|book| book.market() != self.books[*asset].market())
            })
            .cloned()
            .collect::<Vec<_>>();
        let added_assets = next_assets
            .iter()
            .filter(|asset| {
                self.books
                    .get(*asset)
                    .is_none_or(|book| book.market() != next.books[*asset].market())
            })
            .cloned()
            .collect::<Vec<_>>();

        let removed_before = removed_assets
            .iter()
            .filter_map(|asset_id| {
                self.books
                    .get(asset_id)
                    .map(|book| (asset_id.clone(), ReferenceBookState::capture(book)))
            })
            .collect::<BTreeMap<_, _>>();
        let retired_reference_assets = self
            .reference_evidence
            .journal
            .as_ref()
            .map(|journal| {
                removed_assets
                    .iter()
                    .filter_map(|asset_id| {
                        Some((
                            asset_id.clone(),
                            RetiredReferenceAsset {
                                book: self.books.get(asset_id)?.clone(),
                                lineage: self.reference_evidence.lineages.get(asset_id)?.clone(),
                                global_invalidation_epoch: self
                                    .reference_evidence
                                    .global_invalidation_epoch,
                                journal: journal.clone(),
                                retirement_boundary: journal.checkpoint(),
                            },
                        ))
                    })
                    .collect::<BTreeMap<_, _>>()
            })
            .unwrap_or_default();
        let mutation_started_at_ms = crate::reference_evidence::mutation_started_at_ms();
        self.mark_assets_dirty(&removed_assets, DirtyReason::Disconnected);

        if let Some(journal) = self.reference_evidence.journal.clone() {
            for asset_id in &removed_assets {
                let Some(before) = removed_before.get(asset_id).cloned() else {
                    continue;
                };
                let Some(after) = self.books.get(asset_id).map(ReferenceBookState::capture) else {
                    continue;
                };
                self.record_reference_barrier_actions(
                    asset_id,
                    ReferenceMutationSource::SubscriptionChange,
                    before,
                    after,
                    "asset_retired",
                    mutation_started_at_ms,
                    vec![RecordedBookAction::MarkDirty {
                        reason: DirtyReason::Disconnected,
                    }],
                );
            }
            next.reference_evidence.journal = Some(journal.clone());
            next.reference_evidence.transport_replay_stream =
                self.reference_evidence.transport_replay_stream.clone();
            next.reference_evidence.next_causal_seq = self.reference_evidence.next_causal_seq;
            next.reference_evidence.global_invalidation_epoch =
                self.reference_evidence.global_invalidation_epoch;
            next.reference_evidence.closed_prefixes =
                std::mem::take(&mut self.reference_evidence.closed_prefixes);
            next.reference_evidence.ready_anchors =
                std::mem::take(&mut self.reference_evidence.ready_anchors);
            next.reference_evidence.replay_spans = self
                .reference_evidence
                .replay_spans
                .iter()
                .filter(|(asset, _)| next_assets.contains(*asset) && !added_assets.contains(*asset))
                .map(|(asset, span)| (asset.clone(), span.clone()))
                .collect();
            next.reference_evidence.lineages = next_assets
                .iter()
                .map(|asset_id| {
                    let lineage = self
                        .reference_evidence
                        .lineages
                        .get(asset_id)
                        .filter(|_| !added_assets.contains(asset_id))
                        .cloned()
                        .unwrap_or_else(|| {
                            ReferenceLineageDescriptor::incomplete(
                                journal.run_id(),
                                "awaiting_verified_ws_root",
                            )
                        });
                    (asset_id.clone(), lineage)
                })
                .collect();
        }

        // Retained books came from the pre-update collection. Assign only after every validation
        // above has succeeded, so a malformed diff cannot partially mutate the live set.
        std::mem::swap(self, &mut next);
        for asset in &added_assets {
            self.record_pristine_origin(asset);
        }
        Ok((
            BookSetUpdate {
                removed_assets,
                added_assets,
            },
            retired_reference_assets,
        ))
    }
}

#[cfg(test)]
mod transport_replay_tests {
    use super::*;
    use crate::{AsyncJsonlRecorder, RecordingHook};
    use pm_core::types::{
        events::PriceChangeEvent,
        recording::{RecordingKind, RecordingLine},
        rest::OrderBookResponse,
    };
    use pm_orderbook::generate_orderbook_summary_hash;

    #[tokio::test]
    async fn finite_gap_queue_requires_subscribed_generation_and_unchanged_raw_stream() {
        let root = std::env::temp_dir().join(format!(
            "pm-transport-owner-{}",
            crate::new_evidence_run_id().unwrap()
        ));
        tokio::fs::create_dir(&root).await.unwrap();
        let (mut recorder, raw_writer) = AsyncJsonlRecorder::create_rotating_with_run_id(
            root.join("raw.jsonl"),
            1,
            4096,
            "owner-test",
        )
        .await
        .unwrap();
        let (journal, journal_writer) =
            ReferenceJournalHandle::create(root.join("journal.jsonl"), 128, recorder.status())
                .await
                .unwrap();
        let rows: serde_json::Value = serde_json::from_str(include_str!(
            "../../../pm-orderbook/tests/fixtures/transport-gap-rest-delta.json"
        ))
        .unwrap();
        let seed: OrderBookResponse = serde_json::from_value(rows[0]["seed"].clone()).unwrap();
        let delta: PriceChangeEvent = serde_json::from_value(rows[0]["delta"].clone()).unwrap();
        let mut initial = seed.clone();
        initial.timestamp = rows[0]["gap_floor"].as_str().unwrap().into();
        initial.hash = generate_orderbook_summary_hash(&initial).unwrap();
        let mut baseline = BookSet::default();
        baseline.books.insert(
            initial.asset_id.clone(),
            OrderBook::from_book_snapshot(&initial),
        );
        baseline.install_reference_journal(journal.clone());
        baseline.subscribe_transport_replay(1);
        let receipt = recorder
            .try_record_with_receipt(RecordingLine::new(
                1,
                RecordingKind::WsEvent,
                rows[0]["delta"].clone(),
            ))
            .unwrap()
            .unwrap();
        for recording_failure in [false, true] {
            let mut protocol = crate::MarketWsProtocol::new(
                baseline.clone(),
                crate::BackoffPolicy::default(),
                std::time::Duration::from_secs(30),
            );
            protocol.on_connected(std::time::Duration::ZERO);
            protocol.on_subscribe_success(std::time::Duration::ZERO);
            protocol.on_disconnected(std::time::Duration::from_secs(1));
            protocol.on_connected(std::time::Duration::from_secs(2));
            protocol.on_disconnected(std::time::Duration::from_secs(3)); // Initial subscribe failed.
            protocol.on_connected(std::time::Duration::from_secs(4));
            protocol.on_subscribe_success(std::time::Duration::from_secs(4));
            protocol.handle_recorded_json_value(rows[0]["delta"].clone(), Some(receipt.clone()));
            assert!(protocol
                .books()
                .get(&initial.asset_id)
                .unwrap()
                .has_transport_gap_replay());
            if recording_failure {
                protocol.record_recording_failure();
            }
            let mut books = protocol.books_mut();
            let book = books.get_mut(&initial.asset_id).unwrap();
            book.begin_resync(delta.timestamp.clone()).unwrap();
            let outcome = book.complete_resync(&seed).unwrap();
            assert_eq!(
                matches!(
                    outcome,
                    pm_orderbook::ApplyOutcome::Applied { verified: true, .. }
                ),
                !recording_failure
            );
        }
        for mode in [
            "valid",
            "connect_failure_then_subscribe",
            "wrong_generation",
            "unsubscribed",
            "missing_receipt",
            "wrong_run",
            "wrong_gap",
            "recording_failure",
            "unannounced_generation",
            "raw_gap_before_rest_commit",
        ] {
            let mut books = baseline.clone();
            let global_before = books.reference_global_invalidation_epoch();
            books.mark_transport_disconnected_with_reference(1);
            assert!(
                books.reference_global_invalidation_epoch() > global_before,
                "disconnect invalidates the global proof gate"
            );
            assert!(books
                .get(&initial.asset_id)
                .unwrap()
                .has_transport_gap_replay());
            if mode == "connect_failure_then_subscribe" {
                books.mark_transport_disconnected_with_reference(2);
                assert!(books
                    .get(&initial.asset_id)
                    .unwrap()
                    .has_transport_gap_replay());
            }
            if mode != "unsubscribed" {
                books.subscribe_transport_replay(3);
            }
            let mut frame = receipt.clone();
            if mode == "wrong_run" {
                frame.run_id = "other-run".into();
            }
            if mode == "wrong_gap" {
                frame.gap_epoch += 1;
            }
            let generation = if mode == "wrong_generation" { 4 } else { 3 };
            books.validate_transport_replay_frame(
                Some(generation),
                (mode != "missing_receipt").then_some(&frame),
            );
            if mode == "recording_failure" {
                books.invalidate_transport_gap_replay();
            }
            if mode == "unannounced_generation" {
                books.subscribe_transport_replay(4);
            }
            let book = books.get_mut(&initial.asset_id).unwrap();
            let _ = book.apply_price_change_checked(&delta);
            book.begin_resync(delta.timestamp.clone()).unwrap();
            let token_before = book.recovery_token();
            if mode == "raw_gap_before_rest_commit" {
                // This current-thread runtime has not yielded since enqueueing receipt above.
                assert!(recorder
                    .try_record(RecordingLine::new(
                        2,
                        RecordingKind::WsEvent,
                        serde_json::json!({})
                    ))
                    .is_err());
                assert!(!books.validate_transport_replay_stream(3));
                assert_ne!(
                    books.get(&initial.asset_id).unwrap().recovery_token(),
                    token_before,
                    "the existing REST CAS must reject the authority revoked during I/O"
                );
            }
            let book = books.get_mut(&initial.asset_id).unwrap();
            let outcome = book.complete_resync(&seed).unwrap();
            if matches!(mode, "valid" | "connect_failure_then_subscribe") {
                assert!(matches!(
                    outcome,
                    pm_orderbook::ApplyOutcome::Applied { verified: true, .. }
                ));
                assert_eq!(
                    book.calculate_hash().unwrap(),
                    rows[0]["expected_hash"].as_str().unwrap()
                );
            } else {
                assert!(!book.sync_state().is_synced(), "{mode}");
                book.mark_transport_disconnected();
                assert!(
                    !book.has_transport_gap_replay(),
                    "hard failure must survive later disconnect: {mode}"
                );
            }
        }
        // A pure recording failure never changes a healthy book's public synchronization state.
        let before = baseline.get(&initial.asset_id).unwrap().clone();
        baseline.invalidate_transport_gap_replay();
        assert_eq!(baseline.get(&initial.asset_id), Some(&before));
        journal.shutdown().await.unwrap();
        journal_writer.await.unwrap().unwrap();
        drop(baseline);
        drop(journal);
        drop(recorder);
        raw_writer.await.unwrap().unwrap();
        tokio::fs::remove_dir_all(root).await.unwrap();
    }
}

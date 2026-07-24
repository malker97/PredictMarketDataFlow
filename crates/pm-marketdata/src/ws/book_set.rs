use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use pm_orderbook::{DirtyReason, OrderBook};
use thiserror::Error;

use crate::discovery::{DiscoveredMarket, SubscriptionDiff, SubscriptionSet};

/// A validated change to the asset ids represented by a [`BookSet`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BookSetUpdate {
    /// Asset ids that are no longer part of the desired subscription.
    pub removed_assets: Vec<String>,
    /// Asset ids newly added to the desired subscription.
    pub added_assets: Vec<String>,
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
    pub const fn new() -> Self {
        Self {
            books: BTreeMap::new(),
            markets: BTreeMap::new(),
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
        Ok(Self { books, markets })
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

    /// Invalidates replay coverage and marks every configured book dirty.
    pub fn mark_all_dirty_after_continuity_gap(&mut self, reason: DirtyReason) -> Vec<String> {
        let mut affected = Vec::with_capacity(self.books.len());
        for (asset_id, book) in &mut self.books {
            book.invalidate_resync_replay_proof();
            book.mark_dirty_preserving_verified_floor(reason.clone());
            affected.push(asset_id.clone());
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
                book.invalidate_resync_replay_proof();
                book.mark_dirty_preserving_verified_floor(reason.clone());
                affected.insert(asset_id.to_owned());
            }
        }
        affected.into_iter().collect()
    }

    /// Applies one T2.1 diff atomically while retaining unchanged book state.
    ///
    /// Books for unsubscribed assets are marked dirty before being retired. Newly subscribed
    /// assets begin in `Resyncing`, ready for the server's initial `book` event.
    pub fn apply_subscription_diff(
        &mut self,
        diff: &SubscriptionDiff,
    ) -> Result<BookSetUpdate, BookSetError> {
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
            .difference(&next_assets)
            .cloned()
            .collect::<Vec<_>>();
        let added_assets = next_assets
            .difference(&previous_assets)
            .cloned()
            .collect::<Vec<_>>();

        self.mark_assets_dirty(&removed_assets, DirtyReason::Disconnected);

        // Retained books came from the pre-update collection. Assign only after every validation
        // above has succeeded, so a malformed diff cannot partially mutate the live set.
        std::mem::swap(self, &mut next);
        Ok(BookSetUpdate {
            removed_assets,
            added_assets,
        })
    }
}

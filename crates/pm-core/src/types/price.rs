//! Exact fixed-point price and size values used on the CLOB wire protocol.

use std::cmp::Ordering;
use std::error::Error;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::str::FromStr;

use serde::de::{self, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

const SCALE: u64 = 1_000_000;
const MAX_FRACTIONAL_DIGITS: u8 = 6;
const POWERS_OF_TEN: [u64; 7] = [1, 10, 100, 1_000, 10_000, 100_000, 1_000_000];

#[derive(Clone, Copy, Debug)]
struct FixedPoint {
    scaled: u64,
    decimal_places: u8,
    integer_digits: usize,
}

/// Error returned when a decimal string cannot be represented by [`Price`] or [`Size`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ParseFixedPointError {
    /// The input string was empty.
    Empty,
    /// Negative values are not valid CLOB prices or sizes.
    Negative,
    /// The input was not a plain base-10 decimal string.
    InvalidFormat,
    /// The input had more than six digits after the decimal point.
    TooManyFractionalDigits {
        /// Number of fractional digits found in the input.
        actual: usize,
    },
    /// The scaled value did not fit in a `u64`.
    Overflow,
    /// A price was outside the inclusive Polymarket probability range from zero to one.
    PriceOutOfRange,
}

impl fmt::Display for ParseFixedPointError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => formatter.write_str("decimal string is empty"),
            Self::Negative => formatter.write_str("negative values are not supported"),
            Self::InvalidFormat => {
                formatter.write_str("expected a plain base-10 decimal string")
            }
            Self::TooManyFractionalDigits { actual } => write!(
                formatter,
                "decimal has {actual} fractional digits; at most {MAX_FRACTIONAL_DIGITS} are supported"
            ),
            Self::Overflow => formatter.write_str("scaled decimal value exceeds u64"),
            Self::PriceOutOfRange => {
                formatter.write_str("price must be between 0 and 1 inclusive")
            }
        }
    }
}

impl Error for ParseFixedPointError {}

/// An exact non-negative CLOB price with six decimal places of fixed-point precision.
///
/// Numeric comparison uses the value scaled by [`Price::SCALE`]. Decimal places and the spelling
/// of the integer portion are retained separately so wire values such as `"0.50"`, `".50"`, and
/// `"00.50"` are not rewritten before an order-book hash calculation.
#[derive(Clone, Copy, Debug)]
pub struct Price(FixedPoint);

impl Price {
    /// Integer scaling factor used by this type.
    pub const SCALE: u64 = SCALE;

    /// The zero price.
    pub const ZERO: Self = Self(FixedPoint {
        scaled: 0,
        decimal_places: 0,
        integer_digits: 1,
    });

    /// The maximum valid Polymarket price, one.
    pub const ONE: Self = Self(FixedPoint {
        scaled: SCALE,
        decimal_places: 0,
        integer_digits: 1,
    });

    /// Builds a price from an integer already scaled by [`Price::SCALE`].
    ///
    /// The generated wire representation uses the fewest fractional digits needed to represent
    /// the value exactly.
    pub fn from_scaled(scaled: u64) -> Result<Self, ParseFixedPointError> {
        if scaled > SCALE {
            return Err(ParseFixedPointError::PriceOutOfRange);
        }

        Ok(Self(FixedPoint {
            scaled,
            decimal_places: canonical_decimal_places(scaled),
            integer_digits: canonical_integer_digits(scaled),
        }))
    }

    /// Returns the exact integer value scaled by [`Price::SCALE`].
    #[must_use]
    pub const fn as_scaled(self) -> u64 {
        self.0.scaled
    }

    /// Returns the fractional digit count retained from the wire representation.
    #[must_use]
    pub const fn decimal_places(self) -> u8 {
        self.0.decimal_places
    }

    /// Compares the exact hash-bearing wire spelling rather than only the numeric price.
    ///
    /// [`Price`] equality intentionally ignores retained decimal and integer spelling, but
    /// order-book summary hashes do not: `0.01`, `0.010`, and `.01` are numerically equal and
    /// hash differently.
    #[must_use]
    pub const fn wire_eq(self, other: Self) -> bool {
        self.0.scaled == other.0.scaled
            && self.0.decimal_places == other.0.decimal_places
            && self.0.integer_digits == other.0.integer_digits
    }
}

impl Default for Price {
    fn default() -> Self {
        Self::ZERO
    }
}

impl FromStr for Price {
    type Err = ParseFixedPointError;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        let fixed = parse_fixed_point(input)?;
        if fixed.scaled > SCALE {
            return Err(ParseFixedPointError::PriceOutOfRange);
        }
        Ok(Self(fixed))
    }
}

impl fmt::Display for Price {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        format_fixed_point(self.0, formatter)
    }
}

impl Serialize for Price {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Price {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct PriceVisitor;

        impl Visitor<'_> for PriceVisitor {
            type Value = Price;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a decimal price encoded as a string")
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                value.parse().map_err(E::custom)
            }
        }

        deserializer.deserialize_str(PriceVisitor)
    }
}

/// Wire value of an observed `last_trade_price` book-summary field.
///
/// Polymarket encodes markets that have never traded as an empty string. This type keeps that
/// protocol state distinct from both a valid [`Price`] and an absent optional field without
/// weakening [`Price`]'s strict decimal parser.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LastTradePrice {
    /// The field was present on the wire as an empty string.
    Empty,
    /// The field contained a valid strict price.
    Price(Price),
}

impl LastTradePrice {
    /// Minimum fractional precision used by production book summaries for executed prices.
    ///
    /// Market-channel trade and price-change events commonly spell a price as `0.79`, while the
    /// same value is serialized into the hash-bearing summary as `0.790`. Values that genuinely
    /// need more precision retain it.
    pub const SUMMARY_MIN_DECIMAL_PLACES: u8 = 3;

    /// Returns the contained price, or `None` when the wire value was empty.
    #[must_use]
    pub const fn price(self) -> Option<Price> {
        match self {
            Self::Empty => None,
            Self::Price(price) => Some(price),
        }
    }

    /// Compares the exact hash-bearing wire spelling rather than only the numeric price.
    ///
    /// [`Price`] equality intentionally ignores retained decimal spelling, but summary hashes do
    /// not: `0.79` and `0.790` are numerically equal and hash differently.
    #[must_use]
    pub const fn wire_eq(self, other: Self) -> bool {
        match (self, other) {
            (Self::Empty, Self::Empty) => true,
            (Self::Price(left), Self::Price(right)) => left.wire_eq(right),
            (Self::Empty, Self::Price(_)) | (Self::Price(_), Self::Empty) => false,
        }
    }

    /// Converts an event price to its hash-bearing summary spelling.
    ///
    /// The conversion is numeric-lossless: it canonicalizes the integer spelling and pads only
    /// trailing fractional zeroes up to [`SUMMARY_MIN_DECIMAL_PLACES`](Self::SUMMARY_MIN_DECIMAL_PLACES).
    #[must_use]
    pub fn from_event_price(price: Price) -> Self {
        Self::Price(summary_price(price.as_scaled()))
    }

    /// Returns the two binary-market summary candidates implied by one executed price.
    ///
    /// The market channel does not identify which complementary outcome spelling the subsequent
    /// order-book summary hash will use. Callers must select between these values with a complete
    /// server-provided summary hash rather than guessing.
    #[must_use]
    pub fn candidates_from_event_price(price: Price) -> [Self; 2] {
        [
            Self::from_event_price(price),
            Self::Price(summary_price(Price::SCALE - price.as_scaled())),
        ]
    }
}

impl From<Price> for LastTradePrice {
    fn from(price: Price) -> Self {
        Self::Price(price)
    }
}

impl Serialize for LastTradePrice {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match self {
            Self::Empty => serializer.serialize_str(""),
            Self::Price(price) => price.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for LastTradePrice {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct LastTradePriceVisitor;

        impl Visitor<'_> for LastTradePriceVisitor {
            type Value = LastTradePrice;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("an empty string or a decimal last-trade price")
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                if value.is_empty() {
                    Ok(LastTradePrice::Empty)
                } else {
                    value.parse().map(LastTradePrice::Price).map_err(E::custom)
                }
            }
        }

        deserializer.deserialize_str(LastTradePriceVisitor)
    }
}

/// An exact non-negative CLOB quantity with six decimal places of fixed-point precision.
///
/// As with [`Price`], the input's decimal spelling is retained for exact wire-format serialization
/// while equality and ordering use only the scaled numeric value.
#[derive(Clone, Copy, Debug)]
pub struct Size(FixedPoint);

impl Size {
    /// Integer scaling factor used by this type.
    pub const SCALE: u64 = SCALE;

    /// The zero quantity.
    pub const ZERO: Self = Self(FixedPoint {
        scaled: 0,
        decimal_places: 0,
        integer_digits: 1,
    });

    /// Builds a size from an integer already scaled by [`Size::SCALE`].
    ///
    /// The generated wire representation uses the fewest fractional digits needed to represent
    /// the value exactly.
    #[must_use]
    pub fn from_scaled(scaled: u64) -> Self {
        Self(FixedPoint {
            scaled,
            decimal_places: canonical_decimal_places(scaled),
            integer_digits: canonical_integer_digits(scaled),
        })
    }

    /// Returns the exact integer value scaled by [`Size::SCALE`].
    #[must_use]
    pub const fn as_scaled(self) -> u64 {
        self.0.scaled
    }

    /// Returns the fractional digit count retained from the wire representation.
    #[must_use]
    pub const fn decimal_places(self) -> u8 {
        self.0.decimal_places
    }
}

impl Default for Size {
    fn default() -> Self {
        Self::ZERO
    }
}

impl FromStr for Size {
    type Err = ParseFixedPointError;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        parse_fixed_point(input).map(Self)
    }
}

impl fmt::Display for Size {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        format_fixed_point(self.0, formatter)
    }
}

impl Serialize for Size {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Size {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct SizeVisitor;

        impl Visitor<'_> for SizeVisitor {
            type Value = Size;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a decimal size encoded as a string")
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                value.parse().map_err(E::custom)
            }
        }

        deserializer.deserialize_str(SizeVisitor)
    }
}

macro_rules! impl_numeric_traits {
    ($type:ty) => {
        impl PartialEq for $type {
            fn eq(&self, other: &Self) -> bool {
                self.0.scaled == other.0.scaled
            }
        }

        impl Eq for $type {}

        impl PartialOrd for $type {
            fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
                Some(self.cmp(other))
            }
        }

        impl Ord for $type {
            fn cmp(&self, other: &Self) -> Ordering {
                self.0.scaled.cmp(&other.0.scaled)
            }
        }

        impl Hash for $type {
            fn hash<H: Hasher>(&self, state: &mut H) {
                self.0.scaled.hash(state);
            }
        }
    };
}

impl_numeric_traits!(Price);
impl_numeric_traits!(Size);

fn parse_fixed_point(input: &str) -> Result<FixedPoint, ParseFixedPointError> {
    if input.is_empty() {
        return Err(ParseFixedPointError::Empty);
    }
    if input.starts_with('-') {
        return Err(ParseFixedPointError::Negative);
    }
    if input.trim() != input {
        return Err(ParseFixedPointError::InvalidFormat);
    }

    let mut parts = input.split('.');
    let integer_digits = parts.next().ok_or(ParseFixedPointError::InvalidFormat)?;
    let fractional_digits = parts.next();
    if parts.next().is_some() {
        return Err(ParseFixedPointError::InvalidFormat);
    }

    let fraction = fractional_digits.unwrap_or_default();
    if integer_digits.is_empty() && fraction.is_empty() {
        return Err(ParseFixedPointError::InvalidFormat);
    }
    if fractional_digits.is_some() && fraction.is_empty() {
        return Err(ParseFixedPointError::InvalidFormat);
    }
    if fraction.len() > usize::from(MAX_FRACTIONAL_DIGITS) {
        return Err(ParseFixedPointError::TooManyFractionalDigits {
            actual: fraction.len(),
        });
    }

    let integer = if integer_digits.is_empty() {
        0
    } else {
        parse_digits(integer_digits)?
    };
    let fractional = if fraction.is_empty() {
        0
    } else {
        parse_digits(fraction)?
    };
    let decimal_places = u8::try_from(fraction.len()).map_err(|_| {
        ParseFixedPointError::TooManyFractionalDigits {
            actual: fraction.len(),
        }
    })?;
    let fractional_scale = POWERS_OF_TEN[usize::from(MAX_FRACTIONAL_DIGITS - decimal_places)];
    let scaled = integer
        .checked_mul(SCALE)
        .and_then(|value| {
            fractional
                .checked_mul(fractional_scale)
                .and_then(|part| value.checked_add(part))
        })
        .ok_or(ParseFixedPointError::Overflow)?;

    Ok(FixedPoint {
        scaled,
        decimal_places,
        integer_digits: integer_digits.len(),
    })
}

fn parse_digits(input: &str) -> Result<u64, ParseFixedPointError> {
    input.bytes().try_fold(0_u64, |value, byte| {
        if !byte.is_ascii_digit() {
            return Err(ParseFixedPointError::InvalidFormat);
        }
        value
            .checked_mul(10)
            .and_then(|accumulator| accumulator.checked_add(u64::from(byte - b'0')))
            .ok_or(ParseFixedPointError::Overflow)
    })
}

fn canonical_decimal_places(scaled: u64) -> u8 {
    let mut remainder = scaled % SCALE;
    if remainder == 0 {
        return 0;
    }

    let mut decimal_places = MAX_FRACTIONAL_DIGITS;
    while remainder.is_multiple_of(10) {
        remainder /= 10;
        decimal_places -= 1;
    }
    decimal_places
}

fn canonical_integer_digits(scaled: u64) -> usize {
    let mut integer = scaled / SCALE;
    let mut digits = 1;
    while integer >= 10 {
        integer /= 10;
        digits += 1;
    }
    digits
}

fn summary_price(scaled: u64) -> Price {
    Price(FixedPoint {
        scaled,
        decimal_places: canonical_decimal_places(scaled)
            .max(LastTradePrice::SUMMARY_MIN_DECIMAL_PLACES),
        integer_digits: canonical_integer_digits(scaled),
    })
}

fn format_fixed_point(value: FixedPoint, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    let integer = value.scaled / SCALE;
    if value.decimal_places == 0 {
        return write!(formatter, "{integer:0width$}", width = value.integer_digits);
    }

    let scaled_fraction = value.scaled % SCALE;
    let divisor = POWERS_OF_TEN[usize::from(MAX_FRACTIONAL_DIGITS - value.decimal_places)];
    let fraction = scaled_fraction / divisor;
    if value.integer_digits == 0 {
        write!(
            formatter,
            ".{fraction:0width$}",
            width = usize::from(value.decimal_places)
        )
    } else {
        write!(
            formatter,
            "{integer:0integer_width$}.{fraction:0fraction_width$}",
            integer_width = value.integer_digits,
            fraction_width = usize::from(value.decimal_places)
        )
    }
}

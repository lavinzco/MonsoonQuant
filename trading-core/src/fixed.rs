//! Fixed-point numeric types for deterministic, drift-free trading arithmetic.
//!
//! All price, quantity, rate, and USD notional/fee/PnL calculations use exact integer scaling
//! (`SCALE = 10^8`, `BPS_SCALE = 10^4`) so positions, ledgers, and order quantities never suffer
//! IEEE-754 floating-point drift.

use serde::{Deserialize, Deserializer, Serialize};
use std::fmt;
use std::ops::{Add, AddAssign, Neg, Sub, SubAssign};

/// 10^8 fixed-point scale (8 decimal places).
pub const SCALE: i64 = 100_000_000;
/// 10^8 fixed-point scale as `i128` for overflow-free intermediate products.
pub const SCALE_I128: i128 = 100_000_000;
/// 10^4 basis-point scale (`1.0000 bp = 10_000`).
pub const BPS_SCALE: i64 = 10_000;
/// `10_000` bps = 100% (`1.0` ratio).
pub const BPS_DENOM: i128 = 10_000;

/// Non-negative fixed-point price (`raw / 10^8`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize)]
pub struct Price(i64);

impl<'de> Deserialize<'de> for Price {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = i64::deserialize(deserializer)?;
        Price::from_raw(raw).ok_or_else(|| {
            serde::de::Error::custom(format!("Price raw must be non-negative, got {raw}"))
        })
    }
}

impl Price {
    pub const ZERO: Self = Self(0);

    #[inline]
    pub const fn from_raw(raw: i64) -> Option<Self> {
        if raw < 0 {
            None
        } else {
            Some(Self(raw))
        }
    }

    #[inline]
    pub const fn from_int(units: i64) -> Option<Self> {
        if units < 0 {
            return None;
        }
        match units.checked_mul(SCALE) {
            Some(v) => Some(Self(v)),
            None => None,
        }
    }

    /// Convert from decimal float strictly at boundary/test ingestion.
    #[inline]
    pub fn from_f64_lossy(v: f64) -> Option<Self> {
        if !v.is_finite() || v < 0.0 {
            return None;
        }
        let scaled = (v * (SCALE as f64)).round();
        if scaled < 0.0 || scaled > (i64::MAX as f64) {
            return None;
        }
        Some(Self(scaled as i64))
    }

    #[inline]
    pub const fn raw(self) -> i64 {
        self.0
    }

    #[inline]
    pub fn to_f64(self) -> f64 {
        (self.0 as f64) / (SCALE as f64)
    }

    #[inline]
    pub const fn is_zero(self) -> bool {
        self.0 == 0
    }

    #[inline]
    pub const fn is_positive(self) -> bool {
        self.0 > 0
    }

    #[inline]
    pub const fn midpoint(a: Self, b: Self) -> Self {
        Self(((a.0 as i128 + b.0 as i128) / 2) as i64)
    }

    /// Quantize price down to an exact multiple of `tick`.
    #[inline]
    pub const fn quantize_floor(self, tick: Self) -> Self {
        if tick.0 <= 0 {
            return self;
        }
        Self((self.0 / tick.0) * tick.0)
    }

    /// Quantize price up to an exact multiple of `tick`.
    #[inline]
    pub const fn quantize_ceil(self, tick: Self) -> Self {
        if tick.0 <= 0 {
            return self;
        }
        let rem = self.0 % tick.0;
        if rem == 0 {
            self
        } else {
            Self(self.0.saturating_add(tick.0 - rem))
        }
    }

    /// Apply a signed basis-point shift: `self * (1 + bps / 10_000)`.
    #[inline]
    pub const fn shift_bps(self, bps: Bps) -> Self {
        // bps.raw() is in 1e-4 bps, so 100% = 10_000 * 10_000 = 100_000_000 = SCALE_I128
        let factor = SCALE_I128 + (bps.raw() as i128);
        if factor <= 0 {
            return Self::ZERO;
        }
        let shifted = (self.0 as i128).saturating_mul(factor) / SCALE_I128;
        if shifted < 0 {
            Self::ZERO
        } else if shifted > i64::MAX as i128 {
            Self(i64::MAX)
        } else {
            Self(shifted as i64)
        }
    }

    /// Exact signed basis-point difference `(self - reference) / reference * 10_000`.
    #[inline]
    pub const fn bps_diff_from(self, reference: Self) -> Option<Bps> {
        if reference.0 <= 0 {
            return None;
        }
        // In Bps (scale 1e4 per bp): (diff / ref) * 10_000 * 10_000 = (diff * 1e8) / ref
        let diff = (self.0 as i128) - (reference.0 as i128);
        let raw_bps = diff.saturating_mul(SCALE_I128) / (reference.0 as i128);
        if raw_bps > i64::MAX as i128 || raw_bps < i64::MIN as i128 {
            return None;
        }
        Some(Bps::from_raw(raw_bps as i64))
    }

    /// Exact `Price * Qty` as USD notional (`10^8` scale).
    #[inline]
    pub const fn mul_qty(self, qty: Qty) -> Usd {
        let prod = (self.0 as i128).saturating_mul(qty.raw() as i128);
        Usd::from_raw(prod / SCALE_I128)
    }

    /// Exact `Price * SignedQty` as signed USD value (`10^8` scale).
    #[inline]
    pub const fn mul_signed_qty(self, qty: SignedQty) -> Usd {
        let prod = (self.0 as i128).saturating_mul(qty.raw() as i128);
        Usd::from_raw(prod / SCALE_I128)
    }
}

impl fmt::Display for Price {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_scaled_i128(f, self.0 as i128)
    }
}

/// Non-negative fixed-point quantity (`raw / 10^8`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize)]
pub struct Qty(i64);

impl<'de> Deserialize<'de> for Qty {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = i64::deserialize(deserializer)?;
        Qty::from_raw(raw).ok_or_else(|| {
            serde::de::Error::custom(format!("Qty raw must be non-negative, got {raw}"))
        })
    }
}

impl Qty {
    pub const ZERO: Self = Self(0);

    #[inline]
    pub const fn from_raw(raw: i64) -> Option<Self> {
        if raw < 0 {
            None
        } else {
            Some(Self(raw))
        }
    }

    #[inline]
    pub const fn from_int(units: i64) -> Option<Self> {
        if units < 0 {
            return None;
        }
        match units.checked_mul(SCALE) {
            Some(v) => Some(Self(v)),
            None => None,
        }
    }

    #[inline]
    pub fn from_f64_lossy(v: f64) -> Option<Self> {
        if !v.is_finite() || v < 0.0 {
            return None;
        }
        let scaled = (v * (SCALE as f64)).round();
        if scaled < 0.0 || scaled > (i64::MAX as f64) {
            return None;
        }
        Some(Self(scaled as i64))
    }

    #[inline]
    pub const fn raw(self) -> i64 {
        self.0
    }

    #[inline]
    pub fn to_f64(self) -> f64 {
        (self.0 as f64) / (SCALE as f64)
    }

    #[inline]
    pub const fn is_zero(self) -> bool {
        self.0 == 0
    }

    #[inline]
    pub const fn is_positive(self) -> bool {
        self.0 > 0
    }

    #[inline]
    pub const fn checked_add(self, rhs: Self) -> Option<Self> {
        match self.0.checked_add(rhs.0) {
            Some(v) if v >= 0 => Some(Self(v)),
            _ => None,
        }
    }

    #[inline]
    pub const fn checked_sub(self, rhs: Self) -> Option<Self> {
        if self.0 < rhs.0 {
            None
        } else {
            Some(Self(self.0 - rhs.0))
        }
    }

    #[inline]
    pub const fn saturating_sub(self, rhs: Self) -> Self {
        if self.0 <= rhs.0 {
            Self::ZERO
        } else {
            Self(self.0 - rhs.0)
        }
    }

    #[inline]
    pub const fn saturating_add(self, rhs: Self) -> Self {
        Self(self.0.saturating_add(rhs.0))
    }

    #[inline]
    pub const fn min(self, rhs: Self) -> Self {
        if self.0 <= rhs.0 {
            self
        } else {
            rhs
        }
    }

    #[inline]
    pub const fn max(self, rhs: Self) -> Self {
        if self.0 >= rhs.0 {
            self
        } else {
            rhs
        }
    }

    #[inline]
    pub const fn quantize_floor(self, step: Self) -> Self {
        if step.0 <= 0 {
            return self;
        }
        Self((self.0 / step.0) * step.0)
    }

    #[inline]
    pub const fn quantize_ceil(self, step: Self) -> Self {
        if step.0 <= 0 {
            return self;
        }
        let rem = self.0 % step.0;
        if rem == 0 {
            self
        } else {
            Self(self.0.saturating_add(step.0 - rem))
        }
    }

    #[inline]
    pub const fn to_signed(self) -> SignedQty {
        SignedQty(self.0)
    }

    /// Compute exact least common multiple (LCM) step size so orders are valid on BOTH venues.
    #[inline]
    pub const fn common_step(a: Self, b: Self) -> Self {
        if a.0 <= 0 {
            return b;
        }
        if b.0 <= 0 {
            return a;
        }
        let g = gcd_i128(a.0 as i128, b.0 as i128);
        let lcm = ((a.0 as i128) / g).saturating_mul(b.0 as i128);
        if lcm > i64::MAX as i128 {
            Self(i64::MAX)
        } else {
            Self(lcm as i64)
        }
    }

    /// Derive quantity from USD notional divided by price (floored).
    #[inline]
    pub const fn from_notional_floor(notional: Usd, price: Price) -> Self {
        if notional.raw() <= 0 || price.raw() <= 0 {
            return Self::ZERO;
        }
        let q = notional.raw().saturating_mul(SCALE_I128) / (price.raw() as i128);
        if q <= 0 {
            Self::ZERO
        } else if q > i64::MAX as i128 {
            Self(i64::MAX)
        } else {
            Self(q as i64)
        }
    }
}

impl fmt::Display for Qty {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_scaled_i128(f, self.0 as i128)
    }
}

/// Signed fixed-point quantity (`+` = long, `-` = short, `raw / 10^8`).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
pub struct SignedQty(i64);

impl SignedQty {
    pub const ZERO: Self = Self(0);

    #[inline]
    pub const fn from_raw(raw: i64) -> Self {
        Self(raw)
    }

    #[inline]
    pub fn from_f64_lossy(v: f64) -> Option<Self> {
        if !v.is_finite() {
            return None;
        }
        let scaled = (v * (SCALE as f64)).round();
        if scaled < (i64::MIN as f64) || scaled > (i64::MAX as f64) {
            return None;
        }
        Some(Self(scaled as i64))
    }

    #[inline]
    pub const fn raw(self) -> i64 {
        self.0
    }

    #[inline]
    pub const fn abs_qty(self) -> Qty {
        Qty(self.0.saturating_abs())
    }

    #[inline]
    pub const fn is_zero(self) -> bool {
        self.0 == 0
    }

    #[inline]
    pub const fn saturating_add(self, rhs: Self) -> Self {
        Self(self.0.saturating_add(rhs.0))
    }

    #[inline]
    pub const fn saturating_sub(self, rhs: Self) -> Self {
        Self(self.0.saturating_sub(rhs.0))
    }

    #[inline]
    pub fn to_f64(self) -> f64 {
        (self.0 as f64) / (SCALE as f64)
    }
}

impl Neg for SignedQty {
    type Output = Self;
    #[inline]
    fn neg(self) -> Self::Output {
        Self(self.0.saturating_neg())
    }
}

impl Add for SignedQty {
    type Output = Self;
    #[inline]
    fn add(self, rhs: Self) -> Self::Output {
        self.saturating_add(rhs)
    }
}

impl Sub for SignedQty {
    type Output = Self;
    #[inline]
    fn sub(self, rhs: Self) -> Self::Output {
        self.saturating_sub(rhs)
    }
}

impl fmt::Display for SignedQty {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_scaled_i128(f, self.0 as i128)
    }
}

/// Signed USD value for notional, PnL, equity, margin, and fees (`raw / 10^8`).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
pub struct Usd(i128);

impl Usd {
    pub const ZERO: Self = Self(0);

    #[inline]
    pub const fn from_raw(raw: i128) -> Self {
        Self(raw)
    }

    #[inline]
    pub const fn from_dollars(dollars: i64) -> Self {
        Self((dollars as i128) * SCALE_I128)
    }

    #[inline]
    pub const fn from_cents(cents: i64) -> Self {
        Self((cents as i128) * (SCALE_I128 / 100))
    }

    #[inline]
    pub fn from_f64_lossy(v: f64) -> Option<Self> {
        if !v.is_finite() {
            return None;
        }
        let scaled = (v * (SCALE_I128 as f64)).round();
        if scaled < (i128::MIN as f64) || scaled >= (i128::MAX as f64) {
            return None;
        }
        Some(Self(scaled as i128))
    }

    #[inline]
    pub const fn raw(self) -> i128 {
        self.0
    }

    #[inline]
    pub fn to_f64(self) -> f64 {
        (self.0 as f64) / (SCALE_I128 as f64)
    }

    #[inline]
    pub const fn is_zero(self) -> bool {
        self.0 == 0
    }

    #[inline]
    pub const fn is_negative(self) -> bool {
        self.0 < 0
    }

    #[inline]
    pub const fn is_positive(self) -> bool {
        self.0 > 0
    }

    #[inline]
    pub const fn abs(self) -> Self {
        Self(self.0.saturating_abs())
    }

    #[inline]
    pub const fn saturating_add(self, rhs: Self) -> Self {
        Self(self.0.saturating_add(rhs.0))
    }

    #[inline]
    pub const fn saturating_sub(self, rhs: Self) -> Self {
        Self(self.0.saturating_sub(rhs.0))
    }

    /// Compute fee/cost from `self * bps / 10_000`.
    #[inline]
    pub const fn mul_bps(self, bps: Bps) -> Self {
        // bps.raw() is in 1e-4 bps, so divide by 10^8 (SCALE_I128).
        Self(self.0.saturating_mul(bps.raw() as i128) / SCALE_I128)
    }

    /// Compute fraction `self * ratio_1e8 / 10^8`.
    #[inline]
    pub const fn mul_rate(self, rate: Rate) -> Self {
        Self(self.0.saturating_mul(rate.raw() as i128) / SCALE_I128)
    }

    /// Compute average price `self / qty` when `qty > 0` and `self >= 0`.
    #[inline]
    pub const fn div_qty_to_price(self, qty: Qty) -> Option<Price> {
        if self.0 < 0 || qty.raw() <= 0 {
            return None;
        }
        let px = self.0.saturating_mul(SCALE_I128) / (qty.raw() as i128);
        if px > i64::MAX as i128 {
            None
        } else {
            Price::from_raw(px as i64)
        }
    }
}

impl Neg for Usd {
    type Output = Self;
    #[inline]
    fn neg(self) -> Self::Output {
        Self(self.0.saturating_neg())
    }
}

impl Add for Usd {
    type Output = Self;
    #[inline]
    fn add(self, rhs: Self) -> Self::Output {
        self.saturating_add(rhs)
    }
}

impl AddAssign for Usd {
    #[inline]
    fn add_assign(&mut self, rhs: Self) {
        self.0 = self.0.saturating_add(rhs.0);
    }
}

impl Sub for Usd {
    type Output = Self;
    #[inline]
    fn sub(self, rhs: Self) -> Self::Output {
        self.saturating_sub(rhs)
    }
}

impl SubAssign for Usd {
    #[inline]
    fn sub_assign(&mut self, rhs: Self) {
        self.0 = self.0.saturating_sub(rhs.0);
    }
}

impl fmt::Display for Usd {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_scaled_i128(f, self.0)
    }
}

/// Alias emphasizing non-negative or signed notional values.
pub type Notional = Usd;
/// Alias for exact fixed-point fee amounts (positive = fee paid, negative = rebate received).
pub type Fee = Usd;

/// Basis points scaled by `10^4` (`1.0000 bp = 10_000`, `100% = 10^8`).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
pub struct Bps(i64);

impl Bps {
    pub const ZERO: Self = Self(0);

    #[inline]
    pub const fn from_raw(raw: i64) -> Self {
        Self(raw)
    }

    #[inline]
    pub const fn from_int(bps: i64) -> Self {
        Self(bps.saturating_mul(BPS_SCALE))
    }

    /// Construct from tenths of a basis point (e.g. `from_tenths(35)` = `3.5 bps`).
    #[inline]
    pub const fn from_tenths(tenths: i64) -> Self {
        Self(tenths.saturating_mul(BPS_SCALE / 10))
    }

    #[inline]
    pub fn from_f64_lossy(v: f64) -> Option<Self> {
        if !v.is_finite() {
            return None;
        }
        let scaled = (v * (BPS_SCALE as f64)).round();
        if scaled < (i64::MIN as f64) || scaled > (i64::MAX as f64) {
            return None;
        }
        Some(Self(scaled as i64))
    }

    #[inline]
    pub const fn raw(self) -> i64 {
        self.0
    }

    #[inline]
    pub const fn abs(self) -> Self {
        Self(self.0.saturating_abs())
    }

    #[inline]
    pub fn to_f64(self) -> f64 {
        (self.0 as f64) / (BPS_SCALE as f64)
    }

    #[inline]
    pub const fn to_rate(self) -> Rate {
        // Bps raw is already in 1e-8 decimal units (1 bp = 10_000 = 1e-4 * 1e8).
        Rate(self.0)
    }
}

impl Add for Bps {
    type Output = Self;
    #[inline]
    fn add(self, rhs: Self) -> Self::Output {
        Self(self.0.saturating_add(rhs.0))
    }
}

impl Sub for Bps {
    type Output = Self;
    #[inline]
    fn sub(self, rhs: Self) -> Self::Output {
        Self(self.0.saturating_sub(rhs.0))
    }
}

impl Neg for Bps {
    type Output = Self;
    #[inline]
    fn neg(self) -> Self::Output {
        Self(self.0.saturating_neg())
    }
}

/// Signed decimal rate scaled by `10^8` (e.g. `1.0 = 10^8`, `1 bp = 10_000`, `0.0001 = 10_000`).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
pub struct Rate(i64);

impl Rate {
    pub const ZERO: Self = Self(0);

    #[inline]
    pub const fn from_raw(raw: i64) -> Self {
        Self(raw)
    }

    #[inline]
    pub fn from_f64_lossy(v: f64) -> Option<Self> {
        if !v.is_finite() {
            return None;
        }
        let scaled = (v * (SCALE as f64)).round();
        if scaled < (i64::MIN as f64) || scaled > (i64::MAX as f64) {
            return None;
        }
        Some(Self(scaled as i64))
    }

    #[inline]
    pub const fn raw(self) -> i64 {
        self.0
    }

    #[inline]
    pub const fn to_bps(self) -> Bps {
        Bps(self.0)
    }

    /// Annualized APR percentage (`rate_1h * 8760 * 100`) returned in basis points of 1% (or plain f64 for display).
    #[inline]
    pub const fn annual_bps(self) -> Bps {
        Bps(self.0.saturating_mul(8_760))
    }

    /// Annualized APR in hundredths of a percent (`1% = 100`, `20.50% = 2050`).
    #[inline]
    pub const fn apr_pct_x100(self) -> i64 {
        // rate * 8760 * 100 * 100 / 10^8 = rate * 87_600_000 / 100_000_000
        let v = (self.0 as i128).saturating_mul(87_600_000) / SCALE_I128;
        v as i64
    }

    #[inline]
    pub fn to_f64(self) -> f64 {
        (self.0 as f64) / (SCALE as f64)
    }
}

impl Add for Rate {
    type Output = Self;
    #[inline]
    fn add(self, rhs: Self) -> Self::Output {
        Self(self.0.saturating_add(rhs.0))
    }
}

impl Sub for Rate {
    type Output = Self;
    #[inline]
    fn sub(self, rhs: Self) -> Self::Output {
        Self(self.0.saturating_sub(rhs.0))
    }
}

const fn gcd_i128(mut a: i128, mut b: i128) -> i128 {
    if a < 0 {
        a = -a;
    }
    if b < 0 {
        b = -b;
    }
    while b != 0 {
        let t = a % b;
        a = b;
        b = t;
    }
    if a == 0 {
        1
    } else {
        a
    }
}

fn write_scaled_i128(f: &mut fmt::Formatter<'_>, val: i128) -> fmt::Result {
    let neg = val < 0;
    let abs = val.unsigned_abs();
    let whole = abs / (SCALE_I128 as u128);
    let frac = abs % (SCALE_I128 as u128);
    if neg {
        write!(f, "-")?;
    }
    if frac == 0 {
        write!(f, "{whole}")
    } else {
        let s = format!("{frac:08}");
        let trimmed = s.trim_end_matches('0');
        write!(f, "{whole}.{trimmed}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_point_exact_notional_and_vwap() {
        let px1 = Price::from_f64_lossy(184.97).unwrap();
        let px2 = Price::from_f64_lossy(184.95).unwrap();
        let q = Qty::from_f64_lossy(0.5).unwrap();
        let n1 = px1.mul_qty(q);
        let n2 = px2.mul_qty(q);
        let total_notional = n1 + n2;
        let total_qty = q.checked_add(q).unwrap();
        assert_eq!(total_qty, Qty::from_int(1).unwrap());
        let vwap = total_notional.div_qty_to_price(total_qty).unwrap();
        assert_eq!(vwap, Price::from_f64_lossy(184.96).unwrap());
    }

    #[test]
    fn common_step_lcm_exact() {
        let a = Qty::from_f64_lossy(0.02).unwrap();
        let b = Qty::from_f64_lossy(0.03).unwrap();
        assert_eq!(Qty::common_step(a, b), Qty::from_f64_lossy(0.06).unwrap());

        let c = Qty::from_f64_lossy(0.1).unwrap();
        let d = Qty::from_f64_lossy(0.25).unwrap();
        assert_eq!(Qty::common_step(c, d), Qty::from_f64_lossy(0.5).unwrap());
    }

    #[test]
    fn bps_and_rate_exact() {
        let p_ref = Price::from_int(200).unwrap();
        let p_up = Price::from_f64_lossy(200.50).unwrap(); // +25 bps
        let diff = p_up.bps_diff_from(p_ref).unwrap();
        assert_eq!(diff, Bps::from_int(25));
        assert_eq!(p_ref.shift_bps(Bps::from_int(25)), p_up);

        let notional = Usd::from_dollars(10_000);
        let fee = notional.mul_bps(Bps::from_tenths(35)); // 3.5 bps of $10,000 = $3.50
        assert_eq!(fee, Usd::from_cents(350));

        // 0.0001 / hr = 87.60% APR
        let r = Rate::from_f64_lossy(0.0001).unwrap();
        assert_eq!(r.apr_pct_x100(), 8_760);
    }
}

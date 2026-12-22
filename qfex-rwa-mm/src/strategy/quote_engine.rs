use crate::config::{PilotRule, LighterFilterConfig, LiveMarketConfig, RiskConfig};
use crate::marketdata::lighter_ws::FastAnchorSignal;
use crate::marketdata::qfex_mds_ws::QfexBookTop;
use crate::protocol::RefDataInstrument;
use rust_decimal::{Decimal, RoundingStrategy};
use std::str::FromStr;

/// 单侧目标 ALO 挂单指令
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DesiredOrder {
    pub price: Decimal,
    pub qty: Decimal,
    pub reduce_only: bool,
}

/// 单标的当前持仓、冷却与基差状态
#[derive(Debug, Clone)]
pub struct MarketRuntimeState {
    pub position_qty: Decimal,
    pub holding_secs: u64,
    pub other_markets_abs_notional_usd: Decimal,
    pub basis_ema_bps: Option<Decimal>,
    pub now_ms: u64,
    pub bid_cooldown_until_ms: u64,
    pub ask_cooldown_until_ms: u64,
}

/// 报价引擎输出
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QuoteAction {
    CancelAllHalt { reason: &'static str },
    Quote {
        bid: Option<DesiredOrder>,
        ask: Option<DesiredOrder>,
        emergency_cancel_bid: bool,
        emergency_cancel_ask: bool,
        lighter_valid: bool,
        lighter_jump_triggered: bool,
        basis_defend_triggered: bool,
        new_bid_cooldown_until_ms: u64,
        new_ask_cooldown_until_ms: u64,
        note: &'static str,
    },
}

/// NYSE/NASDAQ 全天法定休市日（ET 日历日期，覆盖 2025–2027；超出年份按 fail-closed 视作非 RTH）。
fn is_us_equity_full_holiday_et(year: i64, month: u32, day: u32) -> bool {
    if year > 2027 {
        return true;
    }
    matches!(
        (year, month, day),
        // 2025
        (2025, 1, 1)
            | (2025, 1, 9) // National Day of Mourning (Jimmy Carter)
            | (2025, 1, 20)
            | (2025, 2, 17)
            | (2025, 4, 18)
            | (2025, 5, 26)
            | (2025, 6, 19)
            | (2025, 7, 4)
            | (2025, 9, 1)
            | (2025, 11, 27)
            | (2025, 12, 25)
            // 2026
            | (2026, 1, 1)   // New Year's Day
            | (2026, 1, 19)  // MLK Jr. Day
            | (2026, 2, 16)  // Presidents' Day
            | (2026, 4, 3)   // Good Friday
            | (2026, 5, 25)  // Memorial Day
            | (2026, 6, 19)  // Juneteenth
            | (2026, 7, 3)   // Independence Day (observed)
            | (2026, 9, 7)   // Labor Day
            | (2026, 11, 26) // Thanksgiving
            | (2026, 12, 25) // Christmas Day
            // 2027
            | (2027, 1, 1)   // New Year's Day
            | (2027, 1, 18)  // MLK Jr. Day
            | (2027, 2, 15)  // Presidents' Day
            | (2027, 3, 26)  // Good Friday
            | (2027, 5, 31)  // Memorial Day
            | (2027, 6, 18)  // Juneteenth (observed)
            | (2027, 7, 5)   // Independence Day (observed)
            | (2027, 9, 6)   // Labor Day
            | (2027, 11, 25) // Thanksgiving
            | (2027, 12, 24) // Christmas Day (observed)
    )
}

/// NYSE/NASDAQ 提前收市日（13:00 ET 收盘，覆盖 2025–2027）。
fn is_us_equity_early_close_et(year: i64, month: u32, day: u32) -> bool {
    matches!(
        (year, month, day),
        // 2025
        (2025, 7, 3) | (2025, 11, 28) | (2025, 12, 24)
            // 2026
            | (2026, 11, 27) // Day after Thanksgiving
            | (2026, 12, 24) // Christmas Eve
            // 2027
            | (2027, 11, 26) // Day after Thanksgiving
    )
}

/// 精确判定指定 Unix 秒是否处于美股常规交易时段（US RTH: 周一至周五 09:30–16:00 America/New_York，
/// 自动处理 DST、美股法定全天休市日以及 13:00 ET 提前收市日）。
pub fn is_us_rth_epoch_secs(unix_secs: i64) -> bool {
    // Civil date from days since 1970-01-01 (Howard Hinnant algorithm)
    let days = unix_secs.div_euclid(86_400);
    let secs_of_day = unix_secs.rem_euclid(86_400);
    // 1970-01-01 is Thursday (weekday 3 if Mon=0..Sun=6)
    let (year, month, day) = civil_from_days(days);
    let offset_secs = us_eastern_utc_offset_secs(year, month, day, secs_of_day);
    let et_secs = unix_secs + offset_secs;
    let et_days = et_secs.div_euclid(86_400);
    let et_sod = et_secs.rem_euclid(86_400);
    let dow = (et_days + 3).rem_euclid(7); // 0=Mon .. 4=Fri, 5=Sat, 6=Sun
    if dow >= 5 {
        return false;
    }
    let (et_year, et_month, et_day) = civil_from_days(et_days);
    if is_us_equity_full_holiday_et(et_year, et_month, et_day) {
        return false;
    }
    let close_min = if is_us_equity_early_close_et(et_year, et_month, et_day) {
        13 * 60
    } else {
        16 * 60
    };
    let et_min = et_sod / 60;
    (9 * 60 + 30) <= et_min && et_min < close_min
}

fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + if m <= 2 { 1 } else { 0 };
    (year, m as u32, d as u32)
}

fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = y - if m <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m_adj = if m > 2 { m - 3 } else { m + 9 } as u64;
    let doy = (153 * m_adj + 2) / 5 + d as u64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe as i64 - 719_468
}

/// 计算某月第 N 个周日是几号（n=1 表示第 1 个周日，n=2 表示第 2 个周日）
fn nth_sunday_of_month(year: i64, month: u32, n: u32) -> u32 {
    let first_days = days_from_civil(year, month, 1);
    let first_dow = (first_days + 3).rem_euclid(7) as u32; // 0=Mon..6=Sun
    let offset_to_sun = (6 + 7 - first_dow) % 7;
    1 + offset_to_sun + (n - 1) * 7
}

/// 返回 US Eastern 相对 UTC 的偏移秒数（EST=-18000, EDT=-14400）
fn us_eastern_utc_offset_secs(year: i64, month: u32, day: u32, utc_secs_of_day: i64) -> i64 {
    let dst_start_day = nth_sunday_of_month(year, 3, 2); // 3月第2个周日 02:00 EST = 07:00 UTC
    let dst_end_day = nth_sunday_of_month(year, 11, 1); // 11月第1个周日 02:00 EDT = 06:00 UTC

    let cur_key = (month, day, utc_secs_of_day);
    let start_key = (3u32, dst_start_day, 7 * 3600);
    let end_key = (11u32, dst_end_day, 6 * 3600);

    if cur_key >= start_key && cur_key < end_key {
        -4 * 3600 // EDT
    } else {
        -5 * 3600 // EST
    }
}

/// 更新时间衰减型 60s 基差 EMA（basis = (lighter_mid - qfex_mid) / qfex_mid * 10_000）
pub fn update_basis_ema(
    prev_ema: Option<Decimal>,
    lighter_mid: Decimal,
    qfex_mid: Decimal,
    dt_secs: f64,
    window_secs: u64,
) -> Option<Decimal> {
    if qfex_mid <= Decimal::ZERO || lighter_mid <= Decimal::ZERO {
        return prev_ema;
    }
    let basis_bps = ((lighter_mid - qfex_mid) / qfex_mid) * Decimal::from(10_000);
    let Some(prev) = prev_ema else {
        return Some(basis_bps);
    };
    let tau = (window_secs.max(1)) as f64;
    let alpha_f = 1.0 - (-dt_secs.max(0.0) / tau).exp();
    let alpha = Decimal::from_str(&format!("{alpha_f:.6}")).unwrap_or(Decimal::ZERO);
    Some(prev + alpha * (basis_bps - prev))
}

/// 校验 Lighter 快锚健康度并给出细化原因：
/// 1. 链路断流或未初始化由 ws_age_ms <= max_ws_age_ms 判定（单标的盘口安静不误判为离线）
/// 2. 自身点差过宽或 150ms 极端跳变单独归因（支持分标的 max_spread_bps 覆盖）
pub fn check_lighter_signal(
    sig: Option<&FastAnchorSignal>,
    filter: &LighterFilterConfig,
    max_spread_bps_override: Option<Decimal>,
) -> Result<(), &'static str> {
    let Some(s) = sig else {
        return Err("LIGHTER_WS_OFFLINE");
    };
    if s.mid <= Decimal::ZERO || s.ws_age_ms > filter.max_ws_age_ms {
        return Err("LIGHTER_WS_OFFLINE");
    }
    // 防止单标的频道静默假死（90s 自愈前）持续以过期中价驱动反向基差防御；上限取 max(30s, max_age_ms)
    let max_book_age_ms = filter.max_age_ms.max(30_000);
    if s.age_ms > max_book_age_ms {
        return Err("LIGHTER_BOOK_STALE");
    }
    let eff_max_spread = max_spread_bps_override.unwrap_or(filter.max_spread_bps);
    if s.spread_bps < Decimal::ZERO || s.spread_bps > eff_max_spread {
        return Err("LIGHTER_SPREAD_ABNORMAL");
    }
    if s.ret_150ms_bps.abs() > filter.max_abs_ret_150ms_bps {
        return Err("LIGHTER_RET_EXTREME");
    }
    Ok(())
}

fn floor_to_tick(px: Decimal, tick: Decimal) -> Decimal {
    ((px / tick).round_dp_with_strategy(0, RoundingStrategy::ToZero) * tick).normalize()
}

fn ceil_to_tick(px: Decimal, tick: Decimal) -> Decimal {
    ((px / tick).round_dp_with_strategy(0, RoundingStrategy::AwayFromZero) * tick).normalize()
}

/// 红线 3：计算下单数量，反向平仓在 |pos| <= 1.25 * target_qty 且不突破硬名义上限时直接对齐 |pos| 一次性平干净；
/// 若整仓名义额超过硬上限（例如 15U 试验上限下持仓涨至 15.4U），则按上限分批减仓而不被硬上限卡死。
fn compute_order_qty(
    price: Decimal,
    target_notional_usd: Decimal,
    reduce_only: bool,
    abs_pos_qty: Decimal,
    spec: &RefDataInstrument,
    max_order_notional_usd: Option<Decimal>,
) -> Option<Decimal> {
    if price <= Decimal::ZERO {
        return None;
    }
    let min_qty = spec.effective_min_qty();
    let min_notional = spec.min_notional.unwrap_or(Decimal::ZERO);
    let lot = spec.lot_size;
    let fits_cap = |q: Decimal| max_order_notional_usd.is_none_or(|cap| q * price <= cap);
    let is_valid = |q: Decimal| q >= min_qty && q * price >= min_notional && fits_cap(q);

    let floor_lots = |raw: Decimal| -> Decimal {
        let steps = (raw / lot).round_dp_with_strategy(0, RoundingStrategy::ToZero);
        (steps * lot).normalize()
    };

    let close_all_qty = |pos: Decimal| -> Option<Decimal> {
        let q = floor_lots(pos);
        is_valid(q).then_some(q)
    };

    if reduce_only {
        if abs_pos_qty <= Decimal::ZERO {
            return None;
        }
        let eff_target = max_order_notional_usd
            .map(|cap| target_notional_usd.min(cap))
            .unwrap_or(target_notional_usd);
        let raw_target_qty = eff_target / price;
        let close_all_thresh = raw_target_qty * Decimal::from_str("1.25").unwrap();
        if abs_pos_qty <= close_all_thresh {
            if let Some(q_all) = close_all_qty(abs_pos_qty) {
                return Some(q_all);
            }
        }
        let cap_qty = max_order_notional_usd
            .map(|cap| floor_lots(cap / price))
            .unwrap_or(abs_pos_qty);
        let q = floor_lots(raw_target_qty.min(abs_pos_qty)).min(cap_qty);
        let rem = (abs_pos_qty - q).max(Decimal::ZERO);
        let rem_leaves_dust = rem > Decimal::ZERO && (rem < min_qty || rem * price < min_notional);
        if !rem_leaves_dust && is_valid(q) {
            return Some(q);
        }
        if let Some(q_all) = close_all_qty(abs_pos_qty) {
            return Some(q_all);
        }
        if rem_leaves_dust {
            let min_rem_notional_qty = if min_notional > Decimal::ZERO {
                (((min_notional / price) / lot).round_dp_with_strategy(0, RoundingStrategy::AwayFromZero) * lot).normalize()
            } else {
                Decimal::ZERO
            };
            let min_tradable_rem = min_qty.max(min_rem_notional_qty);
            if abs_pos_qty > min_tradable_rem {
                let split_q = floor_lots(abs_pos_qty - min_tradable_rem).min(cap_qty);
                if is_valid(split_q) {
                    return Some(split_q);
                }
            }
        }
        is_valid(q).then_some(q)
    } else {
        let raw = target_notional_usd / price;
        let steps = (raw / lot).round_dp_with_strategy(0, RoundingStrategy::AwayFromZero);
        let mut q = (steps * lot).normalize();
        if q < min_qty {
            q = min_qty.normalize();
        }
        if q * price < min_notional {
            let min_steps =
                ((min_notional / price) / lot).round_dp_with_strategy(0, RoundingStrategy::AwayFromZero);
            q = (min_steps * lot).normalize();
        }
        if q > Decimal::ZERO {
            Some(q)
        } else {
            None
        }
    }
}

/// 开盘前按最小数量、步长及最新价格检查可交易性：若最小单名义额超过单笔上限则标记仅观察，不自动提额
pub fn is_observe_only_for_open(
    spec: &RefDataInstrument,
    mcfg: &LiveMarketConfig,
    ref_price: Decimal,
) -> bool {
    if ref_price <= Decimal::ZERO {
        return false;
    }
    let min_qty_notional = spec.effective_min_qty() * ref_price;
    let min_notional = spec.min_notional.unwrap_or(Decimal::ZERO);
    let required = min_qty_notional.max(min_notional);
    required > mcfg.order_notional_usd
}

/// 纯函数严格 0 bps ALO 报价决策器（QFEX 2Hz BBO + Lighter 2.84ms 快锚驱动）
pub fn evaluate_quote(
    spec: &RefDataInstrument,
    mcfg: &LiveMarketConfig,
    risk: &RiskConfig,
    filter: &LighterFilterConfig,
    book: &QfexBookTop,
    lighter: Option<&FastAnchorSignal>,
    state: &MarketRuntimeState,
    is_rth: bool,
) -> QuoteAction {
    if mcfg.pilot.is_some() && (!is_rth || !PilotRule::allowed(state.now_ms, true)) {
        return QuoteAction::CancelAllHalt { reason: "PILOT_CLOSED" };
    }
    if spec.tick_size <= Decimal::ZERO || spec.lot_size <= Decimal::ZERO {
        return QuoteAction::CancelAllHalt { reason: "INVALID_MARKET_INCREMENT" };
    }
    if !spec.supports_alo() {
        return QuoteAction::CancelAllHalt {
            reason: "ALO_NOT_SUPPORTED",
        };
    }
    if book.age_ms(state.now_ms) > risk.qfex_bbo_max_age_ms {
        return QuoteAction::CancelAllHalt {
            reason: "QFEX_BBO_STALE",
        };
    }
    if book.best_bid <= Decimal::ZERO || book.best_ask <= book.best_bid {
        return QuoteAction::CancelAllHalt {
            reason: "QFEX_BOOK_INVALID",
        };
    }

    let spread_bps = book.spread_bps();
    if spread_bps > mcfg.max_abnormal_spread_bps {
        return QuoteAction::CancelAllHalt {
            reason: "ABNORMAL_WIDE_SPREAD",
        };
    }

    let lighter_check = check_lighter_signal(lighter, filter, mcfg.lighter_max_spread_bps);
    let lighter_valid = lighter_check.is_ok();
    if let Err(reason) = lighter_check {
        if risk.require_lighter_online {
            return QuoteAction::CancelAllHalt { reason };
        }
    }

    let mid = book.mid();
    let pos_qty = state.position_qty;
    let abs_pos_qty = pos_qty.abs();
    let pos_notional_usd = pos_qty * mid; // 正=多，负=空
    let abs_pos_notional = pos_notional_usd.abs();
    let total_combined_notional = state.other_markets_abs_notional_usd + abs_pos_notional;

    let mut bid_cd = state.bid_cooldown_until_ms;
    let mut ask_cd = state.ask_cooldown_until_ms;
    let mut emerg_bid = false;
    let mut emerg_ask = false;
    let mut lighter_jump = false;
    let mut basis_defend = false;

    // 1. Lighter 2.84ms 快锚跳价撤单 + 基差偏离防御（核心护城河：5ms 撤单 vs 500ms Speed Bump）
    if let (true, Some(sig)) = (lighter_valid, lighter) {
        if mcfg.lighter_jump_cancel_bps > Decimal::ZERO {
            if sig.ret_150ms_bps <= -mcfg.lighter_jump_cancel_bps {
                emerg_bid = true;
                lighter_jump = true;
                bid_cd = bid_cd.max(state.now_ms.saturating_add(mcfg.lighter_jump_cooldown_ms));
            } else if sig.ret_150ms_bps >= mcfg.lighter_jump_cancel_bps {
                emerg_ask = true;
                lighter_jump = true;
                ask_cd = ask_cd.max(state.now_ms.saturating_add(mcfg.lighter_jump_cooldown_ms));
            }
        }

        if mcfg.basis_defend_bps > Decimal::ZERO {
            if let Some(ema) = state.basis_ema_bps {
                let cur_basis = ((sig.mid - mid) / mid) * Decimal::from(10_000);
                let dev = cur_basis - ema;
                if dev <= -mcfg.basis_defend_bps {
                    emerg_bid = true;
                    basis_defend = true;
                } else if dev >= mcfg.basis_defend_bps {
                    emerg_ask = true;
                    basis_defend = true;
                }
            }
        }
    }

    // 2. 盘外只减仓门控（红线 3）
    let outside_rth_ro = !is_rth && risk.outside_rth_reduce_only;
    // No averaging, reversal or dust top-ups. A carried position blocks fresh entry.
    let exit_only = outside_rth_ro || mcfg.reduce_only || (mcfg.pilot.is_some()
        && (!pos_qty.is_zero() || !PilotRule::allowed(state.now_ms, false)));
    let entry_ok = |price: Decimal, own: Decimal, opposite: Decimal| {
        let Some(rule) = mcfg.pilot else { return true };
        rule.accepts(price, own, opposite, spread_bps)
    };
    let spread_too_tight = spread_bps < mcfg.min_open_spread_bps;

    let can_open_long = !exit_only
        && entry_ok(book.best_bid, book.best_bid_qty, book.best_ask_qty)
        && !spread_too_tight
        && pos_notional_usd < mcfg.one_side_halt_usd
        && pos_notional_usd < mcfg.max_net_inventory_usd
        && (pos_qty < Decimal::ZERO
            || total_combined_notional + mcfg.order_notional_usd <= risk.max_combined_notional_usd);
    let can_open_short = !exit_only
        && entry_ok(book.best_ask, book.best_ask_qty, book.best_bid_qty)
        && !spread_too_tight
        && (-pos_notional_usd) < mcfg.one_side_halt_usd
        && (-pos_notional_usd) < mcfg.max_net_inventory_usd
        && (pos_qty > Decimal::ZERO
            || total_combined_notional + mcfg.order_notional_usd <= risk.max_combined_notional_usd);

    let need_reduce_short = pos_qty < Decimal::ZERO;
    let need_reduce_long = pos_qty > Decimal::ZERO;

    let tick = spec.tick_size;
    let spread_ticks = ((book.best_ask - book.best_bid) / tick)
        .round_dp_with_strategy(0, RoundingStrategy::ToZero);

    // 3. 买侧定价与数量（严格 ALO 不跨盘）
    // Apply caps to the final lot-rounded order, including minimum-size adjustments.
    let pilot_cap_usd = mcfg.pilot.map(|_| Decimal::from(15));
    let within_limits = |order: &DesiredOrder| {
        if let Some(cap) = pilot_cap_usd {
            if order.qty * order.price > cap {
                return false;
            }
        }
        let projected = abs_pos_notional + order.qty * order.price.max(mid);
        order.reduce_only || (projected <= mcfg.max_net_inventory_usd
            && state.other_markets_abs_notional_usd + projected <= risk.max_combined_notional_usd)
    };
    let bid_order = if emerg_bid || state.now_ms < bid_cd {
        None
    } else if !can_open_long && !need_reduce_short {
        None
    } else {
        let reduce_only = need_reduce_short;
        let is_reducing = need_reduce_short;
        let mut px = book.best_bid;
        if mcfg.allow_pennying && spread_ticks >= Decimal::from(3) && (!is_reducing || state.holding_secs >= mcfg.inventory_aging_secs) {
            px += tick;
        }
        // 多头软偏斜：持多超过 soft_skew_usd 时买单后退 1~2 tick
        if pos_notional_usd > mcfg.soft_skew_usd && !is_reducing {
            let steps = if pos_notional_usd > mcfg.soft_skew_usd * Decimal::TWO {
                Decimal::TWO
            } else {
                Decimal::ONE
            };
            px -= tick * steps;
        }
        // 严格 Post-Only 安全钳位：买单绝不可 >= best_ask
        let max_safe_bid = book.best_ask - tick;
        px = floor_to_tick(px.min(max_safe_bid), tick);
        if px > Decimal::ZERO && px < book.best_ask {
            let ro_order = if reduce_only {
                compute_order_qty(px, mcfg.order_notional_usd, true, abs_pos_qty, spec, pilot_cap_usd).map(|qty| {
                    DesiredOrder {
                        price: px,
                        qty,
                        reduce_only: true,
                    }
                })
            } else {
                None
            };
            // 若残余空仓低于最小下单额且允许开多，回退为普通单避免单边锁死
            if ro_order.is_some() {
                ro_order
            } else if !reduce_only || can_open_long {
                compute_order_qty(px, mcfg.order_notional_usd, false, abs_pos_qty, spec, pilot_cap_usd).map(|qty| {
                    DesiredOrder {
                        price: px,
                        qty,
                        reduce_only: false,
                    }
                })
            } else {
                None
            }
        } else {
            None
        }
    }
    .filter(within_limits);

    // 4. 卖侧定价与数量（严格 ALO 不跨盘）
    let ask_order = if emerg_ask || state.now_ms < ask_cd {
        None
    } else if !can_open_short && !need_reduce_long {
        None
    } else {
        let reduce_only = need_reduce_long;
        let is_reducing = need_reduce_long;
        let mut px = book.best_ask;
        if mcfg.allow_pennying && spread_ticks >= Decimal::from(3) && (!is_reducing || state.holding_secs >= mcfg.inventory_aging_secs) {
            px -= tick;
        }
        // 空头软偏斜：持空超过 soft_skew_usd 时卖单后退 1~2 tick
        if (-pos_notional_usd) > mcfg.soft_skew_usd && !is_reducing {
            let steps = if (-pos_notional_usd) > mcfg.soft_skew_usd * Decimal::TWO {
                Decimal::TWO
            } else {
                Decimal::ONE
            };
            px += tick * steps;
        }
        // 严格 Post-Only 安全钳位：卖单绝不可 <= best_bid
        let min_safe_ask = book.best_bid + tick;
        px = ceil_to_tick(px.max(min_safe_ask), tick);
        if px > book.best_bid {
            let ro_order = if reduce_only {
                compute_order_qty(px, mcfg.order_notional_usd, true, abs_pos_qty, spec, pilot_cap_usd).map(|qty| {
                    DesiredOrder {
                        price: px,
                        qty,
                        reduce_only: true,
                    }
                })
            } else {
                None
            };
            // 若残余多仓低于最小下单额且允许开空，回退为普通单避免单边锁死
            if ro_order.is_some() {
                ro_order
            } else if !reduce_only || can_open_short {
                compute_order_qty(px, mcfg.order_notional_usd, false, abs_pos_qty, spec, pilot_cap_usd).map(|qty| {
                    DesiredOrder {
                        price: px,
                        qty,
                        reduce_only: false,
                    }
                })
            } else {
                None
            }
        } else {
            None
        }
    }
    .filter(within_limits);

    let note = if mcfg.reduce_only {
        "MARKET_REDUCE_ONLY"
    } else if outside_rth_ro {
        "OUTSIDE_RTH_REDUCE_ONLY"
    } else if lighter_jump {
        "LIGHTER_JUMP_DEFEND"
    } else if basis_defend {
        "BASIS_DEFEND"
    } else if spread_too_tight {
        "SPREAD_TOO_TIGHT"
    } else {
        "NORMAL_ALO_QUOTE"
    };

    QuoteAction::Quote {
        bid: bid_order,
        ask: ask_order,
        emergency_cancel_bid: emerg_bid,
        emergency_cancel_ask: emerg_ask,
        lighter_valid,
        lighter_jump_triggered: lighter_jump,
        basis_defend_triggered: basis_defend,
        new_bid_cooldown_until_ms: bid_cd,
        new_ask_cooldown_until_ms: ask_cd,
        note,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mock_spec() -> RefDataInstrument {
        RefDataInstrument {
            symbol: "MSTR-USD".into(),
            clob_pair_id: Some("10".into()),
            tick_size: Decimal::from_str("0.01").unwrap(),
            lot_size: Decimal::from_str("0.01").unwrap(),
            min_quantity: Some(Decimal::from_str("0.01").unwrap()),
            max_quantity: Some(Decimal::from(100_000)),
            min_price: Some(Decimal::from(1)),
            max_price: Some(Decimal::from(1000)),
            min_notional: Some(Decimal::from(5)),
            underlier_price: Some(Decimal::from_str("62.16").unwrap()),
            default_max_leverage: Some(Decimal::from(10)),
            order_types: vec!["LIMIT".into(), "ALO".into()],
            order_time_in_force: vec!["GTC".into()],
        }
    }

    fn mock_mcfg() -> LiveMarketConfig {
        LiveMarketConfig {
            symbol: "MSTR-USD".into(),
            pilot: None,
            lighter_market_id: 122,
            order_notional_usd: Decimal::from(15),
            max_net_inventory_usd: Decimal::from(45),
            soft_skew_usd: Decimal::from(18),
            one_side_halt_usd: Decimal::from(35),
            min_open_spread_bps: Decimal::from_str("2.0").unwrap(),
            max_abnormal_spread_bps: Decimal::from(25),
            lighter_jump_cancel_bps: Decimal::from_str("1.5").unwrap(),
            lighter_jump_cooldown_ms: 600,
            basis_ema_window_secs: 60,
            basis_defend_bps: Decimal::from_str("2.5").unwrap(),
            min_requote_ms: 500,
            inventory_aging_secs: 600,
            allow_pennying: false,
            reduce_only: false,
            lighter_max_spread_bps: None,
        }
    }

    fn mock_risk() -> RiskConfig {
        RiskConfig {
            total_capital_usd: Decimal::from(100),
            max_combined_notional_usd: Decimal::from(70),
            hourly_stop_loss_usd: Decimal::from_str("2.5").unwrap(),
            daily_stop_loss_usd: Decimal::from_str("5.0").unwrap(),
            qfex_bbo_max_age_ms: 2500,
            outside_rth_reduce_only: true,
            require_lighter_online: false,
        }
    }

    fn mock_filter() -> LighterFilterConfig {
        LighterFilterConfig {
            max_age_ms: 500,
            max_ws_age_ms: 5000,
            max_spread_bps: Decimal::from(8),
            max_abs_ret_150ms_bps: Decimal::from(25),
        }
    }

    #[test]
    fn rth_clock_checks_est_and_edt_correctly() {
        // 2026-12-11 (Friday, EST=UTC-5): 15:00 UTC = 10:00 EST -> RTH
        let fri_rth = days_from_civil(2026, 12, 11) * 86_400 + 15 * 3600;
        assert!(is_us_rth_epoch_secs(fri_rth));

        // 2026-12-11 21:05 UTC = 16:05 EST -> outside RTH
        let fri_after = days_from_civil(2026, 12, 11) * 86_400 + 21 * 3600 + 300;
        assert!(!is_us_rth_epoch_secs(fri_after));

        // 2026-12-12 (Saturday) -> outside RTH
        let sat = days_from_civil(2026, 12, 12) * 86_400 + 15 * 3600;
        assert!(!is_us_rth_epoch_secs(sat));

        // 2026-07-15 (Wednesday, EDT=UTC-4): 13:35 UTC = 09:35 EDT -> RTH
        let summer_rth = days_from_civil(2026, 7, 15) * 86_400 + 13 * 3600 + 35 * 60;
        assert!(is_us_rth_epoch_secs(summer_rth));

        // 2026-12-25 (Friday, Christmas Day): 15:00 UTC = 10:00 EST -> full holiday, NOT RTH
        let xmas = days_from_civil(2026, 12, 25) * 86_400 + 15 * 3600;
        assert!(!is_us_rth_epoch_secs(xmas));

        // 2026-12-24 (Thursday, Christmas Eve early close 13:00 EST):
        // 17:30 UTC = 12:30 EST -> RTH; 18:05 UTC = 13:05 EST -> closed
        let xmas_eve_open = days_from_civil(2026, 12, 24) * 86_400 + 17 * 3600 + 30 * 60;
        let xmas_eve_after = days_from_civil(2026, 12, 24) * 86_400 + 18 * 3600 + 5 * 60;
        assert!(is_us_rth_epoch_secs(xmas_eve_open));
        assert!(!is_us_rth_epoch_secs(xmas_eve_after));

        // 2027-01-01 (Friday, New Year's Day): 15:00 UTC = 10:00 EST -> full holiday, NOT RTH
        let new_year = days_from_civil(2027, 1, 1) * 86_400 + 15 * 3600;
        assert!(!is_us_rth_epoch_secs(new_year));
    }

    #[test]
    fn monday_scope_and_signal_filters() {
        use crate::config::AppConfig;
        let mut cfg = AppConfig::load(std::path::Path::new("../config/qfex_20261221.toml")).unwrap();
        cfg.require_live_sections().unwrap();
        assert!(is_us_rth_epoch_secs((PilotRule::OPEN / 1000) as i64));
        assert!(!PilotRule::allowed(PilotRule::OPEN - 1, false));
        assert!(!PilotRule::allowed(PilotRule::REDUCE, false));
        assert!(PilotRule::allowed(PilotRule::REDUCE, true));
        assert!(!PilotRule::allowed(PilotRule::STOP - 5000, true));
        assert!(!PilotRule::allowed(PilotRule::OPEN + 86400000, false));
        let check = |symbol: &str, now, pos: Decimal, bid_qty, ask_qty, ticks, minimum, other| {
            let m = cfg.live_markets.iter().find(|m| m.symbol == symbol).unwrap();
            let mut spec = mock_spec();
            spec.min_quantity = Some(minimum);
            let mut risk = cfg.risk.clone().unwrap();
            risk.require_lighter_online = false; // isolate entry logic in this fixture
            let book = QfexBookTop {
                best_bid: Decimal::from(100), best_ask: Decimal::from(100) + Decimal::new(ticks, 2),
                best_bid_qty: Decimal::new(bid_qty, 1), best_ask_qty: Decimal::new(ask_qty, 1),
                recv_ms: now,
            };
            let state = MarketRuntimeState {
                position_qty: pos, holding_secs: 0, other_markets_abs_notional_usd: Decimal::from(other),
                basis_ema_bps: None, now_ms: now, bid_cooldown_until_ms: 0, ask_cooldown_until_ms: 0,
            };
            match evaluate_quote(&spec, m, &risk, &mock_filter(), &book, None, &state, true) {
                QuoteAction::Quote { bid, ask, .. } => {
                    for o in bid.iter().chain(ask.iter()) {
                        assert!(o.price * o.qty <= Decimal::from(15));
                        assert_eq!(o.reduce_only, !pos.is_zero());
                    }
                    (bid.is_some(), ask.is_some())
                }
                QuoteAction::CancelAllHalt { reason: "PILOT_CLOSED" } => (false,false),
                other => panic!("{other:?}"),
            }
        };
        let t = PilotRule::OPEN;
        let z = Decimal::ZERO;
        let min = Decimal::new(1,2);
        assert_eq!(check("CBRS-USD",t,z,20,10,4,min,0),(true,false));
        assert_eq!(check("GOOGL-USD",t,z,10,20,4,Decimal::ONE,0),(false,false));
        assert_eq!(check("MU-USD",t,z,10,9,4,min,0),(false,true));
        assert_eq!(check("INTC-USD",t,z,10,10,2,min,0),(false,false));
        assert_eq!(check("INTC-USD",t,z,10,10,4,min,0),(true,true));
        assert_eq!(check("INTC-USD",t,z,10,10,4,min,62),(false,false));
        assert_eq!(check("NBIS-USD",t,Decimal::new(-8,3),1,1,4,min,0),(false,false));
        assert_eq!(check("MU-USD",PilotRule::REDUCE,Decimal::new(1,1),1,1,4,min,0),(false,true));
        assert_eq!(check("MU-USD",PilotRule::REDUCE,z,1,1,4,min,0),(false,false));
        assert_eq!(check("MU-USD",PilotRule::STOP,Decimal::new(1,1),1,1,4,min,0),(false,false));
        cfg.live_markets[0].order_notional_usd = Decimal::from(16);
        assert!(cfg.require_live_sections().is_err());
    }

    #[test]
    fn outside_rth_blocks_opening_and_closes_dust_cleanly() {
        let spec = mock_spec();
        let mcfg = mock_mcfg();
        let risk = mock_risk();
        let filter = mock_filter();
        let book = QfexBookTop {
            best_bid: Decimal::from_str("62.15").unwrap(),
            best_bid_qty: Decimal::from(10),
            best_ask: Decimal::from_str("62.18").unwrap(),
            best_ask_qty: Decimal::from(10),
            recv_ms: 10_000,
        };
        // 盘外空仓：双侧不挂
        let st_flat = MarketRuntimeState {
            position_qty: Decimal::ZERO,
            holding_secs: 0,
            other_markets_abs_notional_usd: Decimal::ZERO,
            basis_ema_bps: None,
            now_ms: 10_100,
            bid_cooldown_until_ms: 0,
            ask_cooldown_until_ms: 0,
        };
        match evaluate_quote(&spec, &mcfg, &risk, &filter, &book, None, &st_flat, false) {
            QuoteAction::Quote { bid, ask, note, .. } => {
                assert!(bid.is_none());
                assert!(ask.is_none());
                assert_eq!(note, "OUTSIDE_RTH_REDUCE_ONLY");
            }
            other => panic!("unexpected {other:?}"),
        }

        let mut restricted = mock_mcfg();
        restricted.reduce_only = true;
        assert!(matches!(
            evaluate_quote(
                &spec,
                &restricted,
                &risk,
                &filter,
                &book,
                None,
                &st_flat,
                true
            ),
            QuoteAction::Quote {
                bid: None,
                ask: None,
                ..
            }
        ));
        // 盘外持多 0.28（<= 1.25 * 0.24）：只挂 SELL reduce_only 且一次性对齐 0.28 防灰尘仓
        let st_long = MarketRuntimeState {
            position_qty: Decimal::from_str("0.28").unwrap(),
            ..st_flat
        };
        assert!(matches!(
            evaluate_quote(
                &spec,
                &restricted,
                &risk,
                &filter,
                &book,
                None,
                &st_long,
                true
            ),
            QuoteAction::Quote {
                bid: None,
                ask: Some(DesiredOrder {
                    reduce_only: true,
                    ..
                }),
                ..
            }
        ));
        match evaluate_quote(&spec, &mcfg, &risk, &filter, &book, None, &st_long, false) {
            QuoteAction::Quote { bid, ask, .. } => {
                assert!(bid.is_none());
                let a = ask.expect("expected reduce-only ask");
                assert!(a.reduce_only);
                assert_eq!(a.qty, Decimal::from_str("0.28").unwrap());
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn lighter_jump_triggers_emergency_cancel_on_toxic_side() {
        let spec = mock_spec();
        let mcfg = mock_mcfg();
        let risk = mock_risk();
        let filter = mock_filter();
        let book = QfexBookTop {
            best_bid: Decimal::from_str("62.15").unwrap(),
            best_bid_qty: Decimal::from(10),
            best_ask: Decimal::from_str("62.18").unwrap(),
            best_ask_qty: Decimal::from(10),
            recv_ms: 10_000,
        };
        let lighter_drop = FastAnchorSignal {
            mid: Decimal::from_str("62.10").unwrap(),
            spread_bps: Decimal::from(2),
            ret_150ms_bps: Decimal::from_str("-2.5").unwrap(),
            age_ms: 5,
            ws_age_ms: 5,
        };
        let st = MarketRuntimeState {
            position_qty: Decimal::ZERO,
            holding_secs: 0,
            other_markets_abs_notional_usd: Decimal::ZERO,
            basis_ema_bps: None,
            now_ms: 10_100,
            bid_cooldown_until_ms: 0,
            ask_cooldown_until_ms: 0,
        };
        match evaluate_quote(&spec, &mcfg, &risk, &filter, &book, Some(&lighter_drop), &st, true) {
            QuoteAction::Quote {
                bid,
                ask,
                emergency_cancel_bid,
                lighter_jump_triggered,
                ..
            } => {
                assert!(emergency_cancel_bid);
                assert!(lighter_jump_triggered);
                assert!(bid.is_none());
                assert!(ask.is_some());
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn quiet_lighter_book_with_live_ws_does_not_halt() {
        let spec = mock_spec();
        let mcfg = mock_mcfg();
        let mut risk = mock_risk();
        risk.require_lighter_online = true;
        let filter = mock_filter();
        let book = QfexBookTop {
            best_bid: Decimal::from_str("62.15").unwrap(),
            best_bid_qty: Decimal::from(10),
            best_ask: Decimal::from_str("62.18").unwrap(),
            best_ask_qty: Decimal::from(10),
            recv_ms: 10_000,
        };
        // 单标的安静 1200ms (>500ms)，但 WS 刚收到心跳 (ws_age_ms=100ms <= 5000ms) -> 正常报价不熔断
        let quiet_live = FastAnchorSignal {
            mid: Decimal::from_str("62.165").unwrap(),
            spread_bps: Decimal::from(2),
            ret_150ms_bps: Decimal::ZERO,
            age_ms: 1200,
            ws_age_ms: 100,
        };
        let st = MarketRuntimeState {
            position_qty: Decimal::ZERO,
            holding_secs: 0,
            other_markets_abs_notional_usd: Decimal::ZERO,
            basis_ema_bps: None,
            now_ms: 10_100,
            bid_cooldown_until_ms: 0,
            ask_cooldown_until_ms: 0,
        };
        match evaluate_quote(&spec, &mcfg, &risk, &filter, &book, Some(&quiet_live), &st, true) {
            QuoteAction::Quote { bid, ask, lighter_valid, .. } => {
                assert!(lighter_valid);
                assert!(bid.is_some());
                assert!(ask.is_some());
            }
            other => panic!("expected Quote, got {other:?}"),
        }

        let mut limited = risk.clone();
        limited.max_combined_notional_usd = mcfg.order_notional_usd;
        let result = evaluate_quote(&spec, &mcfg, &limited, &filter, &book, Some(&quiet_live), &st, true);
        assert!(matches!(result, QuoteAction::Quote { bid: None, ask: None, .. }));

        // Offline WS must still halt.
        let ws_dead = FastAnchorSignal {
            ws_age_ms: 6000,
            ..quiet_live
        };
        match evaluate_quote(&spec, &mcfg, &risk, &filter, &book, Some(&ws_dead), &st, true) {
            QuoteAction::CancelAllHalt { reason } => assert_eq!(reason, "LIGHTER_WS_OFFLINE"),
            other => panic!("expected CancelAllHalt, got {other:?}"),
        }

        // 分标的 lighter_max_spread_bps 覆盖：全局 8bps，单标的设 15bps，11bps 点差不误熔断
        let wide_nbis = FastAnchorSignal {
            spread_bps: Decimal::from(11),
            ..quiet_live
        };
        match evaluate_quote(&spec, &mcfg, &risk, &filter, &book, Some(&wide_nbis), &st, true) {
            QuoteAction::CancelAllHalt { reason } => assert_eq!(reason, "LIGHTER_SPREAD_ABNORMAL"),
            other => panic!("expected LIGHTER_SPREAD_ABNORMAL without override, got {other:?}"),
        }
        let mut mcfg_override = mcfg;
        mcfg_override.lighter_max_spread_bps = Some(Decimal::from(15));
        match evaluate_quote(
            &spec,
            &mcfg_override,
            &risk,
            &filter,
            &book,
            Some(&wide_nbis),
            &st,
            true,
        ) {
            QuoteAction::Quote { lighter_valid, .. } => assert!(lighter_valid),
            other => panic!("expected Quote with 15bps override, got {other:?}"),
        }
    }

    #[test]
    fn hard_cutoff_with_open_position_and_observe_only_tradability_check() {
        let mut spec = mock_spec();
        spec.lot_size = Decimal::new(1, 1);
        spec.min_quantity = Some(Decimal::new(1, 1));
        let mut mcfg = mock_mcfg();
        mcfg.order_notional_usd = Decimal::from(15);
        mcfg.pilot = Some(PilotRule::Wide);
        // GOOGL 最小单 0.1 * 290 = $29 > $15 -> 标记仅观察，不自动提额
        assert!(is_observe_only_for_open(&spec, &mcfg, Decimal::from(290)));
        assert!(!is_observe_only_for_open(&spec, &mcfg, Decimal::from(100)));

        let risk = mock_risk();
        let filter = mock_filter();
        let book = QfexBookTop {
            best_bid: Decimal::from_str("101.00").unwrap(),
            best_bid_qty: Decimal::from(10),
            best_ask: Decimal::from_str("101.10").unwrap(),
            best_ask_qty: Decimal::from(10),
            recv_ms: PilotRule::STOP + 1_000,
        };
        let st_open = MarketRuntimeState {
            position_qty: Decimal::new(138, 3),
            holding_secs: 600,
            other_markets_abs_notional_usd: Decimal::ZERO,
            basis_ema_bps: None,
            now_ms: PilotRule::STOP + 1_100,
            bid_cooldown_until_ms: 0,
            ask_cooldown_until_ms: 0,
        };
        match evaluate_quote(&spec, &mcfg, &risk, &filter, &book, None, &st_open, true) {
            QuoteAction::CancelAllHalt { reason } => {
                assert_eq!(reason, "PILOT_CLOSED")
            }
            other => panic!("expected PILOT_CLOSED, got {other:?}"),
        }
    }

    #[test]
    fn pilot_15u_cap_splits_appreciated_position_instead_of_blocking_reduce() {
        // P2-1 回归：单笔目标 14U、持仓因价格上涨升至 15.4U 时，按 15U 硬上限分批减仓而不是被拒绝成 None
        let mut spec = mock_spec();
        spec.lot_size = Decimal::new(1, 3);
        spec.min_quantity = Some(Decimal::new(1, 2)); // 0.01 (~$1.10)
        let mut mcfg = mock_mcfg();
        mcfg.order_notional_usd = Decimal::from(14);
        mcfg.pilot = Some(PilotRule::Wide);
        let risk = mock_risk();
        let filter = mock_filter();
        let book = QfexBookTop {
            best_bid: Decimal::from_str("109.90").unwrap(),
            best_bid_qty: Decimal::from(10),
            best_ask: Decimal::from_str("110.00").unwrap(),
            best_ask_qty: Decimal::from(10),
            recv_ms: PilotRule::OPEN + 1_000,
        };
        // 0.140 * 110.00 = $15.40 > $15 硬上限
        let st_open = MarketRuntimeState {
            position_qty: Decimal::new(140, 3),
            holding_secs: 60,
            other_markets_abs_notional_usd: Decimal::ZERO,
            basis_ema_bps: None,
            now_ms: PilotRule::OPEN + 1_100,
            bid_cooldown_until_ms: 0,
            ask_cooldown_until_ms: 0,
        };
        match evaluate_quote(&spec, &mcfg, &risk, &filter, &book, None, &st_open, true) {
            QuoteAction::Quote { ask: Some(ask), .. } => {
                assert!(ask.reduce_only);
                assert!(ask.qty > Decimal::ZERO && ask.qty < Decimal::new(140, 3));
                assert!(ask.qty * ask.price <= Decimal::from(15));
            }
            other => panic!("expected executable partial reduce order under $15 cap, got {other:?}"),
        }
    }
}

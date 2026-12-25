package orderbook

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
)

const (
	// Scale converts decimal prices/quantities into 1e8 fixed-point int64 keys
	// to avoid floating-point map key drift.
	PxScale             = 1e8
	MidHistoryMaxAgeMs  = 2_000
	RetMinWarmupMs      = 50
	RetMaxLookbackMs    = 1_000
	Ret150WindowMs      = 150
)

// Level represents one price level in an L2 order book.
type Level struct {
	Price float64
	Size  float64
}

type midSample struct {
	tsMs   uint64
	mid    float64
	spread float64
}

// LocalBook maintains a self-healing L2 order book for a single symbol,
// optional nonce/timestamp/update-ID continuity tracking, and causal mid-price history.
type LocalBook struct {
	Symbol            string
	bids              map[int64]float64
	asks              map[int64]float64
	Initialized       bool
	HasNonce          bool
	LastNonce         int64
	LastExTsNs        uint64
	HasDeltaSinceSnap bool
	LastUpdateID      int64
	HasSyncedDelta    bool
	LastRecvMs        uint64
	midHistory        []midSample
}

func NewLocalBook(symbol string) *LocalBook {
	return &LocalBook{
		Symbol:     symbol,
		bids:       make(map[int64]float64, 32),
		asks:       make(map[int64]float64, 32),
		midHistory: make([]midSample, 0, 128),
	}
}

func ToPxKey(px float64) int64 {
	return int64(math.Round(px * PxScale))
}

func FromPxKey(k int64) float64 {
	return float64(k) / PxScale
}

func FormatDecimal(v float64) string {
	s := strconv.FormatFloat(v, 'f', 8, 64)
	if strings.Contains(s, ".") {
		s = strings.TrimRight(s, "0")
		s = strings.TrimRight(s, ".")
	}
	if s == "-0" || s == "" {
		return "0"
	}
	return s
}

func (b *LocalBook) Reset() {
	clear(b.bids)
	clear(b.asks)
	b.Initialized = false
	b.HasNonce = false
	b.LastNonce = 0
	b.LastExTsNs = 0
	b.HasDeltaSinceSnap = false
	b.LastUpdateID = 0
	b.HasSyncedDelta = false
	b.LastRecvMs = 0
	b.midHistory = b.midHistory[:0]
}

// ApplySnapshot replaces the full order book state. If nonce is non-nil, nonce tracking is enabled.
func (b *LocalBook) ApplySnapshot(bids, asks []Level, nonce *int64, recvMs uint64) bool {
	clear(b.bids)
	clear(b.asks)
	for _, lv := range bids {
		if lv.Price > 0 && lv.Size > 0 && !math.IsNaN(lv.Price) && !math.IsNaN(lv.Size) {
			b.bids[ToPxKey(lv.Price)] = lv.Size
		}
	}
	for _, lv := range asks {
		if lv.Price > 0 && lv.Size > 0 && !math.IsNaN(lv.Price) && !math.IsNaN(lv.Size) {
			b.asks[ToPxKey(lv.Price)] = lv.Size
		}
	}
	if nonce != nil {
		b.HasNonce = true
		b.LastNonce = *nonce
	} else {
		b.HasNonce = false
		b.LastNonce = 0
	}
	b.LastRecvMs = recvMs
	b.Initialized = true
	b.recordMid(recvMs)
	return true
}

// ApplyDelta applies incremental level updates with strict begin_nonce continuity checks when nonce tracking is active.
// Returns false on nonce gap or uninitialized state, resetting the book so callers resubscribe a fresh snapshot.
func (b *LocalBook) ApplyDelta(bids, asks []Level, beginNonce, nextNonce *int64, recvMs uint64) bool {
	if !b.Initialized {
		return false
	}
	if b.HasNonce {
		if beginNonce == nil || nextNonce == nil {
			b.Reset()
			return false
		}
		if *beginNonce != b.LastNonce || *nextNonce < *beginNonce {
			b.Reset()
			return false
		}
		b.LastNonce = *nextNonce
	}
	for _, lv := range bids {
		if lv.Price <= 0 || math.IsNaN(lv.Price) || math.IsNaN(lv.Size) {
			continue
		}
		k := ToPxKey(lv.Price)
		if lv.Size <= 0 {
			delete(b.bids, k)
		} else {
			b.bids[k] = lv.Size
		}
	}
	for _, lv := range asks {
		if lv.Price <= 0 || math.IsNaN(lv.Price) || math.IsNaN(lv.Size) {
			continue
		}
		k := ToPxKey(lv.Price)
		if lv.Size <= 0 {
			delete(b.asks, k)
		} else {
			b.asks[k] = lv.Size
		}
	}
	b.LastRecvMs = recvMs
	b.recordMid(recvMs)
	return true
}

// ApplyBulkSnapshot applies BULK's 5 Hz l2Snapshot with timestamp-based ghost-level self-healing.
// BULK reuses the last-change nanosecond timestamp on snapshots (snap_ex_ns == last_delta_ex_ns),
// so any snapshot with exTsNs >= LastExTsNs after a delta MUST overwrite the local book.
func (b *LocalBook) ApplyBulkSnapshot(exTsNs uint64, bids, asks []Level, recvMs uint64) bool {
	shouldApply := !b.Initialized ||
		exTsNs > b.LastExTsNs ||
		(b.HasDeltaSinceSnap && exTsNs >= b.LastExTsNs)
	if !shouldApply {
		return false
	}
	clear(b.bids)
	clear(b.asks)
	for _, lv := range bids {
		if lv.Price > 0 && lv.Size > 0 && !math.IsNaN(lv.Price) && !math.IsNaN(lv.Size) {
			b.bids[ToPxKey(lv.Price)] = lv.Size
		}
	}
	for _, lv := range asks {
		if lv.Price > 0 && lv.Size > 0 && !math.IsNaN(lv.Price) && !math.IsNaN(lv.Size) {
			b.asks[ToPxKey(lv.Price)] = lv.Size
		}
	}
	b.LastExTsNs = exTsNs
	b.HasDeltaSinceSnap = false
	b.LastRecvMs = recvMs
	b.Initialized = true
	b.recordMid(recvMs)
	return true
}

// ApplyBulkDelta applies an incremental BULK l2Delta frame when initialized and exTsNs >= LastExTsNs.
func (b *LocalBook) ApplyBulkDelta(exTsNs uint64, bids, asks []Level, recvMs uint64) bool {
	if !b.Initialized || exTsNs < b.LastExTsNs {
		return false
	}
	for _, lv := range bids {
		if lv.Price <= 0 || math.IsNaN(lv.Price) || math.IsNaN(lv.Size) {
			continue
		}
		k := ToPxKey(lv.Price)
		if lv.Size <= 0 {
			delete(b.bids, k)
		} else {
			b.bids[k] = lv.Size
		}
	}
	for _, lv := range asks {
		if lv.Price <= 0 || math.IsNaN(lv.Price) || math.IsNaN(lv.Size) {
			continue
		}
		k := ToPxKey(lv.Price)
		if lv.Size <= 0 {
			delete(b.asks, k)
		} else {
			b.asks[k] = lv.Size
		}
	}
	if exTsNs > b.LastExTsNs {
		b.LastExTsNs = exTsNs
	}
	b.HasDeltaSinceSnap = true
	b.LastRecvMs = recvMs
	b.recordMid(recvMs)
	return true
}

// ApplyBinanceSnapshot initializes a Binance Futures L2 book from REST /fapi/v1/depth.
func (b *LocalBook) ApplyBinanceSnapshot(lastUpdateID int64, bids, asks []Level, recvMs uint64) bool {
	clear(b.bids)
	clear(b.asks)
	for _, lv := range bids {
		if lv.Price > 0 && lv.Size > 0 && !math.IsNaN(lv.Price) && !math.IsNaN(lv.Size) {
			b.bids[ToPxKey(lv.Price)] = lv.Size
		}
	}
	for _, lv := range asks {
		if lv.Price > 0 && lv.Size > 0 && !math.IsNaN(lv.Price) && !math.IsNaN(lv.Size) {
			b.asks[ToPxKey(lv.Price)] = lv.Size
		}
	}
	b.LastUpdateID = lastUpdateID
	b.HasSyncedDelta = false
	b.LastRecvMs = recvMs
	b.Initialized = true
	b.recordMid(recvMs)
	return true
}

// ApplyBinanceDelta applies a Binance Futures depthUpdate event (U=firstU, u=finalU, pu=prevU).
// Returns (applied, gap). On gap==true, the book is reset so the caller fetches a fresh REST snapshot.
func (b *LocalBook) ApplyBinanceDelta(firstU, finalU, prevU int64, bids, asks []Level, recvMs uint64) (applied bool, gap bool) {
	if !b.Initialized {
		return false, false
	}
	if finalU < b.LastUpdateID {
		return false, false
	}
	if !b.HasSyncedDelta {
		// First bridged event after snapshot: U <= lastUpdateId && u >= lastUpdateId (Futures)
		// or U <= lastUpdateId+1 && u >= lastUpdateId+1 (Spot/Futures overlap).
		if finalU <= b.LastUpdateID {
			return false, false
		}
		if firstU > b.LastUpdateID+1 {
			b.Reset()
			return false, true
		}
		b.HasSyncedDelta = true
	} else {
		if prevU > 0 && prevU != b.LastUpdateID {
			b.Reset()
			return false, true
		}
		if prevU == 0 && firstU > b.LastUpdateID+1 {
			b.Reset()
			return false, true
		}
	}
	for _, lv := range bids {
		if lv.Price <= 0 || math.IsNaN(lv.Price) || math.IsNaN(lv.Size) {
			continue
		}
		k := ToPxKey(lv.Price)
		if lv.Size <= 0 {
			delete(b.bids, k)
		} else {
			b.bids[k] = lv.Size
		}
	}
	for _, lv := range asks {
		if lv.Price <= 0 || math.IsNaN(lv.Price) || math.IsNaN(lv.Size) {
			continue
		}
		k := ToPxKey(lv.Price)
		if lv.Size <= 0 {
			delete(b.asks, k)
		} else {
			b.asks[k] = lv.Size
		}
	}
	b.LastUpdateID = finalU
	b.LastRecvMs = recvMs
	b.recordMid(recvMs)
	return true, false
}

// BestBid returns the highest bid (price, size) and true if available.
func (b *LocalBook) BestBid() (float64, float64, bool) {
	if !b.Initialized || len(b.bids) == 0 {
		return 0, 0, false
	}
	var bestK int64 = math.MinInt64
	var bestSz float64
	for k, sz := range b.bids {
		if k > bestK {
			bestK = k
			bestSz = sz
		}
	}
	if bestK == math.MinInt64 {
		return 0, 0, false
	}
	return FromPxKey(bestK), bestSz, true
}

// BestAsk returns the lowest ask (price, size) and true if available.
func (b *LocalBook) BestAsk() (float64, float64, bool) {
	if !b.Initialized || len(b.asks) == 0 {
		return 0, 0, false
	}
	var bestK int64 = math.MaxInt64
	var bestSz float64
	for k, sz := range b.asks {
		if k < bestK {
			bestK = k
			bestSz = sz
		}
	}
	if bestK == math.MaxInt64 {
		return 0, 0, false
	}
	return FromPxKey(bestK), bestSz, true
}

// TopOfBook returns best bid, bid size, best ask, ask size, mid, spread_bps.
// Returns ok=false if empty or crossed (best_bid >= best_ask).
func (b *LocalBook) TopOfBook() (bb, bbSz, ba, baSz, mid, spreadBps float64, ok bool) {
	bb, bbSz, okB := b.BestBid()
	ba, baSz, okA := b.BestAsk()
	if !okB || !okA || bb <= 0 || ba <= bb {
		return 0, 0, 0, 0, 0, 0, false
	}
	mid = 0.5 * (bb + ba)
	spreadBps = ((ba - bb) / mid) * 10_000.0
	return bb, bbSz, ba, baSz, mid, spreadBps, true
}

// TopLevels returns up to n sorted bid levels (descending) and ask levels (ascending) formatted as string pairs.
func (b *LocalBook) TopLevels(n int) ([][2]string, [][2]string) {
	if n <= 0 || !b.Initialized {
		return nil, nil
	}
	bidKeys := make([]int64, 0, len(b.bids))
	for k := range b.bids {
		bidKeys = append(bidKeys, k)
	}
	sort.Slice(bidKeys, func(i, j int) bool { return bidKeys[i] > bidKeys[j] })
	if len(bidKeys) > n {
		bidKeys = bidKeys[:n]
	}
	bidsOut := make([][2]string, len(bidKeys))
	for i, k := range bidKeys {
		bidsOut[i] = [2]string{FormatDecimal(FromPxKey(k)), FormatDecimal(b.bids[k])}
	}

	askKeys := make([]int64, 0, len(b.asks))
	for k := range b.asks {
		askKeys = append(askKeys, k)
	}
	sort.Slice(askKeys, func(i, j int) bool { return askKeys[i] < askKeys[j] })
	if len(askKeys) > n {
		askKeys = askKeys[:n]
	}
	asksOut := make([][2]string, len(askKeys))
	for i, k := range askKeys {
		asksOut[i] = [2]string{FormatDecimal(FromPxKey(k)), FormatDecimal(b.asks[k])}
	}
	return bidsOut, asksOut
}

func (b *LocalBook) recordMid(recvMs uint64) {
	bb, _, ba, _, mid, _, ok := b.TopOfBook()
	if !ok {
		return
	}
	b.midHistory = append(b.midHistory, midSample{
		tsMs:   recvMs,
		mid:    mid,
		spread: ba - bb,
	})
	drop := 0
	for len(b.midHistory)-drop > 2 {
		next := b.midHistory[drop+1]
		if recvMs >= next.tsMs && recvMs-next.tsMs > MidHistoryMaxAgeMs {
			drop++
		} else {
			break
		}
	}
	if drop > 0 {
		b.midHistory = append(b.midHistory[:0], b.midHistory[drop:]...)
	}
}

// FastAnchorRet150Bps matches qfex-rwa-mm's LighterLocalBook::to_signal 150ms return calculation.
func (b *LocalBook) FastAnchorRet150Bps(nowMs uint64) float64 {
	_, _, _, _, mid, _, ok := b.TopOfBook()
	if !ok || b.LastRecvMs == 0 {
		return 0
	}
	if nowMs >= b.LastRecvMs && nowMs-b.LastRecvMs > Ret150WindowMs {
		return 0
	}
	var targetTs uint64
	if nowMs > Ret150WindowMs {
		targetTs = nowMs - Ret150WindowMs
	}
	var refMid float64
	hasRef := false
	for i := len(b.midHistory) - 1; i >= 0; i-- {
		s := b.midHistory[i]
		if s.tsMs <= targetTs {
			refMid = s.mid
			hasRef = true
			break
		}
		var dt uint64
		if nowMs >= s.tsMs {
			dt = nowMs - s.tsMs
		}
		if dt >= RetMinWarmupMs && dt <= RetMaxLookbackMs {
			refMid = s.mid
			hasRef = true
		}
	}
	if !hasRef || refMid <= 0 {
		return 0
	}
	return ((mid - refMid) / refMid) * 10_000.0
}

// CausalReturnBps returns the lookback return in bps over horizonMs at timestamp nowMs.
func (b *LocalBook) CausalReturnBps(nowMs, horizonMs uint64) (float64, bool) {
	at := func(t uint64) (float64, bool) {
		for i := len(b.midHistory) - 1; i >= 0; i-- {
			s := b.midHistory[i]
			if s.tsMs <= t {
				if t-s.tsMs <= RetMaxLookbackMs && s.mid > 0 {
					return s.mid, true
				}
				return 0, false
			}
		}
		return 0, false
	}
	cur, okCur := at(nowMs)
	if !okCur {
		return 0, false
	}
	var prevTs uint64
	if nowMs > horizonMs {
		prevTs = nowMs - horizonMs
	}
	prev, okPrev := at(prevTs)
	if !okPrev || prev <= 0 {
		return 0, false
	}
	return ((cur - prev) / prev) * 10_000.0, true
}

// Store provides thread-safe access to a map of LocalBooks by symbol.
type Store struct {
	mu    sync.RWMutex
	books map[string]*LocalBook
}

func NewStore(symbols []string) *Store {
	m := make(map[string]*LocalBook, len(symbols))
	for _, s := range symbols {
		m[s] = NewLocalBook(s)
	}
	return &Store{books: m}
}

func (s *Store) WithBook(symbol string, fn func(*LocalBook)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.books[symbol]
	if !ok {
		b = NewLocalBook(symbol)
		s.books[symbol] = b
	}
	fn(b)
}

func (s *Store) ResetAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, b := range s.books {
		b.Reset()
	}
}

func (s *Store) ResetSymbol(symbol string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if b, ok := s.books[symbol]; ok {
		b.Reset()
	}
}

type StaleChannel struct {
	MarketID uint64
	Symbol   string
	Reason   string
}

// StaleOrUninitialized checks for channels that never received a snapshot or went silent.
func (s *Store) StaleOrUninitialized(idToSymbol map[uint64]string, nowMs, connectedMs, uninitGraceMs, silentMs uint64) []StaleChannel {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []StaleChannel
	for mid, sym := range idToSymbol {
		b, ok := s.books[sym]
		if ok && b.Initialized {
			if nowMs >= b.LastRecvMs && nowMs-b.LastRecvMs >= silentMs {
				out = append(out, StaleChannel{MarketID: mid, Symbol: sym, Reason: "SILENT_CHANNEL"})
			}
		} else {
			if nowMs >= connectedMs && nowMs-connectedMs >= uninitGraceMs {
				out = append(out, StaleChannel{MarketID: mid, Symbol: sym, Reason: "UNINITIALIZED_SUBSCRIPTION"})
			}
		}
	}
	return out
}

// DebugSummary returns a compact status string for logging.
func (s *Store) DebugSummary() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	parts := make([]string, 0, len(s.books))
	for sym, b := range s.books {
		if bb, _, ba, _, _, sp, ok := b.TopOfBook(); ok {
			parts = append(parts, fmt.Sprintf("%s=%.4f/%.4f(%.2fbp)", sym, bb, ba, sp))
		} else {
			parts = append(parts, fmt.Sprintf("%s=EMPTY", sym))
		}
	}
	sort.Strings(parts)
	return strings.Join(parts, " ")
}

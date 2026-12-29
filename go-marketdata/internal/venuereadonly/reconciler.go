package venuereadonly

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sync"

	"github.com/lavinzco/fhft/go-marketdata/internal/accountstream"
)

// PrivateStreamReconciler connects a single venue's private WS stream with automatic
// REST snapshot + paginated fills reconciliation on initial boot and after every WS
// disconnect, guaranteeing zero missed fills and zero duplicate fill records.
type PrivateStreamReconciler struct {
	client VenueReadOnlyClient

	mu                 sync.Mutex
	lastSnapshot       *AccountSnapshot
	ordersByCID        map[string]OrderReport
	fills              []FillRecord
	fillIdx            map[string]int
	lastCursor         *string
	fillsVerifiedTsMs  int64
	lastSeq            uint64
	reconnectBackfills int
	duplicateFills     int
	wsEventsApplied    int
}

func NewPrivateStreamReconciler(client VenueReadOnlyClient) *PrivateStreamReconciler {
	return &PrivateStreamReconciler{
		client:      client,
		ordersByCID: make(map[string]OrderReport),
		fillIdx:     make(map[string]int),
	}
}

// ReconcileREST performs a full REST snapshot + paginated fills pull from the last
// confirmed cursor, advancing fillsVerifiedTsMs monotonically and merging deduplicated fills.
func (r *PrivateStreamReconciler) ReconcileREST(ctx context.Context, sinceMs int64, limit int, maxPages int) (*AccountCapture, error) {
	snap, err := r.client.FetchAccountSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	after := r.lastCursor
	r.mu.Unlock()

	paged, err := r.client.FetchFillsPaginated(ctx, after, sinceMs, limit, maxPages)
	if err != nil {
		return nil, err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.lastSnapshot = snap
	for _, f := range paged.Fills {
		isDup, err := mergeDedupFill(&r.fills, r.fillIdx, f)
		if err != nil {
			return nil, err
		}
		if isDup {
			r.duplicateFills++
		}
	}
	r.lastCursor = strPtr(paged.FinalCursor)
	if paged.FillsVerifiedTsMs > r.fillsVerifiedTsMs {
		r.fillsVerifiedTsMs = paged.FillsVerifiedTsMs
	}
	if snap.TsMs > r.fillsVerifiedTsMs {
		r.fillsVerifiedTsMs = snap.TsMs
	}

	reports := make([]OrderReport, 0, len(r.ordersByCID))
	for _, rep := range r.ordersByCID {
		reports = append(reports, rep)
	}
	return &AccountCapture{
		Snapshot: *snap,
		Reports:  reports,
		Funding:  []FundingSettlement{},
		Pages:    paged.Pages,
	}, nil
}

// RunSessionWithReconnectBackfill runs one private WS session until stream disconnect or ctx cancel.
// Whenever the WS stream drops (and ctx is not cancelled), it immediately runs ReconcileREST
// to catch any orders/fills that occurred during the disconnect window!
func (r *PrivateStreamReconciler) RunSessionWithReconnectBackfill(
	ctx context.Context,
	sinceMs int64,
	limit int,
	maxPages int,
	maxSessions int,
) error {
	if maxSessions <= 0 {
		maxSessions = 2
	}
	for attempt := 0; attempt < maxSessions; attempt++ {
		if ctx.Err() != nil {
			return nil
		}
		// Ensure fresh REST baseline on first session or after any disconnect.
		if _, err := r.ReconcileREST(ctx, sinceMs, limit, maxPages); err != nil {
			return err
		}
		if attempt > 0 {
			r.mu.Lock()
			r.reconnectBackfills++
			r.mu.Unlock()
		}

		wsErr := r.client.StreamPrivate(ctx, func(ev PrivateEvent) error {
			return r.applyPrivateEvent(ev)
		})
		if ctx.Err() != nil {
			return nil
		}
		// Stream dropped before ctx cancellation: immediately backfill via REST on next loop
		// (or right now if this was the last allowed session).
		if attempt+1 == maxSessions {
			if _, err := r.ReconcileREST(ctx, sinceMs, limit, maxPages); err != nil {
				return fmt.Errorf("ws dropped (%v) and final REST backfill failed: %w", wsErr, err)
			}
			r.mu.Lock()
			r.reconnectBackfills++
			r.mu.Unlock()
			return nil
		}
	}
	return nil
}

func (r *PrivateStreamReconciler) applyPrivateEvent(ev PrivateEvent) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if ev.Venue != r.client.Venue() {
		return fmt.Errorf("%w: event venue=%q expected=%q", ErrMalformedPayload, ev.Venue, r.client.Venue())
	}
	if ev.RawAccount != "" && ev.RawAccount != r.client.AccountID() {
		return fmt.Errorf("%w: event account=%q expected=%q", ErrCrossAccount, ev.RawAccount, r.client.AccountID())
	}
	if ev.Seq > 0 && ev.Seq < r.lastSeq {
		return fmt.Errorf("%w: private ws seq regression got=%d prev=%d", ErrMalformedPayload, ev.Seq, r.lastSeq)
	}
	if ev.Seq > r.lastSeq {
		r.lastSeq = ev.Seq
	}
	switch ev.Kind {
	case "snapshot":
		if ev.Snapshot != nil {
			r.lastSnapshot = ev.Snapshot
		}
	case "order":
		if ev.Order != nil {
			r.ordersByCID[ev.Order.ClientOrderID] = *ev.Order
		}
	case "fill":
		if ev.Fill != nil {
			isDup, err := mergeDedupFill(&r.fills, r.fillIdx, *ev.Fill)
			if err != nil {
				return err
			}
			if isDup {
				r.duplicateFills++
			}
			if ev.Fill.SettleTsMs > r.fillsVerifiedTsMs {
				r.fillsVerifiedTsMs = ev.Fill.SettleTsMs
			}
		}
	}
	r.wsEventsApplied++
	return nil
}

// ReconcilerStats summarizes observed state for verification and telemetry.
type ReconcilerStats struct {
	Snapshot              *AccountSnapshot
	Fills                 []FillRecord
	Orders                map[string]OrderReport
	LastCursor            string
	FillsVerifiedTsMs     int64
	IncludedSameMsFillIDs []string
	ReconnectBackfills    int
	DuplicateFillsMerged  int
	WSEventsApplied       int
}

func (r *PrivateStreamReconciler) Stats() ReconcilerStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	fillsCopy := append([]FillRecord(nil), r.fills...)
	ordersCopy := make(map[string]OrderReport, len(r.ordersByCID))
	for k, v := range r.ordersByCID {
		ordersCopy[k] = v
	}
	cursor := ""
	if r.lastCursor != nil {
		cursor = *r.lastCursor
	}
	return ReconcilerStats{
		Snapshot:              r.lastSnapshot,
		Fills:                 fillsCopy,
		Orders:                ordersCopy,
		LastCursor:            cursor,
		FillsVerifiedTsMs:     r.fillsVerifiedTsMs,
		IncludedSameMsFillIDs: computeSameMsFillBoundary(fillsCopy, r.fillsVerifiedTsMs),
		ReconnectBackfills:    r.reconnectBackfills,
		DuplicateFillsMerged:  r.duplicateFills,
		WSEventsApplied:       r.wsEventsApplied,
	}
}

// EmitFourVenueAccountStreamBatch collects one complete read-only capture from all four
// enabled venues in canonical order [bulk, lighter, entropy_hl, ondo] and frames them
// through accountstream.Session into an atomic NDJSON batch ready for Rust venue_bridge.
func EmitFourVenueAccountStreamBatch(
	ctx context.Context,
	clients [4]VenueReadOnlyClient,
	cursors [4]*string,
	sinceMs int64,
	limit int,
	maxPages int,
	epoch uint64,
	w io.Writer,
) ([4]*PaginatedFillsResult, error) {
	expectedOrder := [4]string{VenueBulk, VenueLighter, VenueEntropyHL, VenueOndo}
	var rawLines bytes.Buffer
	var results [4]*PaginatedFillsResult

	for i, cli := range clients {
		if cli == nil || cli.Venue() != expectedOrder[i] {
			return results, fmt.Errorf("%w: venue slot %d expected %s", ErrMalformedPayload, i, expectedOrder[i])
		}
		snap, err := cli.FetchAccountSnapshot(ctx)
		if err != nil {
			return results, fmt.Errorf("venue %s snapshot: %w", expectedOrder[i], err)
		}
		paged, err := cli.FetchFillsPaginated(ctx, cursors[i], sinceMs, limit, maxPages)
		if err != nil {
			return results, fmt.Errorf("venue %s fills: %w", expectedOrder[i], err)
		}
		results[i] = paged
		capture := AccountCapture{
			Snapshot: *snap,
			Reports:  []OrderReport{},
			Funding:  []FundingSettlement{},
			Pages:    paged.Pages,
		}
		line, err := json.Marshal(capture)
		if err != nil {
			return results, err
		}
		rawLines.Write(line)
		rawLines.WriteByte('\n')
	}

	if err := accountstream.Session(&rawLines, w, epoch); err != nil {
		return results, fmt.Errorf("accountstream.Session: %w", err)
	}
	return results, nil
}

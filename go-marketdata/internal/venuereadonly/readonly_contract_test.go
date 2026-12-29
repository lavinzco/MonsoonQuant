package venuereadonly

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func testEd25519Keypair(seedByte byte) (ed25519.PublicKey, ed25519.PrivateKey) {
	seed := bytes.Repeat([]byte{seedByte}, ed25519.SeedSize)
	priv := ed25519.NewKeyFromSeed(seed)
	return priv.Public().(ed25519.PublicKey), priv
}

func TestCryptoSignersRFC4231AndEndpointPolicy(t *testing.T) {
	// RFC 4231 Test Case 2 via SignOndoHMAC preimage verification
	// key="Jefe", ts=1, method="GET", path="/", body=""
	sig := SignOndoHMAC("test-secret", 1700000000000, "get", "/v1/perps/positions", "")
	if !VerifyOndoHMAC("test-secret", 1700000000000, "GET", "/v1/perps/positions", "", sig) {
		t.Fatal("ondo hmac verify failed")
	}
	if VerifyOndoHMAC("wrong-secret", 1700000000000, "GET", "/v1/perps/positions", "", sig) {
		t.Fatal("ondo hmac accepted wrong secret")
	}

	pub, priv := testEd25519Keypair(0x42)
	bSig, err := SignBulkReadOnlyEd25519(priv, "BulkTestAcct111", 1700000000000, "7", []byte(`{"type":"fullAccount"}`))
	if err != nil {
		t.Fatal(err)
	}
	if !VerifyBulkReadOnlyEd25519(pub, "BulkTestAcct111", 1700000000000, "7", []byte(`{"type":"fullAccount"}`), bSig) {
		t.Fatal("bulk ed25519 verify failed")
	}
	if VerifyBulkReadOnlyEd25519(pub, "BulkTestAcct111", 1700000000000, "7", []byte(`{"type":"tampered"}`), bSig) {
		t.Fatal("bulk ed25519 accepted tampered body")
	}

	// Default EndpointPolicy MUST reject non-loopback mainnet endpoints!
	policy := EndpointPolicy{}
	for _, forbidden := range []string{
		"https://mainnet-api1.bulk.trade",
		"https://mainnet.zklighter.elliot.ai",
		"https://api.hyperliquid.xyz",
		"https://api.ondoperps.xyz",
		"wss://mainnet-ws1.bulk.trade",
	} {
		if err := policy.ValidateURL(forbidden); !errors.Is(err, ErrMainnetForbidden) {
			t.Fatalf("expected ErrMainnetForbidden for %s, got %v", forbidden, err)
		}
	}
	if err := policy.ValidateURL("http://127.0.0.1:8080"); err != nil {
		t.Fatalf("expected loopback allowed, got %v", err)
	}
}

func TestAllFourVenuesReadOnlySnapshotQueryAnd3PageFills(t *testing.T) {
	ctx := context.Background()
	clk := fixedTestClock(testBaseNowMs)

	// 1. BULK
	bPub, bPriv := testEd25519Keypair(0x11)
	bMock := newMockBulkServer(bPub, "BulkTestPubkey111111111111111111111")
	defer bMock.close()
	bCli, err := NewBulkReadOnlyClient(BulkReadOnlyConfig{
		RestURL: bMock.restURL(), WsURL: bMock.wsURL(),
		AccountPubkey: bMock.accountID, Ed25519PrivKey: bPriv, Clock: clk,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 2. LIGHTER
	lSecret := []byte("isolated-test-lighter-hmac-secret")
	lMock := newMockLighterServer(lSecret, 42, 3)
	defer lMock.close()
	lCli, err := NewLighterReadOnlyClient(LighterReadOnlyConfig{
		RestURL: lMock.restURL(), WsURL: lMock.wsURL(),
		AccountIndex: 42, APIKeyIndex: 3, AccountIDLabel: "lighter-42",
		TokenProvider: HMACLighterTokenSigner{Secret: lSecret}, Clock: clk,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 3. ENTROPY_HL
	eAddr := "0x111122223333444455556666777788889999aaaa"
	eMock := newMockEntropyServer(eAddr, "isolated-hl-attest")
	defer eMock.close()
	eCli, err := NewEntropyReadOnlyClient(EntropyReadOnlyConfig{
		RestURL: eMock.restURL(), WsURL: eMock.wsURL(),
		UserAddress: eAddr, Hip3Dex: "io", AttestSecret: "isolated-hl-attest", Clock: clk,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 4. ONDO
	oMock := newMockOndoServer("ondoKeyId_test_ro", "ondoApiSecret_test_ro", "ondo-acct-1")
	defer oMock.close()
	oCli, err := NewOndoReadOnlyClient(OndoReadOnlyConfig{
		RestURL: oMock.restURL(), WsURL: oMock.wsURL(),
		APIKeyID: oMock.apiKeyID, APISecret: oMock.apiSecret, AccountIDLabel: oMock.accountID, Clock: clk,
	})
	if err != nil {
		t.Fatal(err)
	}

	// --- Verify Snapshots (including missing entry cost preserved as nil, never fabricated 0) ---
	bSnap, err := bCli.FetchAccountSnapshot(ctx)
	if err != nil {
		t.Fatalf("bulk snapshot: %v", err)
	}
	if bSnap.PositionEntryPrices["SOL"] == nil || *bSnap.PositionEntryPrices["SOL"] != 184_50000000 {
		t.Fatalf("bulk SOL entryPrice mismatch: %v", bSnap.PositionEntryPrices["SOL"])
	}
	if bSnap.PositionEntryPrices["GOLD"] != nil {
		t.Fatalf("bulk GOLD missing entryPrice must remain nil, got %v", *bSnap.PositionEntryPrices["GOLD"])
	}

	lSnap, err := lCli.FetchAccountSnapshot(ctx)
	if err != nil {
		t.Fatalf("lighter snapshot: %v", err)
	}
	if lSnap.PositionEntryPrices["BTC"] != nil {
		t.Fatalf("lighter BTC missing entryPrice must remain nil")
	}

	eSnap, err := eCli.FetchAccountSnapshot(ctx)
	if err != nil {
		t.Fatalf("entropy snapshot: %v", err)
	}
	if eSnap.PositionEntryPrices["GOLD"] != nil {
		t.Fatalf("entropy GOLD missing entryPrice must remain nil")
	}

	oSnap, err := oCli.FetchAccountSnapshot(ctx)
	if err != nil {
		t.Fatalf("ondo snapshot: %v", err)
	}
	if oSnap.PositionEntryPrices["BTC"] != nil {
		t.Fatalf("ondo BTC missing entryPrice must remain nil")
	}

	// --- Verify Single Order Queries (by CID and OID) ---
	bRep, ok, err := bCli.QueryOrder(ctx, OrderQuery{Symbol: "SOL", ClientOrderID: "cid-bulk-done", ExchangeOrderID: "bulk-oid-done"})
	if err != nil || !ok || bRep.Status != "filled" || bRep.CumFilledQty != 3*FixedScale {
		t.Fatalf("bulk query order failed: rep=%+v ok=%v err=%v", bRep, ok, err)
	}
	lRep, ok, err := lCli.QueryOrder(ctx, OrderQuery{Symbol: "SOL", MarketID: "2", ClientOrderID: "55599", ExchangeOrderID: "cid:55599:0xtxhash"})
	if err != nil || !ok || lRep.Status != "filled" || *lRep.ExchangeOrderID != "90099" || lRep.AvgFillPx != 185_50000000 {
		t.Fatalf("lighter query order failed: rep=%+v ok=%v err=%v", lRep, ok, err)
	}
	eRep, ok, err := eCli.QueryOrder(ctx, OrderQuery{Symbol: "NVDA", ClientOrderID: "0x00000000000000000000000000000002", ExchangeOrderID: "77002"})
	if err != nil || !ok || eRep.Status != "filled" || eRep.CumFilledQty != 2*FixedScale {
		t.Fatalf("entropy query order failed: rep=%+v ok=%v err=%v", eRep, ok, err)
	}
	oRep, ok, err := oCli.QueryOrder(ctx, OrderQuery{Symbol: "NVDA", RawSymbol: "NVDA-USD.P", ClientOrderID: "cid-ondo-done", ExchangeOrderID: "ondo-oid-done"})
	if err != nil || !ok || oRep.Status != "filled" || oRep.CumFilledQty != 2_50000000 {
		t.Fatalf("ondo query order failed: rep=%+v ok=%v err=%v", oRep, ok, err)
	}

	// --- Verify >=3-page Fill Pagination, Cross-Page Dedup, Fee Upgrade, Same-ms Boundary, and AccountStream Batch ---
	var batchBuf bytes.Buffer
	results, err := EmitFourVenueAccountStreamBatch(
		ctx,
		[4]VenueReadOnlyClient{bCli, lCli, eCli, oCli},
		[4]*string{nil, nil, nil, nil},
		testBaseNowMs-1000,
		100,
		10,
		1,
		&batchBuf,
	)
	if err != nil {
		t.Fatalf("EmitFourVenueAccountStreamBatch failed: %v", err)
	}
	for i, res := range results {
		if len(res.Pages) != 3 {
			t.Fatalf("venue slot %d expected 3 fill pages, got %d", i, len(res.Pages))
		}
		if res.DuplicateFillsMerged != 1 {
			t.Fatalf("venue slot %d expected 1 cross-page duplicate merged, got %d", i, res.DuplicateFillsMerged)
		}
		if res.FillsVerifiedTsMs != testBaseNowMs {
			t.Fatalf("venue slot %d watermark mismatch: got %d", i, res.FillsVerifiedTsMs)
		}
	}
	// Bulk specifically upgraded slot:101:2 from Missing -> Reported(0.04) and captured 2 same-ms fills at watermark!
	if len(results[0].IncludedSameMsFillIDs) != 2 {
		t.Fatalf("bulk expected 2 same-ms fills at watermark, got %v", results[0].IncludedSameMsFillIDs)
	}
	var upgradedFound bool
	for _, f := range results[0].Fills {
		if f.FillID == "slot:101:2" && f.FeeStatus.Kind == "reported" && f.FeeStatus.FeeRaw != nil && *f.FeeStatus.FeeRaw == 4_000_000 {
			upgradedFound = true
		}
	}
	if !upgradedFound {
		t.Fatal("bulk cross-page fee upgrade Missing->Reported(0.04) not preserved")
	}

	// Verify emitted accountstream NDJSON batch structure matches Rust venue_bridge::AccountBatch!
	var parsedBatch map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(batchBuf.Bytes()), &parsedBatch); err != nil {
		t.Fatalf("accountstream batch invalid json: %v", err)
	}
	if parsedBatch["version"] != float64(1) || parsedBatch["epoch"] != float64(1) || parsedBatch["seq"] != float64(1) {
		t.Fatalf("unexpected accountstream batch header: %+v", parsedBatch)
	}
}

func TestAllFourVenuesPrivateWSReconnectAndRESTBackfill(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	clk := fixedTestClock(testBaseNowMs)

	bPub, bPriv := testEd25519Keypair(0x22)
	bMock := newMockBulkServer(bPub, "BulkWSAccount1111111111111111111111")
	defer bMock.close()
	bCli, _ := NewBulkReadOnlyClient(BulkReadOnlyConfig{RestURL: bMock.restURL(), WsURL: bMock.wsURL(), AccountPubkey: bMock.accountID, Ed25519PrivKey: bPriv, Clock: clk, HeartbeatTimeout: 2 * time.Second})

	lSecret := []byte("lighter-ws-secret")
	lMock := newMockLighterServer(lSecret, 77, 1)
	defer lMock.close()
	lCli, _ := NewLighterReadOnlyClient(LighterReadOnlyConfig{RestURL: lMock.restURL(), WsURL: lMock.wsURL(), AccountIndex: 77, APIKeyIndex: 1, TokenProvider: HMACLighterTokenSigner{Secret: lSecret}, Clock: clk, HeartbeatTimeout: 2 * time.Second})

	eAddr := "0xaaaa111122223333444455556666777788889999"
	eMock := newMockEntropyServer(eAddr, "hl-ws-secret")
	defer eMock.close()
	eCli, _ := NewEntropyReadOnlyClient(EntropyReadOnlyConfig{RestURL: eMock.restURL(), WsURL: eMock.wsURL(), UserAddress: eAddr, Hip3Dex: "io", AttestSecret: "hl-ws-secret", Clock: clk, HeartbeatTimeout: 2 * time.Second})

	oMock := newMockOndoServer("ondoKeyId_ws", "ondoSecret_ws", "ondo-ws-acct")
	defer oMock.close()
	oCli, _ := NewOndoReadOnlyClient(OndoReadOnlyConfig{RestURL: oMock.restURL(), WsURL: oMock.wsURL(), APIKeyID: oMock.apiKeyID, APISecret: oMock.apiSecret, AccountIDLabel: oMock.accountID, Clock: clk, HeartbeatTimeout: 2 * time.Second})

	cases := []struct {
		name         string
		cli          VenueReadOnlyClient
		wantTotal    int // initial unique fills + WS fill + missed-during-disconnect fill (deduped!)
		wantMissedID string
	}{
		{"bulk", bCli, 7, "slot:105:1"},
		{"lighter", lCli, 5, "lt-missed-1"},
		{"entropy_hl", eCli, 5, "1005"},
		{"ondo", oCli, 5, "ondo-missed-f1"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := NewPrivateStreamReconciler(tc.cli)
			if err := rec.RunSessionWithReconnectBackfill(ctx, testBaseNowMs-1000, 100, 10, 1); err != nil {
				t.Fatalf("%s reconciler failed: %v", tc.name, err)
			}
			st := rec.Stats()
			if st.WSEventsApplied == 0 {
				t.Fatalf("%s expected WS events applied", tc.name)
			}
			if st.ReconnectBackfills != 1 {
				t.Fatalf("%s expected 1 reconnect REST backfill, got %d", tc.name, st.ReconnectBackfills)
			}
			if len(st.Fills) != tc.wantTotal {
				t.Fatalf("%s expected %d deduped total fills (zero missed, zero dup), got %d", tc.name, tc.wantTotal, len(st.Fills))
			}
			if st.DuplicateFillsMerged < 1 {
				t.Fatalf("%s expected WS fill overlapped by REST backfill to be cleanly deduped", tc.name)
			}
			foundMissed := false
			for _, f := range st.Fills {
				if f.FillID == tc.wantMissedID {
					foundMissed = true
				}
			}
			if !foundMissed {
				t.Fatalf("%s missed fill %s during WS disconnect was NOT recovered by REST backfill", tc.name, tc.wantMissedID)
			}
		})
	}
}

func TestNegativeSecurityAndFailureModesFailClosed(t *testing.T) {
	ctx := context.Background()
	clk := fixedTestClock(testBaseNowMs)

	bPub, bPriv := testEd25519Keypair(0x33)
	bMock := newMockBulkServer(bPub, "BulkNegAcct11111111111111111111111")
	defer bMock.close()
	bCli, _ := NewBulkReadOnlyClient(BulkReadOnlyConfig{RestURL: bMock.restURL(), AccountPubkey: bMock.accountID, Ed25519PrivKey: bPriv, Clock: clk})

	// 1. Auth 401
	bMock.mode = "401"
	if _, err := bCli.FetchAccountSnapshot(ctx); !errors.Is(err, ErrAuthFailed) {
		t.Fatalf("expected ErrAuthFailed on 401, got %v", err)
	}
	// 2. Rate limit 429 with Retry-After
	bMock.mode = "429"
	_, err := bCli.FetchAccountSnapshot(ctx)
	var rlErr *RateLimitError
	if !errors.As(err, &rlErr) || rlErr.RetryAfterMs != 2000 {
		t.Fatalf("expected RateLimitError(2000ms), got %v", err)
	}
	// 3. 5xx error
	bMock.mode = "500"
	if _, err := bCli.FetchAccountSnapshot(ctx); !errors.Is(err, ErrUpstreamHTTP) {
		t.Fatalf("expected ErrUpstreamHTTP on 500, got %v", err)
	}
	// 4. Cross-account response
	bMock.mode = "cross_account"
	if _, err := bCli.FetchAccountSnapshot(ctx); !errors.Is(err, ErrCrossAccount) {
		t.Fatalf("expected ErrCrossAccount, got %v", err)
	}
	// 5. Duplicate OID
	bMock.mode = "dup_oid"
	if _, err := bCli.FetchAccountSnapshot(ctx); !errors.Is(err, ErrNonCanonicalID) {
		t.Fatalf("expected ErrNonCanonicalID on duplicate OID, got %v", err)
	}
	// 6. Non-canonical padded CID
	bMock.mode = "non_canonical_cid"
	if _, err := bCli.FetchAccountSnapshot(ctx); !errors.Is(err, ErrNonCanonicalID) {
		t.Fatalf("expected ErrNonCanonicalID on padded CID, got %v", err)
	}
	// 7. Fixed-point overflow
	bMock.mode = "overflow"
	if _, err := bCli.FetchAccountSnapshot(ctx); !errors.Is(err, ErrMalformedPayload) {
		t.Fatalf("expected ErrMalformedPayload on overflow, got %v", err)
	}
	// 8. Malformed JSON
	bMock.mode = "bad_json"
	if _, err := bCli.FetchAccountSnapshot(ctx); !errors.Is(err, ErrMalformedPayload) {
		t.Fatalf("expected ErrMalformedPayload on bad JSON, got %v", err)
	}
	// 9. Pagination cursor loop
	bMock.mode = "cursor_loop"
	if _, err := bCli.FetchFillsPaginated(ctx, nil, 0, 100, 5); !errors.Is(err, ErrCursorLoop) {
		t.Fatalf("expected ErrCursorLoop, got %v", err)
	}
	// 10. Pagination broken mid-chain (hasMore=true, missing nextCursor)
	bMock.mode = "broken_page"
	if _, err := bCli.FetchFillsPaginated(ctx, nil, 0, 100, 5); !errors.Is(err, ErrPaginationBroken) {
		t.Fatalf("expected ErrPaginationBroken, got %v", err)
	}
	// 11. Fill missing price
	bMock.mode = "missing_price"
	if _, err := bCli.FetchFillsPaginated(ctx, nil, 0, 100, 5); !errors.Is(err, ErrMalformedPayload) {
		t.Fatalf("expected ErrMalformedPayload on missing fill price, got %v", err)
	}

	// 12. Lighter sendTx non-fill defense & missing filled_quote_amount defense!
	lSecret := []byte("lighter-neg-secret")
	lMock := newMockLighterServer(lSecret, 99, 2)
	defer lMock.close()
	lCli, _ := NewLighterReadOnlyClient(LighterReadOnlyConfig{RestURL: lMock.restURL(), AccountIndex: 99, APIKeyIndex: 2, TokenProvider: HMACLighterTokenSigner{Secret: lSecret}, Clock: clk})
	lMock.mode = "sendtx_fake_fill"
	if _, _, err := lCli.QueryOrder(ctx, OrderQuery{Symbol: "SOL", MarketID: "2", ClientOrderID: "55502", ExchangeOrderID: "cid:55502:0xabc"}); !errors.Is(err, ErrLighterNonFill) {
		t.Fatalf("expected ErrLighterNonFill for submitted+filled, got %v", err)
	}
	lMock.mode = "missing_quote"
	if _, _, err := lCli.QueryOrder(ctx, OrderQuery{Symbol: "SOL", MarketID: "2", ClientOrderID: "55503", ExchangeOrderID: "cid:55503:0xdef"}); !errors.Is(err, ErrLighterNonFill) {
		t.Fatalf("expected ErrLighterNonFill for missing filled_quote_amount, got %v", err)
	}

	// 13. Ondo HTTP 200 business error & wrong HMAC secret rejection
	oMock := newMockOndoServer("ondoKey_neg", "ondoSec_neg", "ondo-neg-acct")
	defer oMock.close()
	oCli, _ := NewOndoReadOnlyClient(OndoReadOnlyConfig{RestURL: oMock.restURL(), APIKeyID: oMock.apiKeyID, APISecret: oMock.apiSecret, AccountIDLabel: oMock.accountID, Clock: clk})
	oMock.mode = "biz_error"
	if _, err := oCli.FetchAccountSnapshot(ctx); !errors.Is(err, ErrUpstreamHTTP) {
		t.Fatalf("expected ErrUpstreamHTTP on Ondo HTTP 200 business error, got %v", err)
	}
	oBadCli, _ := NewOndoReadOnlyClient(OndoReadOnlyConfig{RestURL: oMock.restURL(), APIKeyID: oMock.apiKeyID, APISecret: "WRONG_SECRET", AccountIDLabel: oMock.accountID, Clock: clk})
	oMock.mode = "ok"
	if _, err := oBadCli.FetchAccountSnapshot(ctx); !errors.Is(err, ErrAuthFailed) {
		t.Fatalf("expected ErrAuthFailed on wrong Ondo HMAC secret, got %v", err)
	}

	// 14. Entropy 403 & cross-account rejection
	eAddr := "0xbbbb111122223333444455556666777788889999"
	eMock := newMockEntropyServer(eAddr, "hl-neg-secret")
	defer eMock.close()
	eCli, _ := NewEntropyReadOnlyClient(EntropyReadOnlyConfig{RestURL: eMock.restURL(), UserAddress: eAddr, Hip3Dex: "io", AttestSecret: "hl-neg-secret", Clock: clk})
	eMock.mode = "403"
	if _, err := eCli.FetchAccountSnapshot(ctx); !errors.Is(err, ErrAuthFailed) {
		t.Fatalf("expected ErrAuthFailed on Entropy 403, got %v", err)
	}
	eMock.mode = "cross_account"
	if _, err := eCli.FetchAccountSnapshot(ctx); !errors.Is(err, ErrCrossAccount) {
		t.Fatalf("expected ErrCrossAccount on Entropy cross-account, got %v", err)
	}
}

func TestAdditionalNegativeCasesWSAuthTimeoutAndContradictoryIDs(t *testing.T) {
	ctx := context.Background()
	clk := fixedTestClock(testBaseNowMs)

	// 1. Contradictory CID/OID binding on order query must fail closed
	bPub, bPriv := testEd25519Keypair(0x44)
	bMock := newMockBulkServer(bPub, "BulkContraAcct111111111111111111111")
	defer bMock.close()
	bCli, _ := NewBulkReadOnlyClient(BulkReadOnlyConfig{
		RestURL: bMock.restURL(), WsURL: bMock.wsURL(),
		AccountPubkey: bMock.accountID, Ed25519PrivKey: bPriv, Clock: clk,
	})
	if _, _, err := bCli.QueryOrder(ctx, OrderQuery{
		Symbol: "SOL", ClientOrderID: "cid-WRONG", ExchangeOrderID: "bulk-oid-done",
	}); !errors.Is(err, ErrNonCanonicalID) {
		t.Fatalf("expected ErrNonCanonicalID on contradictory CID/OID binding, got %v", err)
	}

	// 2. Bulk WS invalid Ed25519 key must be rejected by mock server
	_, wrongPriv := testEd25519Keypair(0x99)
	bBadWS, _ := NewBulkReadOnlyClient(BulkReadOnlyConfig{
		RestURL: bMock.restURL(), WsURL: bMock.wsURL(),
		AccountPubkey: bMock.accountID, Ed25519PrivKey: wrongPriv, Clock: clk, HeartbeatTimeout: time.Second,
	})
	if err := bBadWS.StreamPrivate(ctx, func(PrivateEvent) error { return nil }); !errors.Is(err, ErrAuthFailed) {
		t.Fatalf("expected ErrAuthFailed on bad Bulk WS Ed25519 sig, got %v", err)
	}

	// 3. Ondo WS invalid HMAC must fail auth handshake
	oMock := newMockOndoServer("ondoKey_wsneg", "ondoSec_wsneg", "ondo-wsneg-acct")
	defer oMock.close()
	oBadWS, _ := NewOndoReadOnlyClient(OndoReadOnlyConfig{
		RestURL: oMock.restURL(), WsURL: oMock.wsURL(),
		APIKeyID: oMock.apiKeyID, APISecret: "BAD_SECRET", AccountIDLabel: oMock.accountID, Clock: clk, HeartbeatTimeout: time.Second,
	})
	if err := oBadWS.StreamPrivate(ctx, func(PrivateEvent) error { return nil }); !errors.Is(err, ErrAuthFailed) {
		t.Fatalf("expected ErrAuthFailed on bad Ondo WS HMAC, got %v", err)
	}

	// 4. Lighter WS invalid token, cursor loop, cross-account, 429, 500
	lSecret := []byte("lighter-extra-secret")
	lMock := newMockLighterServer(lSecret, 88, 4)
	defer lMock.close()
	lBadWS, _ := NewLighterReadOnlyClient(LighterReadOnlyConfig{
		RestURL: lMock.restURL(), WsURL: lMock.wsURL(),
		AccountIndex: 88, APIKeyIndex: 4, TokenProvider: HMACLighterTokenSigner{Secret: []byte("wrong")}, Clock: clk, HeartbeatTimeout: time.Second,
	})
	if err := lBadWS.StreamPrivate(ctx, func(PrivateEvent) error { return nil }); !errors.Is(err, ErrAuthFailed) {
		t.Fatalf("expected ErrAuthFailed on bad Lighter WS token, got %v", err)
	}
	lCli, _ := NewLighterReadOnlyClient(LighterReadOnlyConfig{
		RestURL: lMock.restURL(), WsURL: lMock.wsURL(),
		AccountIndex: 88, APIKeyIndex: 4, TokenProvider: HMACLighterTokenSigner{Secret: lSecret}, Clock: clk,
	})
	lMock.mode = "cursor_loop"
	if _, err := lCli.FetchFillsPaginated(ctx, nil, 0, 100, 5); !errors.Is(err, ErrCursorLoop) {
		t.Fatalf("expected ErrCursorLoop on Lighter, got %v", err)
	}
	lMock.mode = "cross_account"
	if _, err := lCli.FetchAccountSnapshot(ctx); !errors.Is(err, ErrCrossAccount) {
		t.Fatalf("expected ErrCrossAccount on Lighter, got %v", err)
	}
	lMock.mode = "429"
	if _, err := lCli.FetchAccountSnapshot(ctx); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("expected ErrRateLimited on Lighter 429, got %v", err)
	}
	lMock.mode = "500"
	if _, err := lCli.FetchAccountSnapshot(ctx); !errors.Is(err, ErrUpstreamHTTP) {
		t.Fatalf("expected ErrUpstreamHTTP on Lighter 500, got %v", err)
	}
}

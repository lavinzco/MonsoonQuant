package publisher

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lavinzco/fhft/go-marketdata/internal/protocol"
)

func TestUDSPublisherMultiSubscriber(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "fhft_uds_*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	defer os.RemoveAll(dir)
	sock := filepath.Join(dir, fmt.Sprintf("md_%d.sock", time.Now().UnixNano()))
	tape := filepath.Join(dir, "tape.jsonl")

	pub, err := NewUDSPublisher(sock, tape)
	if err != nil {
		t.Fatalf("NewUDSPublisher: %v", err)
	}
	defer pub.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go pub.Serve(ctx)

	c1, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatalf("dial c1: %v", err)
	}
	defer c1.Close()
	c2, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatalf("dial c2: %v", err)
	}
	defer c2.Close()

	// Wait until both subscribers are registered.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_, _, n := pub.Stats()
		if n == 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	ev := protocol.QfexBboEvent{
		Type:       "qfex_bbo",
		Symbol:     "NBIS-USD",
		BestBid:    "31.25",
		BestBidQty: "10",
		BestAsk:    "31.27",
		BestAskQty: "12",
		Mid:        "31.26",
		SpreadBps:  "6.3980",
		RecvMs:     1797050000100,
		Seq:        pub.NextSeq(),
	}
	if err := pub.Publish(ev); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	for idx, conn := range []net.Conn{c1, c2} {
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		line, err := bufio.NewReader(conn).ReadBytes('\n')
		if err != nil {
			t.Fatalf("subscriber %d read: %v", idx, err)
		}
		var got protocol.QfexBboEvent
		if err := json.Unmarshal(line, &got); err != nil {
			t.Fatalf("subscriber %d unmarshal: %v", idx, err)
		}
		if got.Symbol != "NBIS-USD" || got.BestBid != "31.25" || got.Seq != 1 {
			t.Fatalf("subscriber %d unexpected event: %+v", idx, got)
		}
	}
}

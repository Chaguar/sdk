/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package network

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	sdk "github.com/Chaguar/sdk"
	"github.com/hyperledger/fabric-protos-go-apiv2/common"
	ordererpb "github.com/hyperledger/fabric-protos-go-apiv2/orderer"
	"google.golang.org/grpc"
)

// recordingLogger keeps the warnings it is given.
type recordingLogger struct {
	sdk.NoOpLogger

	mu    sync.Mutex
	warns []string
}

func (l *recordingLogger) Warnf(template string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.warns = append(l.warns, fmt.Sprintf(template, args...))
}

func (l *recordingLogger) warnings() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.warns...)
}

// TestOrderer_LogsRejectedBroadcast: the router rejects a request (for example one whose
// signature does not satisfy the Writers policy) with a reply on the stream, while the
// Broadcast call itself has long returned nil. The reply must not be lost.
func TestOrderer_LogsRejectedBroadcast(t *testing.T) {
	const info = "request structure verification error: signature did not satisfy policy /Channel/Writers"
	addr, fake := startFakeOrdererReplying(t, &ordererpb.BroadcastResponse{Status: common.Status_INTERNAL_SERVER_ERROR, Info: info})

	log := &recordingLogger{}
	s, err := NewSubmitter(t.Context(), []OrdererConf{testOrdererConf(addr)}, &mockPackager{}, 0, log)
	if err != nil {
		t.Fatalf("NewSubmitter: %v", err)
	}
	t.Cleanup(func() { s.Close() }) //nolint:errcheck,gosec // Best-effort test cleanup.

	// still nil: the reply is asynchronous, so Submit cannot report it
	if err := s.Submit(t.Context(), sdk.Endorsement{}); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	waitFor(t, 5*time.Second, func() bool { return len(log.warnings()) > 0 })

	got := log.warnings()[0]
	for _, want := range []string{addr, "INTERNAL_SERVER_ERROR", info} {
		if !strings.Contains(got, want) {
			t.Errorf("warning %q does not mention %q", got, want)
		}
	}
	if fake.receivedCount() != 1 {
		t.Errorf("expected 1 envelope at the orderer, got %d", fake.receivedCount())
	}
}

// TestOrderer_AcceptedBroadcastIsQuiet: SUCCESS replies are the normal case and must not
// produce log noise.
func TestOrderer_AcceptedBroadcastIsQuiet(t *testing.T) {
	addr, fake := startFakeOrderer(t)

	log := &recordingLogger{}
	s, err := NewSubmitter(t.Context(), []OrdererConf{testOrdererConf(addr)}, &mockPackager{}, 0, log)
	if err != nil {
		t.Fatalf("NewSubmitter: %v", err)
	}
	t.Cleanup(func() { s.Close() }) //nolint:errcheck,gosec // Best-effort test cleanup.

	for range 3 {
		if err := s.Submit(t.Context(), sdk.Endorsement{}); err != nil {
			t.Fatalf("Submit: %v", err)
		}
	}
	// the fake replies right after receiving, so once it has seen everything the replies are on their way
	waitFor(t, 5*time.Second, func() bool { return fake.receivedCount() == 3 })
	time.Sleep(100 * time.Millisecond)

	if w := log.warnings(); len(w) != 0 {
		t.Errorf("expected no warnings, got %q", w)
	}
}

// TestNewOrderer_NilLogger: a nil logger discards rejections instead of panicking in the
// goroutine that reads the replies.
func TestNewOrderer_NilLogger(t *testing.T) {
	addr, fake := startFakeOrdererReplying(t, &ordererpb.BroadcastResponse{Status: common.Status_SERVICE_UNAVAILABLE, Info: "throttled"})

	o, err := NewOrderer(t.Context(), testOrdererConf(addr), nil)
	if err != nil {
		t.Fatalf("NewOrderer: %v", err)
	}
	t.Cleanup(func() { o.Close() }) //nolint:errcheck,gosec // Best-effort test cleanup.

	if err := o.Broadcast(t.Context(), &common.Envelope{Payload: []byte("p")}); err != nil {
		t.Fatalf("Broadcast: %v", err)
	}
	waitFor(t, 5*time.Second, func() bool { return fake.receivedCount() == 1 })
	time.Sleep(100 * time.Millisecond) // a panic in the reader goroutine would have taken the test binary down by now
}

// TestOrderer_CloseDeliversPendingEnvelopes: a short-lived client (a CLI) broadcasts and
// closes right away. Broadcast only buffers the envelope, so Close must not tear the
// stream down before the orderer has received everything.
func TestOrderer_CloseDeliversPendingEnvelopes(t *testing.T) {
	addr, fake := startFakeOrderer(t)

	o, err := NewOrderer(t.Context(), testOrdererConf(addr), nil)
	if err != nil {
		t.Fatalf("NewOrderer: %v", err)
	}
	const n = 100
	for range n {
		if err := o.Broadcast(t.Context(), &common.Envelope{Payload: []byte("p")}); err != nil {
			t.Fatalf("Broadcast: %v", err)
		}
	}
	if err := o.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if got := fake.receivedCount(); got != n {
		t.Errorf("orderer received %d envelopes before Close returned, want %d", got, n)
	}
}

// silentBroadcastServer receives envelopes but never replies, nor ends the stream.
type silentBroadcastServer struct {
	ordererpb.UnimplementedAtomicBroadcastServer
}

func (silentBroadcastServer) Broadcast(stream ordererpb.AtomicBroadcast_BroadcastServer) error {
	<-stream.Context().Done()
	return nil
}

// TestOrderer_CloseDoesNotHang: an orderer that never answers must not block Close
// for longer than closeTimeout.
func TestOrderer_CloseDoesNotHang(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := grpc.NewServer()
	ordererpb.RegisterAtomicBroadcastServer(srv, silentBroadcastServer{})
	go srv.Serve(lis) //nolint:errcheck
	t.Cleanup(srv.Stop)

	defer func(d time.Duration) { closeTimeout = d }(closeTimeout)
	closeTimeout = 100 * time.Millisecond

	o, err := NewOrderer(t.Context(), testOrdererConf(lis.Addr().String()), nil)
	if err != nil {
		t.Fatalf("NewOrderer: %v", err)
	}
	if err := o.Broadcast(t.Context(), &common.Envelope{Payload: []byte("p")}); err != nil {
		t.Fatalf("Broadcast: %v", err)
	}

	start := time.Now()
	if err := o.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("Close took %s", elapsed)
	}
}

// startSilentOrderer starts an orderer that accepts streams but never reads from them.
func startSilentOrderer(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := grpc.NewServer()
	ordererpb.RegisterAtomicBroadcastServer(srv, silentBroadcastServer{})
	go srv.Serve(lis) //nolint:errcheck
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

// largeEnvelope exceeds the stream's flow-control window.
func largeEnvelope() *common.Envelope {
	return &common.Envelope{Payload: make([]byte, 1<<20)}
}

// stall fills the client-side buffer of an orderer that does not read, which takes one
// large envelope, so that the next Broadcast blocks.
func stall(t *testing.T, o *Orderer) {
	t.Helper()
	if err := o.Broadcast(t.Context(), largeEnvelope()); err != nil {
		t.Fatalf("Broadcast: %v", err)
	}
}

// returnsWithin fails the test if f does not return in time.
func returnsWithin(t *testing.T, d time.Duration, what string, f func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- f() }()
	select {
	case err := <-done:
		return err
	case <-time.After(d):
		t.Fatalf("%s did not return within %s", what, d)
		return nil
	}
}

// An orderer that stops reading must not block a Broadcast, or the ones waiting behind
// it, beyond their contexts.
func TestOrderer_BroadcastHonorsContext(t *testing.T) {
	o, err := NewOrderer(t.Context(), testOrdererConf(startSilentOrderer(t)), nil)
	if err != nil {
		t.Fatalf("NewOrderer: %v", err)
	}
	t.Cleanup(func() { _ = o.Close() })
	stall(t, o)

	blocked := make(chan error, 1)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { blocked <- o.Broadcast(ctx, largeEnvelope()) }()
	waitFor(t, 5*time.Second, func() bool { return len(o.sem) == 1 })

	waitCtx, waitCancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer waitCancel()
	err = returnsWithin(t, 5*time.Second, "waiting Broadcast", func() error { return o.Broadcast(waitCtx, largeEnvelope()) })
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("waiting Broadcast: got %v, want deadline exceeded", err)
	}

	cancel()
	err = returnsWithin(t, 5*time.Second, "blocked Broadcast", func() error { return <-blocked })
	if !errors.Is(err, context.Canceled) {
		t.Errorf("blocked Broadcast: got %v, want canceled", err)
	}
}

// Without a deadline on the context, Broadcast applies its own.
func TestOrderer_BroadcastDefaultTimeout(t *testing.T) {
	o, err := NewOrderer(t.Context(), testOrdererConf(startSilentOrderer(t)), nil)
	if err != nil {
		t.Fatalf("NewOrderer: %v", err)
	}
	t.Cleanup(func() { _ = o.Close() })
	stall(t, o)

	defer func(d time.Duration) { broadcastTimeout = d }(broadcastTimeout)
	broadcastTimeout = 100 * time.Millisecond

	err = returnsWithin(t, 5*time.Second, "Broadcast", func() error { return o.Broadcast(t.Context(), largeEnvelope()) })
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("got %v, want deadline exceeded", err)
	}
}

// The stream outlives the context of the Broadcast that opened it.
func TestOrderer_StreamOutlivesBroadcastContext(t *testing.T) {
	addr, fake := startFakeOrderer(t)
	o, err := NewOrderer(t.Context(), testOrdererConf(addr), nil)
	if err != nil {
		t.Fatalf("NewOrderer: %v", err)
	}
	for range 2 {
		ctx, cancel := context.WithCancel(t.Context())
		if err := o.Broadcast(ctx, &common.Envelope{Payload: []byte("p")}); err != nil {
			t.Fatalf("Broadcast: %v", err)
		}
		cancel()
		if o.streamCtx.Err() != nil {
			t.Fatal("stream was torn down with the Broadcast context")
		}
	}
	if err := o.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := fake.receivedCount(); got != 2 {
		t.Errorf("orderer received %d envelopes, want 2", got)
	}
}

// Close aborts a Broadcast that is blocked on an unresponsive orderer.
func TestOrderer_CloseAbortsBlockedBroadcast(t *testing.T) {
	defer func(d time.Duration) { closeTimeout = d }(closeTimeout)
	closeTimeout = 100 * time.Millisecond

	o, err := NewOrderer(t.Context(), testOrdererConf(startSilentOrderer(t)), nil)
	if err != nil {
		t.Fatalf("NewOrderer: %v", err)
	}
	stall(t, o)
	blocked := make(chan error, 1)
	go func() { blocked <- o.Broadcast(context.Background(), largeEnvelope()) }()
	waitFor(t, 5*time.Second, func() bool { return len(o.sem) == 1 })

	if err := returnsWithin(t, 5*time.Second, "Close", o.Close); err != nil {
		t.Errorf("Close: %v", err)
	}
	if err := returnsWithin(t, 5*time.Second, "blocked Broadcast", func() error { return <-blocked }); err == nil {
		t.Error("blocked Broadcast: expected an error after Close")
	}
}

// One unresponsive orderer must not keep an envelope from the others.
func TestSubmitter_UnresponsiveOrderer(t *testing.T) {
	addr, fake := startFakeOrderer(t)
	s, err := NewSubmitter(t.Context(), []OrdererConf{testOrdererConf(startSilentOrderer(t)), testOrdererConf(addr)},
		&mockPackager{envelope: largeEnvelope()}, 0, sdk.NoOpLogger{})
	if err != nil {
		t.Fatalf("NewSubmitter: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	stall(t, s.orderers[0])

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := returnsWithin(t, 5*time.Second, "Submit", func() error { return s.Submit(ctx, sdk.Endorsement{}) }); err != nil {
		t.Errorf("Submit: %v", err)
	}
	waitFor(t, 5*time.Second, func() bool { return fake.receivedCount() == 1 })
}

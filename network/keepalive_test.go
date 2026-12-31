/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package network

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hyperledger/fabric-protos-go-apiv2/common"
	ordererpb "github.com/hyperledger/fabric-protos-go-apiv2/orderer"
	"github.com/hyperledger/fabric-protos-go-apiv2/peer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/test/bufconn"
)

// idleDeliverServer accepts a Deliver stream and never sends a block.
type idleDeliverServer struct {
	peer.UnimplementedDeliverServer
}

func (idleDeliverServer) Deliver(stream peer.Deliver_DeliverServer) error {
	<-stream.Context().Done()
	return nil
}

// droppingConn is a connection that can go dead: writes still succeed, but nothing
// arrives and nothing comes back.
type droppingConn struct {
	net.Conn
	dead *atomic.Bool
}

func (c droppingConn) Write(b []byte) (int, error) {
	if c.dead.Load() {
		return len(b), nil
	}
	return c.Conn.Write(b)
}

// startInMemoryServer starts a peer and orderer with the keepalive policy of a Chaguar
// sidecar. It returns the option to dial it, and a switch that makes connections go dead.
func startInMemoryServer(t *testing.T) (grpc.DialOption, *atomic.Bool) {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
		MinTime:             60 * time.Second,
		PermitWithoutStream: false,
	}))
	peer.RegisterDeliverServer(srv, idleDeliverServer{})
	ordererpb.RegisterAtomicBroadcastServer(srv, &fakeBroadcastServer{})
	go srv.Serve(lis) //nolint:errcheck
	t.Cleanup(srv.Stop)

	dead := &atomic.Bool{}
	return grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		conn, err := lis.DialContext(ctx)
		return droppingConn{Conn: conn, dead: dead}, err
	}), dead
}

const inMemoryAddr = "127.0.0.1:1" // never dialed

// An idle Deliver stream must survive the server's ping policy, and end with an error
// soon after the connection goes dead so that the synchronizer reconnects.
func TestPeer_DetectsDeadConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dial, dead := startInMemoryServer(t)
		p, err := newPeer(PeerConf{Address: inMemoryAddr}, dial)
		if err != nil {
			t.Fatalf("newPeer: %v", err)
		}
		t.Cleanup(func() { _ = p.Close() })

		done := make(chan error, 1)
		go func() { done <- p.SubscribeBlocks(t.Context(), "ch", 0, nil, &mockBlockProcessor{}) }()

		select {
		case err := <-done:
			t.Fatalf("idle subscription ended: %v", err)
		case <-time.After(time.Hour):
		}

		dead.Store(true)
		select {
		case err := <-done:
			if err == nil {
				t.Error("subscription ended without an error")
			}
		case <-time.After(2 * time.Minute):
			t.Error("dead connection was not detected")
		}
	})
}

// An idle broadcast stream must survive the server's ping policy, and end soon after the
// connection goes dead, so that the next Broadcast opens a new one instead of writing to it.
func TestOrderer_DetectsDeadConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dial, dead := startInMemoryServer(t)
		o, err := newOrderer(t.Context(), OrdererConf{Address: inMemoryAddr}, nil, dial)
		if err != nil {
			t.Fatalf("newOrderer: %v", err)
		}
		t.Cleanup(func() { _ = o.Close() })
		if err := o.Broadcast(t.Context(), &common.Envelope{Payload: []byte("p")}); err != nil {
			t.Fatalf("Broadcast: %v", err)
		}

		select {
		case <-o.streamDone:
			t.Fatal("idle broadcast stream ended")
		case <-time.After(time.Hour):
		}

		dead.Store(true)
		select {
		case <-o.streamDone:
		case <-time.After(2 * time.Minute):
			t.Error("dead connection was not detected")
		}
	})
}

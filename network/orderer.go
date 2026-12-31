/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

// package network has clients for peers and orderers, along with simple wrappers
// to submit a transaction and to synchronize a local database with a committer.
package network

import (
	"context"
	"fmt"
	"net"
	"time"

	sdk "github.com/Chaguar/sdk"
	"github.com/hyperledger/fabric-protos-go-apiv2/common"
	"github.com/hyperledger/fabric-protos-go-apiv2/orderer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

// OrdererConf tells the submitter how to reach an orderer.
type OrdererConf struct {
	Address string
	TLS     TLSConfig
}

// NewOrderer dials an orderer and returns a client ready to broadcast transactions.
// Replies to broadcasts that the orderer did not accept are logged at warn level to logger,
// which may be nil to discard them.
func NewOrderer(ctx context.Context, c OrdererConf, logger sdk.Logger) (*Orderer, error) {
	if logger == nil {
		logger = sdk.NoOpLogger{}
	}

	if err := c.TLS.Validate(); err != nil {
		return nil, fmt.Errorf("orderer %s: invalid TLS config: %w", c.Address, err)
	}

	host, _, err := net.SplitHostPort(c.Address)
	if err != nil {
		return nil, fmt.Errorf("orderer %s: address must contain port: %w", c.Address, err)
	}

	creds := insecure.NewCredentials()
	if c.TLS.Mode != "" && c.TLS.Mode != TLSModeNone {
		tlsCfg, err := c.TLS.LoadClientTLSConfig(host)
		if err != nil {
			return nil, fmt.Errorf("orderer %s: failed to load TLS config: %w", c.Address, err)
		}
		creds = credentials.NewTLS(tlsCfg)
	}

	conn, err := grpc.NewClient(c.Address, grpc.WithTransportCredentials(creds))
	if err != nil {
		return nil, fmt.Errorf("dial orderer %s: %w", c.Address, err)
	}

	ctx, cancel := context.WithCancel(ctx)
	return &Orderer{
		ctx:    ctx,
		cancel: cancel,
		conn:   conn,
		client: orderer.NewAtomicBroadcastClient(conn),
		addr:   c.Address,
		logger: logger,
		sem:    make(chan struct{}, 1),
	}, nil
}

// Orderer is a Fabric or Chaguar orderer with persistent stream support.
type Orderer struct {
	ctx    context.Context // parent of every stream
	cancel context.CancelFunc
	conn   *grpc.ClientConn
	client orderer.AtomicBroadcastClient
	addr   string
	logger sdk.Logger

	// sem guards the fields below. It is a channel rather than a mutex so that waiting
	// for a Broadcast that is stuck on an unresponsive orderer can be given up.
	sem          chan struct{}
	closed       bool
	streamCtx    context.Context
	streamCancel context.CancelFunc
	stream       orderer.AtomicBroadcast_BroadcastClient
	streamDone   chan struct{} // closed when the stream's reply reader returns
}

// closeTimeout bounds how long Close waits for a Broadcast in progress and for the
// orderer to reply to the envelopes already sent.
var closeTimeout = 2 * time.Second

// broadcastTimeout bounds a Broadcast whose context has no deadline of its own.
var broadcastTimeout = 10 * time.Second

// Broadcast sends an envelope with an endorsed EndorserTransaction for ordering.
// Uses a persistent stream with automatic recreation on failure.
//
// Broadcast returns when ctx is done, or after broadcastTimeout if ctx has no deadline. A send
// that is blocked because the orderer stopped reading can only be interrupted by tearing down
// the stream, so envelopes that were still buffered on it may be lost. The next Broadcast opens
// a new stream.
//
// A nil return means the envelope was written to the stream, not that the orderer accepted it:
// the orderer replies asynchronously, and a reply other than SUCCESS (for example a rejected
// signature) is logged, not returned. Replies carry no transaction id and are not guaranteed to
// arrive in the order the envelopes were sent, so they cannot be matched to a Broadcast call.
func (o *Orderer) Broadcast(ctx context.Context, env *common.Envelope) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, broadcastTimeout)
		defer cancel()
	}

	select {
	case o.sem <- struct{}{}:
		defer func() { <-o.sem }()
	case <-ctx.Done():
		return fmt.Errorf("broadcast to %s: %w", o.addr, ctx.Err())
	}

	if err := o.ensureStream(ctx); err != nil {
		return err
	}
	if err := o.send(ctx, env); err == nil {
		return nil
	} else if ctx.Err() != nil {
		return fmt.Errorf("broadcast to %s: %w", o.addr, ctx.Err())
	}

	// Send failed: force recreation and retry once.
	o.streamCancel()
	if err := o.ensureStream(ctx); err != nil {
		return err
	}
	if err := o.send(ctx, env); err != nil {
		return fmt.Errorf("broadcast to %s: %w", o.addr, err)
	}
	return nil
}

// send writes env to the current stream, tearing the stream down if ctx is done first.
// Caller must hold o.sem.
func (o *Orderer) send(ctx context.Context, env *common.Envelope) error {
	stop := context.AfterFunc(ctx, o.streamCancel)
	err := o.stream.Send(env)
	if !stop() {
		return ctx.Err() // the stream is torn down, and env may be lost with it
	}
	return err
}

// ensureStream creates a new broadcast stream if the current one is absent or canceled.
// The stream outlives ctx, which only bounds opening it. Caller must hold o.sem.
func (o *Orderer) ensureStream(ctx context.Context) error {
	if o.closed {
		return fmt.Errorf("orderer %s: closed", o.addr)
	}
	if o.stream != nil && o.streamCtx.Err() == nil {
		return nil
	}
	if o.streamCancel != nil {
		o.streamCancel()
	}
	o.stream = nil
	o.streamCtx, o.streamCancel = context.WithCancel(o.ctx)
	stop := context.AfterFunc(ctx, o.streamCancel)
	stream, err := o.client.Broadcast(o.streamCtx)
	if !stop() {
		err = ctx.Err()
	}
	if err != nil {
		o.streamCancel()
		return fmt.Errorf("open broadcast stream to %s: %w", o.addr, err)
	}
	o.stream = stream
	o.streamDone = make(chan struct{})
	cancel, done, logger, addr := o.streamCancel, o.streamDone, o.logger, o.addr
	go func() {
		defer close(done)
		defer cancel()
		for {
			resp, err := stream.Recv()
			if err != nil {
				return
			}
			if resp.GetStatus() != common.Status_SUCCESS {
				logger.Warnf("orderer %s did not accept a broadcast: %s: %s", addr, resp.GetStatus(), resp.GetInfo())
			}
		}
	}()
	return nil
}

// Close closes the connection to the orderer.
//
// Broadcast returns once an envelope is written to the stream, which may still be
// buffered on the client. Close therefore half-closes the stream and waits for the
// orderer to end it, which it does after answering the envelopes already sent (or until
// closeTimeout passes), before tearing it down, so a short-lived client does not lose
// its last envelopes. A Broadcast still blocked after closeTimeout is aborted.
func (o *Orderer) Close() error {
	timeout := time.NewTimer(closeTimeout)
	defer timeout.Stop()

	select {
	case o.sem <- struct{}{}:
	case <-timeout.C:
		o.cancel() // aborts the Broadcast that holds sem
		o.sem <- struct{}{}
	}
	o.closed = true
	stream, done := o.stream, o.streamDone
	<-o.sem

	if stream != nil && o.ctx.Err() == nil {
		if err := stream.CloseSend(); err == nil {
			select {
			case <-done:
			case <-timeout.C:
			}
		}
	}
	o.cancel()
	return o.conn.Close()
}

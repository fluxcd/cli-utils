// Copyright 2026 The Flux Authors.
// SPDX-License-Identifier: Apache-2.0

package watcher

import (
	"context"
	"testing"
	"time"

	"github.com/fluxcd/cli-utils/pkg/kstatus/polling/event"
	"github.com/stretchr/testify/require"
)

// TestEventFunnelClosesWithoutConsumer verifies that, once the context is
// cancelled, the funnel doesn't block senders or stay open because the
// consumer stopped reading its output channel.
func TestEventFunnelClosesWithoutConsumer(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	funnel := newEventFunnel(ctx, ctx)

	inCh := make(chan event.Event)
	require.NoError(t, funnel.AddInputChannel(inCh))

	// Stop the funnel without ever reading its output channel.
	cancel()

	sent := make(chan struct{})
	go func() {
		defer close(sent)
		defer close(inCh)
		for range 3 {
			inCh <- event.Event{Type: event.ResourceUpdateEvent}
		}
	}()

	select {
	case <-sent:
	case <-time.After(5 * time.Second):
		t.Fatal("sender blocked after the funnel context was cancelled")
	}

	select {
	case <-funnel.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("funnel was not closed after its context was cancelled and its inputs were closed")
	}
}

// TestEventFunnelDeliversWhileConsumerReads verifies that an event sent just
// before the funnel context is cancelled is still delivered, as long as the
// consumer context is not done. This is how the reporter sends a fatal error
// before it stops itself.
func TestEventFunnelDeliversWhileConsumerReads(t *testing.T) {
	consumerCtx := t.Context()
	ctx, cancel := context.WithCancel(consumerCtx)
	funnel := newEventFunnel(ctx, consumerCtx)

	inCh := make(chan event.Event)
	require.NoError(t, funnel.AddInputChannel(inCh))

	// Hand the event to the funnel, then stop it before reading the output.
	inCh <- event.Event{Type: event.ErrorEvent}
	cancel()
	close(inCh)

	select {
	case e, ok := <-funnel.OutputChannel():
		require.True(t, ok, "output channel closed without delivering the event")
		require.Equal(t, event.ErrorEvent, e.Type)
	case <-time.After(5 * time.Second):
		t.Fatal("event was not delivered")
	}

	select {
	case <-funnel.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("funnel was not closed after its context was cancelled and its inputs were closed")
	}
}

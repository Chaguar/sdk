/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package queryservice

import (
	"context"
	"testing"
	"time"
)

// A call gets callTimeout only when its caller set no deadline; a caller's own
// deadline, shorter or longer, decides.
func TestWithCallTimeout(t *testing.T) {
	ctx, cancel := withCallTimeout(context.Background())
	defer cancel()
	if d, ok := ctx.Deadline(); !ok || time.Until(d) > callTimeout || time.Until(d) < callTimeout-time.Second {
		t.Errorf("no caller deadline: deadline in %v, want about %v", time.Until(d), callTimeout)
	}

	for _, want := range []time.Duration{time.Second, 30 * time.Second} {
		parent, cancelParent := context.WithTimeout(context.Background(), want)
		ctx, cancel := withCallTimeout(parent)
		d, _ := ctx.Deadline()
		pd, _ := parent.Deadline()
		if !d.Equal(pd) {
			t.Errorf("caller deadline %v: call deadline %v, want the caller's %v", want, d, pd)
		}
		cancel()
		cancelParent()
	}
}

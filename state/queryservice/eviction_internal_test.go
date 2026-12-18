/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package queryservice

import "testing"

func TestSieveRemoveAtHand(t *testing.T) {
	a, b, c := &entry{ck: "a"}, &entry{ck: "b"}, &entry{ck: "c"}
	s := &sieve{}
	s.added(a)
	s.added(b)
	s.added(c)

	if v := s.victim(); v != a {
		t.Fatalf("victim() = %v, want a", v)
	}
	if s.hand != b {
		t.Fatalf("hand = %v, want b", s.hand)
	}

	s.removed(b)
	if s.hand != c {
		t.Fatalf("hand = %v, want c: it moves toward the head", s.hand)
	}
	if v := s.victim(); v != c {
		t.Fatalf("victim() = %v, want c", v)
	}
}

func TestSieveEmpty(t *testing.T) {
	s := &sieve{}
	if v := s.victim(); v != nil {
		t.Fatalf("victim() on empty sieve = %v, want nil", v)
	}

	a := &entry{ck: "a"}
	s.added(a)
	s.removed(a)
	if v := s.victim(); v != nil {
		t.Fatalf("victim() after add+remove = %v, want nil", v)
	}
}

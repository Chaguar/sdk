/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package queryservice

// evictor decides which cached entry to remove when the cache is over
// budget. The cache uses SIEVE; another policy plugs in here, as the FIFO
// evictor the benchmarks compare against does. It is unexported: nothing
// outside this package chooses the policy. victim must return an entry
// whenever one is added and not yet removed, and the caller removes the entry
// it returns.
type evictor interface {
	added(e *entry)   // a new entry; becomes the newest
	hit(e *entry)     // a read of a cached entry
	removed(e *entry) // the entry left the cache, for any reason
	victim() *entry   // the entry to evict next, nil if none; does not remove it
}

// sieve is a SIEVE evictor. SIEVE approximates LRU without moving entries
// on a hit: a hit only sets a bit on the entry. Eviction scans from the
// oldest entry toward the newest, clearing bits as it goes, and evicts the
// first entry it finds with its bit still clear. An entry hit since the last
// scan to reach it survives one pass; an entry never hit again after that is
// evicted before anything hit more recently, so a key read once and never
// again leaves before one still in frequent use.
//
// It keeps entries in a doubly linked list, head newest and tail oldest,
// with next pointing toward the tail and prev pointing toward the head. hand
// remembers where the last scan for a victim stopped, so the next scan
// continues from there instead of restarting at the tail.
type sieve struct {
	head, tail, hand *entry // head newest, tail oldest
}

// added pushes e onto the head of the list as the newest entry.
func (s *sieve) added(e *entry) {
	e.prev = nil
	e.next = s.head
	if s.head != nil {
		s.head.prev = e
	}
	s.head = e
	if s.tail == nil {
		s.tail = e
	}
}

// hit marks e visited. It stores only when the bit is clear, so repeated
// hits on a hot entry read its cache line without writing it.
func (s *sieve) hit(e *entry) {
	if !e.visited {
		e.visited = true
	}
}

// removed unlinks e from the list and moves the hand off it if it was there.
func (s *sieve) removed(e *entry) {
	if s.hand == e {
		s.hand = e.prev
	}
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		s.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		s.tail = e.prev
	}
	e.prev, e.next = nil, nil
}

// victim returns the entry to evict next, without removing it: the oldest
// entry whose bit is clear, scanning from the hand (or the tail, on the
// first scan or after it wrapped past the head) and clearing each visited
// bit it passes. The scan terminates because every step clears a bit, and a
// bit is set again only by a later hit.
func (s *sieve) victim() *entry {
	p := s.hand
	if p == nil {
		p = s.tail
	}
	for p != nil && p.visited {
		p.visited = false
		p = p.prev
		if p == nil {
			p = s.tail
		}
	}
	if p != nil {
		s.hand = p.prev
	}
	return p
}

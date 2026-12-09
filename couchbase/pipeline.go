package couchbase

import (
	"sync"
	"sync/atomic"
	"time"
)

type batchSlot struct {
	actions         []CBActionDocument
	keys            []string
	keySet          map[string]struct{}
	byteSize        int64
	latestEventTime time.Time
}

func newBatchSlot(capHint int) *batchSlot {
	c := min(max(capHint, 16), 4096)
	return &batchSlot{
		actions: make([]CBActionDocument, 0, c),
		keys:    make([]string, 0, c),
		keySet:  make(map[string]struct{}, c),
	}
}

func (s *batchSlot) add(action CBActionDocument, estBytes int64, orderingKey string, evTime time.Time) {
	s.actions = append(s.actions, action)
	s.byteSize += estBytes
	if evTime.After(s.latestEventTime) {
		s.latestEventTime = evTime
	}
	if orderingKey != "" {
		if _, exists := s.keySet[orderingKey]; !exists {
			s.keySet[orderingKey] = struct{}{}
			s.keys = append(s.keys, orderingKey)
		}
	}
}

func (s *batchSlot) reset(maxCap int) {
	clear(s.actions)
	if maxCap > 0 && cap(s.actions) > maxCap*2 {
		s.actions = make([]CBActionDocument, 0, min(maxCap, 4096))
	} else {
		s.actions = s.actions[:0]
	}
	clear(s.keys)
	if maxCap > 0 && cap(s.keys) > maxCap*2 {
		s.keys = make([]string, 0, min(maxCap, 4096))
	} else {
		s.keys = s.keys[:0]
	}
	if len(s.keySet) > max(maxCap*2, 4096) {
		s.keySet = make(map[string]struct{}, min(max(maxCap, 16), 4096))
	} else {
		clear(s.keySet)
	}
	s.byteSize = 0
	s.latestEventTime = time.Time{}
}

type pendingAckEntry struct {
	ackFn     func()
	commitFn  func()
	completed bool
	failed    bool
}

type processorPipeline struct {
	mu                   sync.Mutex
	cond                 *sync.Cond
	maxInFlight          int
	maxRetainedKeys      int
	inFlight             int
	mapping              int
	activeKeys           map[string]struct{}
	pendingAcks          []*pendingAckEntry
	freeSlots            []*batchSlot
	ackDraining          bool
	fatalErr             any
	canceled             bool
	slotWaitTotal        atomic.Uint64
	keyConflictWaitTotal atomic.Uint64
}

func newProcessorPipeline(maxInFlight, batchLimit int) *processorPipeline {
	p := &processorPipeline{
		maxInFlight:     maxInFlight,
		maxRetainedKeys: max(4096, maxInFlight*max(batchLimit, 16)),
		activeKeys:      make(map[string]struct{}, min(maxInFlight*max(batchLimit, 16), 8192)),
		freeSlots:       make([]*batchSlot, 0, maxInFlight+1),
	}
	p.cond = sync.NewCond(&p.mu)
	return p
}

func (p *processorPipeline) wake() {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.cond.Broadcast()
	p.mu.Unlock()
}

func (p *processorPipeline) pendingCount() int {
	p.mu.Lock()
	n := len(p.pendingAcks)
	p.mu.Unlock()
	return n
}

func (p *processorPipeline) beginMapping(b *Processor) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fatalErr != nil {
		if !b.IsStopping() && !b.isClosed() {
			err := p.fatalErr
			p.fatalErr = nil
			panic(err)
		}
		return false
	}
	if p.canceled || b.isClosed() {
		return false
	}
	p.mapping++
	return true
}

func (p *processorPipeline) endMapping() {
	p.mu.Lock()
	if p.mapping > 0 {
		p.mapping--
	}
	p.cond.Broadcast()
	p.mu.Unlock()
}

func (p *processorPipeline) acquireSlot(b *Processor, capHint int) (*batchSlot, bool) {
	p.mu.Lock()
	waited := false
	for p.inFlight >= p.maxInFlight && p.fatalErr == nil && !p.canceled && !b.isClosed() {
		if !waited {
			waited = true
			p.slotWaitTotal.Add(1)
		}
		p.cond.Wait()
	}
	if p.fatalErr != nil {
		if !b.IsStopping() && !b.isClosed() {
			err := p.fatalErr
			p.fatalErr = nil
			p.mu.Unlock()
			panic(err)
		}
		p.mu.Unlock()
		return nil, false
	}
	if p.canceled || b.isClosed() {
		p.mu.Unlock()
		return nil, false
	}
	if n := len(p.freeSlots); n > 0 {
		slot := p.freeSlots[n-1]
		p.freeSlots[n-1] = nil
		p.freeSlots = p.freeSlots[:n-1]
		p.mu.Unlock()
		return slot, true
	}
	p.mu.Unlock()
	return newBatchSlot(capHint), true
}

func (p *processorPipeline) recycleSlot(slot *batchSlot, maxCap int) {
	if slot == nil {
		return
	}
	slot.reset(maxCap)
	p.mu.Lock()
	if len(p.freeSlots) <= p.maxInFlight {
		p.freeSlots = append(p.freeSlots, slot)
	}
	p.mu.Unlock()
}

func (p *processorPipeline) hasKeyConflictLocked(keys []string) bool {
	if len(p.activeKeys) == 0 || len(keys) == 0 {
		return false
	}
	for _, k := range keys {
		if _, busy := p.activeKeys[k]; busy {
			return true
		}
	}
	return false
}

func (p *processorPipeline) submit(b *Processor, slot *batchSlot, ackFn, commitFn func(), releaseMapping bool) bool {
	p.mu.Lock()
	slotWaited := false
	keyWaited := false
	for (p.inFlight >= p.maxInFlight || p.hasKeyConflictLocked(slot.keys)) &&
		p.fatalErr == nil && !p.canceled && !b.isClosed() {
		if p.inFlight >= p.maxInFlight && !slotWaited {
			slotWaited = true
			p.slotWaitTotal.Add(1)
		} else if p.hasKeyConflictLocked(slot.keys) && !keyWaited {
			keyWaited = true
			p.keyConflictWaitTotal.Add(1)
		}
		p.cond.Wait()
	}
	if releaseMapping && p.mapping > 0 {
		p.mapping--
	}
	if p.fatalErr != nil {
		err := p.fatalErr
		shouldPanic := !b.IsStopping() && !b.isClosed()
		if shouldPanic {
			p.fatalErr = nil
		}
		p.cond.Broadcast()
		p.mu.Unlock()
		p.recycleSlot(slot, b.batchSizeLimit)
		if shouldPanic {
			panic(err)
		}
		return false
	}
	if p.canceled || b.isClosed() {
		p.cond.Broadcast()
		p.mu.Unlock()
		p.recycleSlot(slot, b.batchSizeLimit)
		return false
	}

	for _, k := range slot.keys {
		p.activeKeys[k] = struct{}{}
	}
	entry := &pendingAckEntry{ackFn: ackFn, commitFn: commitFn}
	p.pendingAcks = append(p.pendingAcks, entry)
	p.inFlight++
	b.batchInFlight.Store(int64(p.inFlight))
	p.cond.Broadcast()
	p.mu.Unlock()

	go p.runWorker(b, slot, entry)
	return true
}

func (p *processorPipeline) submitSkipped(b *Processor, ackFn, commitFn func(), releaseMapping bool) bool {
	p.mu.Lock()
	if releaseMapping && p.mapping > 0 {
		p.mapping--
	}
	if p.fatalErr != nil {
		err := p.fatalErr
		shouldPanic := !b.IsStopping() && !b.isClosed()
		if shouldPanic {
			p.fatalErr = nil
		}
		p.cond.Broadcast()
		p.mu.Unlock()
		if shouldPanic {
			panic(err)
		}
		return false
	}
	if p.canceled || b.isClosed() {
		p.cond.Broadcast()
		p.mu.Unlock()
		return false
	}
	entry := &pendingAckEntry{
		ackFn:     ackFn,
		commitFn:  commitFn,
		completed: true,
	}
	p.pendingAcks = append(p.pendingAcks, entry)
	p.drainPendingAcksLocked(b)
	p.cond.Broadcast()
	p.mu.Unlock()
	return true
}

func (p *processorPipeline) runWorker(b *Processor, slot *batchSlot, entry *pendingAckEntry) {
	panicVal, canceled := b.executeActionsSafe(slot.actions, slot.byteSize, slot.latestEventTime)
	keysCopy := slot.keys

	p.mu.Lock()
	for _, k := range keysCopy {
		delete(p.activeKeys, k)
	}
	if len(p.activeKeys) == 0 && len(keysCopy) > p.maxRetainedKeys {
		p.activeKeys = make(map[string]struct{}, min(p.maxRetainedKeys, 4096))
	}
	p.inFlight--
	b.batchInFlight.Store(int64(p.inFlight))

	if panicVal != nil {
		entry.failed = true
		if p.fatalErr == nil {
			p.fatalErr = panicVal
		}
	} else if canceled {
		entry.failed = true
		p.canceled = true
	}
	entry.completed = true
	p.drainPendingAcksLocked(b)
	p.cond.Broadcast()
	p.mu.Unlock()

	p.recycleSlot(slot, b.batchSizeLimit)
}

func runAckAndCommitSafe(b *Processor, ackFn, commitFn func()) (panicVal any) {
	defer func() {
		if r := recover(); r != nil {
			panicVal = r
		}
	}()
	if ackFn != nil {
		ackFn()
	}
	if ackFn != nil || commitFn != nil {
		b.commitAfterAck(commitFn)
	}
	return nil
}

func (p *processorPipeline) drainPendingAcksLocked(b *Processor) {
	if p.ackDraining {
		return
	}
	p.ackDraining = true
	defer func() {
		p.ackDraining = false
	}()

	for len(p.pendingAcks) > 0 {
		head := p.pendingAcks[0]
		if !head.completed {
			return
		}
		if head.failed || p.fatalErr != nil || p.canceled {
			return
		}
		p.pendingAcks[0] = nil
		p.pendingAcks = p.pendingAcks[1:]
		if len(p.pendingAcks) == 0 {
			p.pendingAcks = p.pendingAcks[:0]
		}
		p.mu.Unlock()
		ackPanic := runAckAndCommitSafe(b, head.ackFn, head.commitFn)
		p.mu.Lock()
		if ackPanic != nil {
			if p.fatalErr == nil {
				p.fatalErr = ackPanic
			}
			return
		}
	}
}

func (p *processorPipeline) drain(repanic bool) any {
	p.mu.Lock()
	for p.inFlight > 0 || p.mapping > 0 || p.ackDraining {
		p.cond.Wait()
	}
	err := p.fatalErr
	if repanic && err != nil {
		p.fatalErr = nil
		p.mu.Unlock()
		panic(err)
	}
	p.mu.Unlock()
	return err
}

func (p *processorPipeline) takeFatalErr() any {
	p.mu.Lock()
	err := p.fatalErr
	p.fatalErr = nil
	p.mu.Unlock()
	return err
}

func (p *processorPipeline) peekFatalErr() any {
	p.mu.Lock()
	err := p.fatalErr
	p.mu.Unlock()
	return err
}

func (p *processorPipeline) isCanceled() bool {
	p.mu.Lock()
	c := p.canceled
	p.mu.Unlock()
	return c
}

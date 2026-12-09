package dcpcouchbase

import "github.com/Trendyol/go-dcp-couchbase/couchbase"

// DcpEventHandler coordinates synchronous pipeline draining across rebalances
// and stream shutdowns so FIFO batch.Ack() completes before go-dcp saves checkpoints
// or hands off vBucket ownership.
type DcpEventHandler struct {
	processor      *couchbase.Processor
	isShuttingDown func() bool
}

func (d *DcpEventHandler) drainAndCommitSafe() {
	if d == nil || d.processor == nil {
		return
	}
	if fatal := d.processor.DrainErr(); fatal == nil {
		d.processor.FlushPendingCommit()
	}
}

func (d *DcpEventHandler) drainAndCommitRebalance() {
	if d == nil || d.processor == nil {
		return
	}
	if fatal := d.processor.DrainErr(); fatal != nil {
		if !d.processor.IsClosed() && !d.processor.IsStopping() {
			if taken := d.processor.TakeFatalErr(); taken != nil {
				panic(taken)
			}
			panic(fatal)
		}
		return
	}
	d.processor.FlushPendingCommit()
}

func (d *DcpEventHandler) BeforeRebalanceStart() {
	if d == nil || d.processor == nil {
		return
	}
	d.processor.SetForceCommit(true)
	d.drainAndCommitRebalance()
}

func (d *DcpEventHandler) AfterRebalanceStart() {
	d.drainAndCommitRebalance()
}

func (d *DcpEventHandler) BeforeRebalanceEnd() {
	if d == nil || d.processor == nil {
		return
	}
	d.processor.SetForceCommit(true)
	d.drainAndCommitRebalance()
}

func (d *DcpEventHandler) AfterRebalanceEnd() {
	if d == nil || d.processor == nil {
		return
	}
	if !d.processor.IsShuttingDown() && (d.isShuttingDown == nil || !d.isShuttingDown()) {
		d.processor.SetForceCommit(false)
	}
}

func (d *DcpEventHandler) BeforeStreamStart() {
	if d == nil || d.processor == nil {
		return
	}
	if !d.processor.IsShuttingDown() && (d.isShuttingDown == nil || !d.isShuttingDown()) {
		d.processor.SetStopping(false)
		d.processor.SetForceCommit(false)
		if fatal := d.processor.TakeFatalErr(); fatal != nil {
			panic(fatal)
		}
	}
	d.processor.PrepareEndRebalancing()
}

func (d *DcpEventHandler) AfterStreamStart() {}

func (d *DcpEventHandler) BeforeStreamStop() {
	if d == nil || d.processor == nil {
		return
	}
	d.processor.SetStopping(true)
	d.processor.SetForceCommit(true)
	d.drainAndCommitSafe()
}

func (d *DcpEventHandler) AfterStreamStop() {}

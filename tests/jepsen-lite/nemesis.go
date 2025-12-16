package jepsen

import (
	"math/rand"
	"sync"
	"time"
)

type Nemesis struct {
	cluster *Cluster
	stopCh  chan struct{}
	wg      sync.WaitGroup
}

func NewNemesis(c *Cluster) *Nemesis {
	return &Nemesis{
		cluster: c,
		stopCh:  make(chan struct{}),
	}
}

func (n *Nemesis) Start() {
	n.wg.Add(1)
	go n.loop()
}

func (n *Nemesis) Stop() {
	close(n.stopCh)
	n.wg.Wait()
}

func (n *Nemesis) loop() {
	defer n.wg.Done()

	// Setup random seed for this loop? Or use global.

	for {
		// Random Interval 200-1200ms
		interval := time.Duration(200+rand.Intn(1000)) * time.Millisecond

		select {
		case <-n.stopCh:
			return
		case <-time.After(interval):
			n.injectFault()
		}
	}
}

func (n *Nemesis) injectFault() {
	// Pick random node
	victim := n.cluster.RandomNode()
	n.cluster.t.Logf("[Nemesis] Killing %s...", victim)
	n.cluster.Kill(victim)

	// Wait before revive: 200-800ms
	downTime := time.Duration(200+rand.Intn(600)) * time.Millisecond

	select {
	case <-n.stopCh:
		// Attempt to revive before exit cleanup?
		n.cluster.Revive(victim)
		return
	case <-time.After(downTime):
		n.cluster.t.Logf("[Nemesis] Reviving %s...", victim)
		n.cluster.Revive(victim)
	}
}

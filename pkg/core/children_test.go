package core

import "testing"

func TestReceiverSubscription(t *testing.T) {
	r := NewReceiver(nil, nil)
	var calls int
	attach := func() *Node {
		child := &Node{Input: func(*Packet) { calls++ }}
		return child.WithParent(&r.Node)
	}
	first := attach()
	interval := r.Subscription()
	second := attach()
	first.Close()
	if !r.WriteRTPIfCurrent(&Packet{}, interval) || calls != 1 {
		t.Fatal("continuous subscription lost a packet")
	}
	second.Close()
	if r.Subscription() != 0 || r.WriteRTPIfCurrent(&Packet{}, interval) {
		t.Fatal("idle receiver accepted a packet")
	}
	attach()
	if r.WriteRTPIfCurrent(&Packet{}, interval) || calls != 1 || r.Packets != 1 {
		t.Fatal("stale packet reached the replacement")
	}
	dst := NewReceiver(nil, nil)
	interval = r.Subscription()
	MoveNode(&dst.Node, &r.Node)
	attach()
	if r.WriteRTPIfCurrent(&Packet{}, interval) || !dst.WriteRTPIfCurrent(&Packet{}, dst.Subscription()) || calls != 2 {
		t.Fatal("moving subscribers must invalidate the source interval")
	}
}

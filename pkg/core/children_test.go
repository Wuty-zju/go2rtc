package core

import "testing"

func TestWatchedFanout(t *testing.T) {
	r := NewReceiver(nil, &Codec{})
	target := NewReceiver(nil, &Codec{})
	since, idle := r.WatchChildren()
	if !since.IsZero() {
		t.Fatal("empty receiver is active")
	}
	var a, b int
	first := &Node{Input: func(*Packet) { a++ }}
	second := &Node{Input: func(*Packet) { b++ }}
	r.AppendChild(first)
	<-idle
	since, group := r.WatchChildren()
	r.AppendChild(second)
	r.RemoveChild(first)
	if again, current := r.WatchChildren(); since.IsZero() || current != group || !again.Equal(since) {
		t.Fatal("overlapping readers must share their active interval")
	}
	p := &Packet{}
	if !r.WriteRTPIfCurrent(p, group) || a != 0 || b != 1 {
		t.Fatal("packet missed the remaining reader")
	}
	_, targetIdle := target.WatchChildren()
	MoveNode(&target.Node, &r.Node)
	<-group
	<-targetIdle
	r.AppendChild(first)
	_, next := r.WatchChildren()
	_, moved := target.WatchChildren()
	if next == group || r.WriteRTPIfCurrent(p, group) || target.WriteRTPIfCurrent(p, group) ||
		!r.WriteRTPIfCurrent(p, next) || !target.WriteRTPIfCurrent(p, moved) || a != 1 || b != 2 {
		t.Fatal("old interval crossed a move or rejoin")
	}
	target.RemoveChild(second)
	<-moved
	if target.WriteRTPIfCurrent(p, moved) {
		t.Fatal("idle interval accepted a packet")
	}
}

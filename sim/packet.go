package sim

// Packet is a single queued datagram. Packets are pooled to keep tens of
// millions of simulated packets allocation-free. They form intrusive
// singly-linked lists inside per-flow queues.
type Packet struct {
	FlowID int32
	Dir    Direction
	Len    int // raw IP-level length in bytes (before encapsulation)
	Seq    int64
	Ack    int64
	Flags  uint32
	// TCP/receiver bookkeeping
	TSval    Time  // timestamp echoed on ACKs (when FlagTS set)
	TSecr    Time
	RWnd     int64 // receiver advertised window (download ACKs: clamped by local ctrl)
	SendTime Time  // when the sender handed the packet to its egress
	EnqTime  Time  // when the packet entered the scheduler queue
	Next     *Packet
}

var packetFree []*Packet

// NewPacket obtains a packet from the pool.
func NewPacket() *Packet {
	if n := len(packetFree); n > 0 {
		p := packetFree[n-1]
		packetFree = packetFree[:n-1]
		*p = Packet{}
		return p
	}
	return &Packet{}
}

// Recycle returns the packet and any linked packets to the pool.
func Recycle(p *Packet) {
	for p != nil {
		nxt := p.Next
		p.Next = nil
		packetFree = append(packetFree, p)
		p = nxt
	}
}

func (p *Packet) IsPureACK() bool {
	return p.Flags&FlagPureACK != 0
}

func (p *Packet) HasData() bool {
	// data packets are ACK-only-flag clear in terms of payload: model uses
	// Len to distinguish; a pure ACK is explicitly flagged at creation.
	return p.Flags&FlagPureACK == 0
}

func (p *Packet) ECTCapable() bool { return p.Flags&FlagECT != 0 }
func (p *Packet) MarkedCE() bool   { return p.Flags&FlagCE != 0 }
func (p *Packet) HasECE() bool     { return p.Flags&FlagECE != 0 }

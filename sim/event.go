package sim

// Event type tags.
const (
	EvAppWake  uint8 = iota // sender/application may emit data
	EvRTO                   // retransmit timer fired
	EvDelayACK              // delayed ACK timer fired
	EvLinkFree              // a link finished transmitting
	EvRate                  // bandwidth schedule change
	EvTick                  // stats / control tick
	EvFlowEnd               // flow lifetime ended
)

// Event is a tagged, pooled heap element. Generic fields are reinterpreted per
// type to keep the heap compact.
type Event struct {
	when    Time
	seq     int64 // tie-breaker for FIFO ordering at equal timestamps
	typ     uint8
	flowID  int32
	dir     Direction
	ver     int64 // version guard (RTO/ACK timers)
	heapIdx int
}

var eventFree []*Event

func newEvent(when Time, typ uint8, flowID int32, dir Direction, ver int64) *Event {
	if n := len(eventFree); n > 0 {
		e := eventFree[n-1]
		eventFree = eventFree[:n-1]
		*e = Event{when: when, typ: typ, flowID: flowID, dir: dir, ver: ver}
		return e
	}
	return &Event{when: when, typ: typ, flowID: flowID, dir: dir, ver: ver}
}

// eventHeap implements container/heap.Interface.
type eventHeap struct {
	items []*Event
	seq   int64
}

func (h *eventHeap) Len() int { return len(h.items) }

func (h *eventHeap) Less(i, j int) bool {
	a, b := h.items[i], h.items[j]
	if a.when != b.when {
		return a.when < b.when
	}
	return a.seq < b.seq
}

func (h *eventHeap) Swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
	h.items[i].heapIdx = i
	h.items[j].heapIdx = j
}

func (h *eventHeap) Push(x any) {
	e := x.(*Event)
	e.heapIdx = len(h.items)
	h.items = append(h.items, e)
}

func (h *eventHeap) Pop() any {
	n := len(h.items)
	e := h.items[n-1]
	h.items[n-1] = nil
	h.items = h.items[:n-1]
	return e
}

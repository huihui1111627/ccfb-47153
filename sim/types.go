package sim

// Time is simulation time expressed in nanoseconds of virtual time.
type Time int64

const (
	NS  Time = 1
	US  Time = 1000
	MS  Time = 1000_000
	SEC Time = 1000_000_000
)

func minT(a, b Time) Time {
	if a < b {
		return a
	}
	return b
}

// Direction of a packet relative to the cooperative's uplink router.
type Direction uint8

const (
	Up   Direction = 0 // residents -> internet (uplink)
	Down Direction = 1 // internet -> residents (downlink)
)

// AppKind identifies the traffic class of a flow.
type AppKind uint8

const (
	AppBulk AppKind = iota // batch download / large upload
	AppGame
	AppVideo
	AppWeb
	AppKindCount
)

func (k AppKind) String() string {
	switch k {
	case AppBulk:
		return "bulk"
	case AppGame:
		return "game"
	case AppVideo:
		return "video"
	case AppWeb:
		return "web"
	}
	return "?"
}

// Transport: TCP-like (window + ACK clocked) or UDP-like (fixed app pacing).
type Transport uint8

const (
	TCPLike Transport = 0
	UDPLike Transport = 1
)

// SchedulerMode selects the uplink queuing discipline.
type SchedulerMode uint8

const (
	ModeSmart SchedulerMode = 0 // per-flow DRR + sparse band + CoDel + ACK filter
	ModeFIFO  SchedulerMode = 1 // single FIFO, tail drop
)

func (m SchedulerMode) String() string {
	if m == ModeFIFO {
		return "FIFO"
	}
	return "SMART"
}

// Flag bits carried on packets.
const (
	FlagSYN uint32 = 1 << iota
	FlagFIN
	FlagACK
	FlagECE     // sender-side: receiver saw CE; uplink ACK telling sender to cut window
	FlagCWR     // sender reacted to congestion
	FlagECT     // ECN-capable transport
	FlagCE      // router marked congestion experienced
	FlagPureACK // ACK carrying no data and no options other than plain cumulative ACK
	FlagTS      // carries a timestamp option -> cannot be filtered even if ACK-only
)

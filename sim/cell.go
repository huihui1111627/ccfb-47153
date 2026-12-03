package sim

// The uplink is a fixed-length cell ("小格子") line, similar in spirit to a
// PON/DOCSIS-like framing: every packet gets an encapsulation header and is
// padded out to an integer number of cells. Scheduling decisions must use the
// cell-rounded wire length, never the raw IP packet length.
const (
	CellPayload = 256 // bytes carried by one cell (PON/tunnel-like framing)
	EncapHeader = 16  // encapsulation header added per packet (bytes)
)

// CellCount returns how many cells a packet of rawLen bytes occupies after
// encapsulation and padding.
func CellCount(rawLen int) int {
	n := rawLen + EncapHeader
	c := n / CellPayload
	if n%CellPayload != 0 {
		c++
	}
	return c
}

// WireLen returns the bytes actually transmitted on the line.
func WireLen(rawLen int) int {
	return CellCount(rawLen) * CellPayload
}

// PadWaste returns the padding-only overhead (bytes).
func PadWaste(rawLen int) int {
	return WireLen(rawLen) - rawLen - EncapHeader
}

// WireTime returns the time the packet truly occupies the line at bps.
func WireTime(rawLen int, bps int64) Time {
	return Time(int64(WireLen(rawLen)) * 8 * int64(SEC) / bps)
}

// NaiveTime is what a length-only estimator (ignoring encapsulation and cell
// padding) would predict for the same packet.
func NaiveTime(rawLen int, bps int64) Time {
	return Time(int64(rawLen) * 8 * int64(SEC) / bps)
}

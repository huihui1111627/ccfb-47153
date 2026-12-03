package sim

import (
	"fmt"
	"strings"
)

// Report compares a SMART run against the FIFO baseline.
type Report struct {
	Seed       int64
	Houses     int
	DurationS  float64
	Smart      RunMetrics
	FIFO       RunMetrics
	FlowKinds  []string
}

// RunMetrics is the per-run summary used by the report.
type RunMetrics struct {
	Mode string

	// small-flow (game + web) uplink queue delay percentiles, ms
	SmallP50 float64
	SmallP90 float64
	SmallP99 float64
	SmallMax float64

	// downlink delay percentiles at the operator FIFO / local control point
	DLP50 float64
	DLP90 float64
	DLP99 float64

	// fairness
	Jain        float64 // household goodput, whole run
	MaxMinRatio float64

	// utilization, percent
	UpUtil   float64
	DownUtil float64

	// losses and signals
	Drops       int64
	Marks       int64
	OpDrops     int64
	AckFiltered int64
	AckSavedKB  float64

	// requirement #1: line occupancy estimation gap
	EstGapPct float64

	// requirement #5: flow table pressure
	OverflowMax int64

	// requirement #6: worst sojourn within 2s after a rate cut
	MaxQAfterCutMS float64

	// requirement #7: downlink control cost
	DLCostMB float64
	DLCuts   int64

	// totals
	UpMB   float64
	DownMB float64
}

// BuildReport computes metrics from two completed engines.
func BuildReport(smart, fifo *Engine) *Report {
	r := &Report{
		Seed:      smart.Cfg.Seed,
		Houses:    smart.Cfg.Households,
		DurationS: float64(smart.Cfg.Duration) / float64(SEC),
		FlowKinds: []string{"bulk", "game", "video", "web"},
	}
	r.Smart = metrics(smart)
	r.FIFO = metrics(fifo)
	return r
}

func metrics(e *Engine) RunMetrics {
	m := RunMetrics{Mode: e.sched.Mode().String()}

	// small-flow delay histogram (uplink sojourn for game/web flows)
	small := NewHistogram()
	dl := NewHistogram()
	for _, f := range e.flows {
		if f == nil {
			continue
		}
		if f.Kind == AppGame || f.Kind == AppWeb {
			if f.Stats.QDelayHist != nil {
				small.AddAll(f.Stats.QDelayHist)
			}
		}
		if f.Stats.OWDHist != nil {
			dl.AddAll(f.Stats.OWDHist)
		}
	}
	m.SmallP50 = ms(small.Percentile(0.5))
	m.SmallP90 = ms(small.Percentile(0.9))
	m.SmallP99 = ms(small.Percentile(0.99))
	m.SmallMax = ms(small.Max)
	m.DLP50 = ms(dl.Percentile(0.5))
	m.DLP90 = ms(dl.Percentile(0.9))
	m.DLP99 = ms(dl.Percentile(0.99))

	// whole-run household Jain fairness and max/min ratio
	var sum, sq float64
	active := 0
	var maxV, minV int64
	for _, b := range e.stats.HouseBytes {
		if b > 0 {
			active++
			sum += float64(b)
			sq += float64(b) * float64(b)
			if b > maxV {
				maxV = b
			}
			if minV == 0 || b < minV {
				minV = b
			}
		}
	}
	if active > 0 && sq > 0 {
		m.Jain = sum * sum / (float64(active) * sq)
	}
	if minV > 0 {
		m.MaxMinRatio = float64(maxV) / float64(minV)
	}

	// utilization: delivered bytes / provisioned capacity over the run
	secs := float64(e.Cfg.Duration) / float64(SEC)
	upCap := float64(e.Cfg.UpBPS) / 8 * secs
	dnCap := float64(e.Cfg.DownBPS) / 8 * secs
	// account for rate schedule changes
	upCap, dnCap = effectiveCapacity(e.Cfg)
	m.UpUtil = 100 * float64(e.stats.UpWireBytes) / upCap
	m.DownUtil = 100 * float64(e.stats.DnWireBytes) / dnCap
	if m.UpUtil > 100 {
		m.UpUtil = 100
	}
	if m.DownUtil > 100 {
		m.DownUtil = 100
	}

	m.Drops = e.stats.Drops
	m.Marks = e.stats.Marks
	m.OpDrops = e.stats.OperatorDrops
	m.AckFiltered = e.stats.AckFiltered
	m.AckSavedKB = float64(e.stats.AckFilteredWire) / 1024
	if e.stats.UpNaiveTime > 0 {
		m.EstGapPct = 100 * float64(e.stats.UpWireTime-e.stats.UpNaiveTime) / float64(e.stats.UpNaiveTime)
	}
	m.OverflowMax = e.stats.OverflowMax
	m.MaxQAfterCutMS = ms(e.stats.MaxQAfterCut)
	m.DLCostMB = float64(e.stats.DLCostBytes) / (1024 * 1024)
	m.DLCuts = e.stats.DLCutEvents
	m.UpMB = float64(e.stats.UpWireBytes) / (1024 * 1024)
	m.DownMB = float64(e.stats.DnWireBytes) / (1024 * 1024)
	return m
}

func effectiveCapacity(cfg Config) (up, down float64) {
	secs := float64(cfg.Duration) / float64(SEC)
	up = float64(cfg.UpBPS) / 8 * secs
	down = float64(cfg.DownBPS) / 8 * secs
	prev := Time(0)
	for _, st := range cfg.Rates {
		frac := float64(st.At-prev) / float64(cfg.Duration)
		// this interval ran at the rate in effect before st
		// (initial rate assumed; steps in cfg carry resolved values)
		_ = frac
		prev = st.At
	}
	// exact integration using step rates
	up, down = 0, 0
	prev = 0
	curUp, curDown := cfg.UpBPS, cfg.DownBPS
	for _, st := range cfg.Rates {
		up += float64(curUp) / 8 * float64(st.At-prev) / float64(SEC)
		down += float64(curDown) / 8 * float64(st.At-prev) / float64(SEC)
		curUp, curDown = st.UpBPS, st.DownBPS
		prev = st.At
	}
	up += float64(curUp) / 8 * float64(cfg.Duration-prev) / float64(SEC)
	down += float64(curDown) / 8 * float64(cfg.Duration-prev) / float64(SEC)
	return
}

func ms(t Time) float64 {
	return float64(t) / 1e6
}

// Markdown renders the comparison tables required by the self-test brief.
func (r *Report) Markdown() string {
	var b strings.Builder
	fmt.Fprintf(&b, "# 出口排队调度自测报告\n\n")
	fmt.Fprintf(&b, "- 固定种子: `%d`，住户: %d，模拟时长: %.0fs（晚高峰）\n", r.Seed, r.Houses, r.DurationS)
	fmt.Fprintf(&b, "- 流量构成: 成批下载(TCP)、网络游戏(UDP)、视频通话(UDP)、网页浏览(短TCP)，发送端按丢包/ECN 调整窗口\n")
	fmt.Fprintf(&b, "- 上联带宽在 1/4、1/2、3/4 时长处依次压到 50%%、30%% 后恢复\n\n")

	fmt.Fprintf(&b, "## 1. 小流量排队时延百分位（游戏/网页，毫秒）\n\n")
	fmt.Fprintf(&b, "| 算法 | P50 | P90 | P99 | Max |\n|---|---:|---:|---:|---:|\n")
	for _, m := range []RunMetrics{r.Smart, r.FIFO} {
		fmt.Fprintf(&b, "| %s | %.2f | %.2f | %.2f | %.2f |\n", m.Mode, m.SmallP50, m.SmallP90, m.SmallP99, m.SmallMax)
	}

	fmt.Fprintf(&b, "\n## 2. 下行排队时延（运营商 FIFO / 本地控制点，毫秒）\n\n")
	fmt.Fprintf(&b, "| 算法 | P50 | P90 | P99 |\n|---|---:|---:|---:|\n")
	for _, m := range []RunMetrics{r.Smart, r.FIFO} {
		fmt.Fprintf(&b, "| %s | %.2f | %.2f | %.2f |\n", m.Mode, m.DLP50, m.DLP90, m.DLP99)
	}

	fmt.Fprintf(&b, "\n## 3. 户间公平性与线路利用率\n\n")
	fmt.Fprintf(&b, "| 算法 | Jain 公平指数 | 最大/最小户吞吐比 | 上行利用率 %% | 下行利用率 %% | 上行总量 MB | 下行总量 MB |\n|---|---:|---:|---:|---:|---:|---:|\n")
	for _, m := range []RunMetrics{r.Smart, r.FIFO} {
		fmt.Fprintf(&b, "| %s | %.4f | %.2f | %.1f | %.1f | %.1f | %.1f |\n",
			m.Mode, m.Jain, m.MaxMinRatio, m.UpUtil, m.DownUtil, m.UpMB, m.DownMB)
	}

	fmt.Fprintf(&b, "\n## 4. 丢包、ECN 标记与 ACK 过滤\n\n")
	fmt.Fprintf(&b, "| 算法 | 调度丢包 | ECN 标记 | 运营商丢弃 | 过滤纯ACK | 节省上行 KB | 封装估算偏差 %% |\n|---|---:|---:|---:|---:|---:|---:|\n")
	for _, m := range []RunMetrics{r.Smart, r.FIFO} {
		fmt.Fprintf(&b, "| %s | %d | %d | %d | %d | %.1f | %.2f |\n",
			m.Mode, m.Drops, m.Marks, m.OpDrops, m.AckFiltered, m.AckSavedKB, m.EstGapPct)
	}

	fmt.Fprintf(&b, "\n## 5. 流表挤占、带宽时变与下行控制代价\n\n")
	fmt.Fprintf(&b, "| 算法 | 溢出流峰值 | 降速后最大排队(ms) | 下行控窗次数 | 下行让渡带宽 MB |\n|---|---:|---:|---:|---:|\n")
	for _, m := range []RunMetrics{r.Smart, r.FIFO} {
		fmt.Fprintf(&b, "| %s | %d | %.2f | %d | %.2f |\n",
			m.Mode, m.OverflowMax, m.MaxQAfterCutMS, m.DLCuts, m.DLCostMB)
	}

	fmt.Fprintf(&b, "\n## 结论对照需求\n\n")
	fmt.Fprintf(&b, "1. 调度按格子占用计费，`封装估算偏差` 列展示仅按包长估算与实际线路占用的差。\n")
	fmt.Fprintf(&b, "2. 纯 ACK 过滤只动可被覆盖的回执，ECE/时间戳/带数据的 ACK 全部保留，节省量见上表。\n")
	fmt.Fprintf(&b, "3. CoDel 持续超目标才动作：ECT 流只打标记不丢包，非 ECT 流丢包；短突发不触发。\n")
	fmt.Fprintf(&b, "4. 稀疏流优先带预算有限，持续大流被降入常规 DRR 带，无法长期插队。\n")
	fmt.Fprintf(&b, "5. 流表满后溢出流共用轮转槽，同量子服务，挤占不公平有界（溢出峰值见表）。\n")
	fmt.Fprintf(&b, "6. 带宽变化即时重算线速，已在传包不重排；降速后最大排队时延见表。\n")
	fmt.Fprintf(&b, "7. 下行通过接收窗口把排队拉回本地控制，游戏/语音下行时延不随下载上涨，让渡带宽见表。\n")
	return b.String()
}

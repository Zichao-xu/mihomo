package outboundgroup

import (
	"sync"
	"time"

	"github.com/metacubex/mihomo/tunnel/statistic"
)

// Real traffic as a free speed test: every few seconds the download bytes of all open
// connections are summed per leaf proxy. A window that moved enough data gives a rate
// that the proxy can at least do. measureShared takes it instead of downloading when it
// reached the proxy's last tested speed; a lower rate may only mean little demand, so
// it is ignored.
const (
	throughputPassivePeriod = 5 * time.Second
	// a window must move this much to count, small transfers say nothing about capacity
	throughputPassiveMinBytes = 2 << 20
	// percent of the last tested speed real traffic must reach to replace a test
	throughputPassivePercent = 90
)

type passiveResult struct {
	speed uint64
	at    time.Time
}

var (
	throughputPassiveOnce sync.Once
	throughputPassiveMu   sync.Mutex
	throughputPassive     = map[string]passiveResult{} // best recent rate per proxy
)

func startThroughputPassive() {
	throughputPassiveOnce.Do(func() {
		go passiveLoop(statistic.DefaultManager, throughputPassivePeriod)
	})
}

type connSource interface {
	Range(func(c statistic.Tracker) bool)
}

func passiveLoop(m connSource, period time.Duration) {
	last := map[string]int64{} // connection id -> download total seen
	lastAt := time.Now()
	ticker := time.NewTicker(period)
	defer ticker.Stop()
	for range ticker.C {
		now := time.Now()
		last = passiveSample(m, last, now.Sub(lastAt), now)
		lastAt = now
	}
}

// passiveSample adds up per-proxy download since the previous sample and records rates
// of windows that moved enough data. It returns the totals to compare against next time.
func passiveSample(m connSource, last map[string]int64, elapsed time.Duration, now time.Time) map[string]int64 {
	seen := make(map[string]int64, len(last))
	perProxy := map[string]int64{}
	m.Range(func(c statistic.Tracker) bool {
		info := c.Info()
		if info == nil || len(info.Chain) == 0 {
			return true
		}
		total := info.DownloadTotal.Load()
		seen[c.ID()] = total
		if prev, ok := last[c.ID()]; ok && total > prev {
			perProxy[info.Chain[0]] += total - prev
		}
		return true
	})
	if elapsed <= 0 {
		return seen
	}

	throughputPassiveMu.Lock()
	defer throughputPassiveMu.Unlock()
	for name, bytes := range perProxy {
		if bytes < throughputPassiveMinBytes {
			continue
		}
		rate := uint64(float64(bytes) / elapsed.Seconds())
		// keep the best rate until it is consumed or grows stale
		if p, ok := throughputPassive[name]; ok && now.Sub(p.at) < time.Hour && p.speed >= rate {
			continue
		}
		throughputPassive[name] = passiveResult{speed: rate, at: now}
	}
	for name, p := range throughputPassive {
		if now.Sub(p.at) > throughputCacheTTL {
			delete(throughputPassive, name)
		}
	}
	return seen
}

// passiveSince returns the best real-traffic rate of a proxy recorded after since.
func passiveSince(name string, since time.Time) (passiveResult, bool) {
	throughputPassiveMu.Lock()
	defer throughputPassiveMu.Unlock()
	p, ok := throughputPassive[name]
	return p, ok && p.at.After(since)
}

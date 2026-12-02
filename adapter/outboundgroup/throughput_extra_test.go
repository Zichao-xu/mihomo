package outboundgroup

import (
	"bytes"
	"io"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel/statistic"
)

// slowStartReader hands out the first warm-up bytes slowly, the rest fast.
type slowStartReader struct {
	r    io.Reader
	read int
}

func (s *slowStartReader) Read(p []byte) (int, error) {
	if len(p) > 32<<10 {
		p = p[:32<<10]
	}
	if s.read < throughputWarmupBytes {
		time.Sleep(40 * time.Millisecond) // ~0.8MB/s during the ramp
	} else {
		time.Sleep(2 * time.Millisecond) // ~16MB/s steady
	}
	n, err := s.r.Read(p)
	s.read += n
	return n, err
}

func TestMeasureBodySkipsWarmup(t *testing.T) {
	body := &slowStartReader{r: bytes.NewReader(make([]byte, 2<<20))}
	speed, err := measureBody(body, 2<<20)
	if err != nil {
		t.Fatal(err)
	}
	// whole-transfer rate would be ~3.5MB/s, the steady part is several times that
	if speed < 7_000_000 {
		t.Fatalf("warm-up not skipped, got %d B/s", speed)
	}

	// too little after the warm-up: falls back to the whole transfer
	small := &slowStartReader{r: bytes.NewReader(make([]byte, 100<<10))}
	if speed, _ := measureBody(small, 1<<20); speed == 0 {
		t.Fatalf("expect a whole-transfer rate for a small body")
	}
}

func TestLatencyJump(t *testing.T) {
	h := func(delays ...uint16) []C.DelayHistory {
		out := make([]C.DelayHistory, len(delays))
		for i, d := range delays {
			out[i] = C.DelayHistory{Delay: d}
		}
		return out
	}
	cases := []struct {
		name string
		hist []C.DelayHistory
		want bool
	}{
		{"failed", h(100, 100, 100, 0), true},
		{"steady", h(100, 110, 95, 120), false},
		{"ratio but small", h(20, 22, 21, 40), false},              // +19ms only
		{"absolute but small ratio", h(300, 310, 305, 400), false}, // x1.3
		{"jump", h(100, 110, 105, 260), true},
		{"too little history", h(100, 400), false},
	}
	for _, c := range cases {
		if got := latencyJump(c.hist); got != c.want {
			t.Errorf("%s: got %v want %v", c.name, got, c.want)
		}
	}
}

func TestSlowProxies(t *testing.T) {
	throughputHistoryMu.Lock()
	throughputHistory = map[throughputCacheKey][]SpeedSample{}
	throughputHistoryMu.Unlock()

	tt := newTestTester(throughputOption{url: "http://slow", timeout: time.Second, maxBytes: 1})
	tt.speeds = map[string]uint64{"fast": 1000, "slow": 300, "flaky": 300, "new": 100}
	rec := func(name string, speeds ...uint64) {
		key := throughputCacheKey{proxy: name, url: tt.url, timeout: tt.timeout, maxBytes: tt.maxBytes}
		for _, s := range speeds {
			recordThroughputHistory(key, SpeedSample{Time: time.Now(), Speed: s})
		}
	}
	rec("fast", 900, 1000, 1000)
	rec("slow", 300, 200, 300)
	rec("flaky", 300, 0, 300) // a failure keeps it in normal rotation
	rec("new", 100)           // not enough samples yet

	proxies := []C.Proxy{namedDirect("fast"), namedDirect("slow"), namedDirect("flaky"), namedDirect("new")}
	slow := tt.slowProxies(proxies)
	if !slow["slow"] || slow["fast"] || slow["flaky"] || slow["new"] {
		t.Fatalf("unexpected slow set %v", slow)
	}
}

type fakeTracker struct {
	statistic.Tracker
	id   string
	info *statistic.TrackerInfo
}

func (f *fakeTracker) ID() string                   { return f.id }
func (f *fakeTracker) Info() *statistic.TrackerInfo { return f.info }

type fakeConns []*fakeTracker

func (f fakeConns) Range(fn func(c statistic.Tracker) bool) {
	for _, c := range f {
		if !fn(c) {
			return
		}
	}
}

func TestPassiveSampleAndReuse(t *testing.T) {
	throughputPassiveMu.Lock()
	throughputPassive = map[string]passiveResult{}
	throughputPassiveMu.Unlock()

	mk := func(id, proxy string, total int64) *fakeTracker {
		info := &statistic.TrackerInfo{Chain: C.Chain{proxy, "group"}}
		info.DownloadTotal.Store(total)
		return &fakeTracker{id: id, info: info}
	}
	start := time.Now()
	last := passiveSample(fakeConns{mk("1", "a", 0), mk("2", "a", 0), mk("3", "b", 0)}, nil, time.Second, start)
	// in 1s: a moves 3MB over two connections, b only 1MB
	now := start.Add(time.Second)
	passiveSample(fakeConns{mk("1", "a", 2<<20), mk("2", "a", 1<<20), mk("3", "b", 1<<20)}, last, time.Second, now)

	if p, ok := passiveSince("a", start); !ok || p.speed != 3<<20 {
		t.Fatalf("expect a at 3MB/s, got %+v %v", p, ok)
	}
	if _, ok := passiveSince("b", start); ok {
		t.Fatalf("b moved too little to count")
	}
	if _, ok := passiveSince("a", now); ok {
		t.Fatalf("a result is not newer than its own time")
	}

	// measureShared takes real traffic instead of downloading when it reached the last
	// tested speed; the test url is unreachable, so a download would give 0
	throughputMu.Lock()
	throughputCache = map[throughputCacheKey]throughputResult{}
	throughputMu.Unlock()
	tt := newTestTester(throughputOption{url: "http://127.0.0.1:1/", timeout: 100 * time.Millisecond, maxBytes: 1 << 20})
	key := throughputCacheKey{proxy: "a", url: tt.url, timeout: tt.timeout, maxBytes: tt.maxBytes}
	throughputCache[key] = throughputResult{speed: 3 << 20, at: start.Add(-time.Hour)}
	if got := tt.measureShared(namedDirect("a"), time.Minute); got != 3<<20 {
		t.Fatalf("expect real traffic rate reused, got %d", got)
	}

	// last test said 10MB/s: 3MB/s of real traffic may just be little demand, so test
	throughputCache[key] = throughputResult{speed: 10 << 20, at: start.Add(-time.Hour)}
	if got := tt.measureShared(namedDirect("a"), time.Minute); got != 0 {
		t.Fatalf("expect a real test (0 on unreachable url), got %d", got)
	}
}

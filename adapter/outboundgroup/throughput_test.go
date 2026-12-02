package outboundgroup

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/adapter/outbound"
	C "github.com/metacubex/mihomo/constant"
)

func newTestTester(opt throughputOption) *throughputTester {
	ctx, cancel := context.WithCancel(context.Background())
	return &throughputTester{throughputOption: opt, ctx: ctx, cancel: cancel, speeds: map[string]uint64{}}
}

func namedDirect(name string) C.Proxy {
	return adapter.NewProxy(outbound.NewDirectWithOption(outbound.DirectOption{BasicOption: outbound.BasicOption{}, Name: name}))
}

func TestThroughputPick(t *testing.T) {
	a, b, c := namedDirect("a"), namedDirect("b"), namedDirect("c")
	proxies := []C.Proxy{a, b, c}
	tt := newTestTester(throughputOption{tolerance: 10})

	if p := tt.pick(proxies, "", nil); p != nil {
		t.Fatalf("expect nil without results, got %s", p.Name())
	}

	tt.speeds = map[string]uint64{"a": 100, "b": 500, "c": 0}
	if p := tt.pick(proxies, "", nil); p == nil || p.Name() != "b" {
		t.Fatalf("expect b, got %v", p)
	}

	// a falls within 10% of b, delay decides; both unknown so the first in order wins
	tt.speeds = map[string]uint64{"a": 460, "b": 500}
	if p := tt.pick(proxies, "", nil); p == nil || p.Name() != "a" {
		t.Fatalf("expect a by tie-break, got %v", p)
	}
}

type fakeDelayProxy struct {
	C.Proxy
	delay uint16
	dead  bool
}

func (f *fakeDelayProxy) LastDelayForTestUrl(string) uint16 { return f.delay }
func (f *fakeDelayProxy) AliveForTestUrl(string) bool       { return !f.dead }

func TestThroughputPickSticky(t *testing.T) {
	a := &fakeDelayProxy{Proxy: namedDirect("a"), delay: 50}
	b := &fakeDelayProxy{Proxy: namedDirect("b"), delay: 80}
	c := &fakeDelayProxy{Proxy: namedDirect("c"), delay: 10}
	proxies := []C.Proxy{a, b, c}
	tt := newTestTester(throughputOption{tolerance: 10})
	tt.speeds = map[string]uint64{"a": 500, "b": 470, "c": 100}

	// no current: lowest latency within the tier
	cur := tt.pick(proxies, "", nil)
	if cur == nil || cur.Name() != "a" {
		t.Fatalf("expect a, got %v", cur)
	}

	// b becomes lower latency but a is still in the tier: keep a
	b.delay = 20
	if p := tt.pick(proxies, "", cur); p.Name() != "a" {
		t.Fatalf("expect sticky a, got %s", p.Name())
	}

	// current b stays even though a is both faster and lower latency, as long as b is in the tier
	b.delay, a.delay = 80, 30
	if p := tt.pick(proxies, "", b); p.Name() != "b" {
		t.Fatalf("expect sticky b, got %s", p.Name())
	}

	// b drops out of the tier: reselect
	tt.speeds["b"] = 300
	if p := tt.pick(proxies, "", b); p.Name() != "a" {
		t.Fatalf("expect a after b dropped out, got %s", p.Name())
	}

	// a dies: reselect among the rest
	a.dead = true
	tt.speeds["b"] = 470
	if p := tt.pick(proxies, "", a); p.Name() != "b" {
		t.Fatalf("expect b after a died, got %s", p.Name())
	}

	// current not in the group any more: reselect
	if p := tt.pick(proxies, "", namedDirect("gone")); p.Name() != "b" {
		t.Fatalf("expect b for removed current, got %s", p.Name())
	}
}

func TestThroughputHistory(t *testing.T) {
	throughputHistoryMu.Lock()
	throughputHistory = map[throughputCacheKey][]SpeedSample{}
	throughputHistoryMu.Unlock()

	tt := newTestTester(throughputOption{url: "http://h", timeout: time.Second, maxBytes: 1})
	key := throughputCacheKey{proxy: "a", url: tt.url, timeout: tt.timeout, maxBytes: tt.maxBytes}
	base := time.Now()
	for i := 0; i < throughputHistoryLen+5; i++ {
		recordThroughputHistory(key, SpeedSample{Time: base.Add(time.Duration(i) * time.Minute), Speed: uint64(i)})
	}

	h := tt.history([]string{"a", "b"})
	if _, ok := h["b"]; ok {
		t.Fatalf("b has no history")
	}
	if len(h["a"]) != throughputHistoryLen {
		t.Fatalf("expect %d samples, got %d", throughputHistoryLen, len(h["a"]))
	}
	if h["a"][0].Speed != 5 || h["a"][throughputHistoryLen-1].Speed != uint64(throughputHistoryLen+4) {
		t.Fatalf("expect the most recent samples oldest first, got %v", h["a"])
	}

	// a group with different test parameters doesn't see it
	other := newTestTester(throughputOption{url: "http://other", timeout: time.Second, maxBytes: 1})
	if len(other.history([]string{"a"})) != 0 {
		t.Fatalf("history leaked across test parameters")
	}
}

func TestThroughputMeasure(t *testing.T) {
	chunk := strings.Repeat("x", 64*1024)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// ~6.4MB/s for 2 seconds, longer than the test timeout
		for i := 0; i < 200; i++ {
			if _, err := w.Write([]byte(chunk)); err != nil {
				return
			}
			w.(http.Flusher).Flush()
			time.Sleep(10 * time.Millisecond)
		}
	}))
	defer srv.Close()

	tt := newTestTester(throughputOption{url: srv.URL, timeout: 500 * time.Millisecond, maxBytes: 100 << 20})
	start := time.Now()
	speed, err := tt.measure(namedDirect("direct"))
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("timeout not honored: %v", elapsed)
	}
	if speed < 2_000_000 || speed > 10_000_000 {
		t.Fatalf("unexpected speed %d B/s (err %v)", speed, err)
	}

	// byte cap stops early
	tt.maxBytes = 256 * 1024
	tt.timeout = 5 * time.Second
	start = time.Now()
	if speed, _ = tt.measure(namedDirect("direct")); speed == 0 || time.Since(start) > time.Second {
		t.Fatalf("byte cap not honored: speed %d, %v", speed, time.Since(start))
	}
}

func TestThroughputSharedSerialAndCached(t *testing.T) {
	throughputMu.Lock()
	throughputCache = map[throughputCacheKey]throughputResult{}
	throughputMu.Unlock()

	var active, maxActive, total int32
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		active++
		total++
		if active > maxActive {
			maxActive = active
		}
		mu.Unlock()
		_, _ = w.Write([]byte(strings.Repeat("x", 64*1024)))
		time.Sleep(50 * time.Millisecond)
		mu.Lock()
		active--
		mu.Unlock()
	}))
	defer srv.Close()

	opt := throughputOption{url: srv.URL, timeout: time.Second, maxBytes: 1 << 20, interval: time.Hour}
	proxies := []C.Proxy{namedDirect("p1"), namedDirect("p2"), namedDirect("p3")}

	var wg sync.WaitGroup
	for g := 0; g < 3; g++ {
		tt := newTestTester(opt)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, p := range proxies {
				if tt.measureShared(p, opt.interval/2) == 0 {
					t.Errorf("zero speed for %s", p.Name())
				}
			}
		}()
	}
	wg.Wait()

	if maxActive != 1 {
		t.Fatalf("tests ran concurrently: max %d", maxActive)
	}
	if total != int32(len(proxies)) {
		t.Fatalf("expect %d downloads shared by all groups, got %d", len(proxies), total)
	}

	// a group with a different test url must not reuse results
	other := newTestTester(throughputOption{url: srv.URL + "/other", timeout: time.Second, maxBytes: 1 << 20, interval: time.Hour})
	other.measureShared(proxies[0], time.Hour)
	if total != int32(len(proxies))+1 {
		t.Fatalf("different params should measure again, total %d", total)
	}
}

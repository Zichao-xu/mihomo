package outboundgroup

import (
	"context"
	"io"
	"net"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/common/singledo"
	"github.com/metacubex/mihomo/component/ca"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"

	"github.com/metacubex/http"
)

const (
	defaultThroughputURL       = "https://speed.cloudflare.com/__down?bytes=10000000"
	defaultThroughputTimeout   = 3 * time.Second
	defaultThroughputInterval  = time.Hour
	defaultThroughputMaxBytes  = 10_000_000
	defaultThroughputTolerance = 10
	throughputDialTimeout      = 5 * time.Second
	throughputStartupDelay     = 30 * time.Second

	defaultThroughputActiveInterval = 10 * time.Minute
	defaultThroughputSlowInterval   = 4 * time.Hour

	// the first bytes of a download ride TCP slow start; skip them so a short test
	// measures the steady rate instead of the ramp-up
	throughputWarmupBytes = 256 << 10
	// below this many measured bytes after the warm-up, fall back to the whole transfer
	throughputMinMeasuredBytes = 64 << 10

	// a node whose last tests all stay under this share of the group's fastest is
	// out of the race, test it at the slow interval only
	throughputSlowPercent = 50
	throughputSlowSamples = 3

	// latency watch on the current node: re-measure its speed when its latency test
	// fails or jumps above the recent median by both ratio and absolute amount
	throughputWatchPeriod      = 30 * time.Second
	throughputWatchCooldown    = 5 * time.Minute
	throughputLatencyJumpRatio = 1.5
	throughputLatencyJumpMs    = 50
)

// All groups share one lock so only one speed test runs at a time process-wide,
// and share results so a proxy in several groups is downloaded once per round.
var (
	throughputMu    sync.Mutex
	throughputCache = map[throughputCacheKey]throughputResult{}

	// history has its own lock, throughputMu is held for the whole download
	throughputHistoryMu sync.RWMutex
	throughputHistory   = map[throughputCacheKey][]SpeedSample{}
)

const (
	throughputCacheTTL   = 24 * time.Hour
	throughputHistoryLen = 48
)

// SpeedSample is one speed test result, Speed is bytes per second and 0 means failed.
type SpeedSample struct {
	Time  time.Time `json:"time"`
	Speed uint64    `json:"speed"`
}

type throughputCacheKey struct {
	proxy    string
	url      string
	timeout  time.Duration
	maxBytes int64
}

type throughputResult struct {
	speed uint64
	at    time.Time
}

type throughputOption struct {
	url            string
	timeout        time.Duration
	interval       time.Duration // full round over every proxy
	activeInterval time.Duration // the proxy new connections go to, negative disables
	slowInterval   time.Duration // proxies far behind the fastest
	maxBytes       int64
	tolerance      int // percent
}

// throughputTester measures download speed of every proxy in a group one by one,
// so url-test can pick the fastest proxy instead of the lowest latency one.
// It must not reference the owning URLTest, otherwise the finalizer never runs.
type throughputTester struct {
	throughputOption
	ctx        context.Context
	cancel     context.CancelFunc
	gb         *GroupBase
	fastSingle *singledo.Single[C.Proxy]
	lazy       bool
	testUrl    string
	lastTouch  atomic.TypedValue[time.Time]
	running    atomic.Bool
	current    atomic.TypedValue[string] // proxy new connections go to

	// latency watch state, only touched by the loop goroutine
	watchSeen    time.Time
	watchLastHit time.Time

	mu       sync.RWMutex
	speeds   map[string]uint64 // bytes per second, 0 means failed
	lastTest time.Time
}

func newThroughputTester(opt throughputOption, gb *GroupBase, fastSingle *singledo.Single[C.Proxy], lazy bool, testUrl string) *throughputTester {
	if opt.url == "" {
		opt.url = defaultThroughputURL
	}
	if opt.timeout <= 0 {
		opt.timeout = defaultThroughputTimeout
	}
	if opt.interval <= 0 {
		opt.interval = defaultThroughputInterval
	}
	if opt.maxBytes <= 0 {
		opt.maxBytes = defaultThroughputMaxBytes
	}
	if opt.tolerance < 0 || opt.tolerance >= 100 {
		opt.tolerance = defaultThroughputTolerance
	}
	if opt.activeInterval == 0 {
		opt.activeInterval = defaultThroughputActiveInterval
	}
	if opt.slowInterval <= 0 {
		opt.slowInterval = defaultThroughputSlowInterval
	}
	ctx, cancel := context.WithCancel(context.Background())
	t := &throughputTester{
		throughputOption: opt,
		ctx:              ctx,
		cancel:           cancel,
		gb:               gb,
		fastSingle:       fastSingle,
		lazy:             lazy,
		testUrl:          testUrl,
		speeds:           map[string]uint64{},
	}
	startThroughputPassive()
	go t.loop()
	return t
}

func (t *throughputTester) touch() {
	t.lastTouch.Store(time.Now())
}

func (t *throughputTester) close() {
	t.cancel()
}

// setCurrent records the proxy new connections go to, for the active and watch tests.
func (t *throughputTester) setCurrent(name string) {
	t.current.Store(name)
}

func (t *throughputTester) name() string {
	if t.gb == nil {
		return ""
	}
	return t.gb.Name()
}

func (t *throughputTester) used(within time.Duration) bool {
	return !t.lazy || time.Since(t.lastTouch.Load()) < within
}

func (t *throughputTester) loop() {
	select {
	case <-time.After(throughputStartupDelay):
	case <-t.ctx.Done():
		return
	}
	t.check()

	ticker := time.NewTicker(t.interval)
	defer ticker.Stop()

	// a nil channel never fires, so a disabled active test simply never runs
	var activeC <-chan time.Time
	if t.activeInterval > 0 && t.activeInterval < t.interval {
		active := time.NewTicker(t.activeInterval)
		defer active.Stop()
		activeC = active.C
	}

	watch := time.NewTicker(throughputWatchPeriod)
	defer watch.Stop()

	for {
		select {
		case <-ticker.C:
			if t.used(t.interval) {
				t.check()
			} else {
				log.Debugln("[Throughput] %s skip once because we are lazy", t.gb.Name())
			}
		case <-activeC:
			if t.used(t.activeInterval) {
				t.refreshCurrent(t.activeInterval/2, "active")
			}
		case <-watch.C:
			if t.used(t.interval) && t.latencyJumped() {
				t.refreshCurrent(0, "latency watch")
			}
		case <-t.ctx.Done():
			return
		}
	}
}

// refreshCurrent measures only the proxy new connections go to and updates the pick.
func (t *throughputTester) refreshCurrent(maxAge time.Duration, reason string) {
	name := t.current.Load()
	if name == "" || t.running.Load() {
		return
	}
	var proxy C.Proxy
	for _, p := range t.gb.GetProxies(false) {
		if p.Name() == name {
			proxy = p
			break
		}
	}
	if proxy == nil {
		return
	}

	speed := t.measureShared(proxy, maxAge)
	if t.ctx.Err() != nil {
		return
	}
	t.mu.Lock()
	old, had := t.speeds[name]
	speeds := make(map[string]uint64, len(t.speeds))
	for k, v := range t.speeds {
		speeds[k] = v
	}
	speeds[name] = speed
	t.speeds = speeds
	t.mu.Unlock()
	t.fastSingle.Reset()

	if !had || old != speed {
		log.Infoln("[Throughput] %s %s (%s): %s -> %s", t.gb.Name(), name, reason, formatMbps(old), formatMbps(speed))
	}
}

// latencyJumped reports whether the newest latency test of the current proxy failed
// or rose well above its recent median, at most once per cooldown.
func (t *throughputTester) latencyJumped() bool {
	name := t.current.Load()
	if name == "" || time.Since(t.watchLastHit) < throughputWatchCooldown {
		return false
	}
	var proxy C.Proxy
	for _, p := range t.gb.GetProxies(false) {
		if p.Name() == name {
			proxy = p
			break
		}
	}
	if proxy == nil {
		return false
	}
	history := proxy.DelayHistoryForTestUrl(t.testUrl)
	if len(history) == 0 {
		return false
	}
	last := history[len(history)-1]
	if !last.Time.After(t.watchSeen) {
		return false
	}
	t.watchSeen = last.Time

	if latencyJump(history) {
		t.watchLastHit = time.Now()
		return true
	}
	return false
}

// latencyJump: the last test failed, or it is both ratio and absolute amount above the
// median of the tests before it (failed ones excluded).
func latencyJump(history []C.DelayHistory) bool {
	last := history[len(history)-1]
	if last.Delay == 0 {
		return true
	}
	prev := make([]int, 0, len(history)-1)
	for _, h := range history[:len(history)-1] {
		if h.Delay > 0 {
			prev = append(prev, int(h.Delay))
		}
	}
	if len(prev) < 3 {
		return false
	}
	sort.Ints(prev)
	median := prev[len(prev)/2]
	return float64(last.Delay) > float64(median)*throughputLatencyJumpRatio &&
		int(last.Delay)-median > throughputLatencyJumpMs
}

// check tests proxies sequentially, parallel tests would share the uplink and distort results.
func (t *throughputTester) check() {
	if !t.running.CompareAndSwap(false, true) {
		return
	}
	defer t.running.Store(false)

	proxies := t.gb.GetProxies(false)
	slow := t.slowProxies(proxies)
	log.Infoln("[Throughput] %s start testing %d proxies (%d slow)", t.gb.Name(), len(proxies), len(slow))
	speeds := make(map[string]uint64, len(proxies))
	for _, proxy := range proxies {
		if t.ctx.Err() != nil {
			return
		}
		maxAge := t.interval / 2
		if slow[proxy.Name()] {
			maxAge = t.slowInterval
		}
		speeds[proxy.Name()] = t.measureShared(proxy, maxAge)
	}
	if t.ctx.Err() != nil {
		return
	}

	t.mu.Lock()
	t.speeds = speeds
	t.lastTest = time.Now()
	t.mu.Unlock()
	t.fastSingle.Reset()

	log.Infoln("[Throughput] %s done, top: %s", t.gb.Name(), topSpeeds(speeds, 3))
}

// slowProxies returns proxies whose last few tests all stayed far behind the fastest
// proxy of the group; failed tests don't count, so a failing proxy keeps being retried.
func (t *throughputTester) slowProxies(proxies []C.Proxy) map[string]bool {
	t.mu.RLock()
	var maxSpeed uint64
	for _, s := range t.speeds {
		if s > maxSpeed {
			maxSpeed = s
		}
	}
	t.mu.RUnlock()
	slow := map[string]bool{}
	if maxSpeed == 0 {
		return slow
	}
	limit := maxSpeed * throughputSlowPercent / 100

	names := make([]string, 0, len(proxies))
	for _, p := range proxies {
		names = append(names, p.Name())
	}
	for name, h := range t.history(names) {
		if len(h) < throughputSlowSamples {
			continue
		}
		isSlow := true
		for _, sample := range h[len(h)-throughputSlowSamples:] {
			if sample.Speed == 0 || sample.Speed >= limit {
				isSlow = false
				break
			}
		}
		slow[name] = isSlow
	}
	return slow
}

// measureShared reuses a result measured by any group within maxAge (0 forces a test),
// then real traffic that reached the proxy's known speed since the last test, otherwise
// measures under the global lock and publishes the result.
func (t *throughputTester) measureShared(proxy C.Proxy, maxAge time.Duration) uint64 {
	throughputMu.Lock()
	defer throughputMu.Unlock()

	key := throughputCacheKey{proxy: proxy.Name(), url: t.url, timeout: t.timeout, maxBytes: t.maxBytes}
	cached, ok := throughputCache[key]
	if ok && maxAge > 0 && time.Since(cached.at) < maxAge {
		return cached.speed
	}
	if t.ctx.Err() != nil {
		return 0
	}

	var speed uint64
	now := time.Now()
	if p, fresh := passiveSince(proxy.Name(), cached.at); fresh && maxAge > 0 && ok && p.speed*100 >= cached.speed*throughputPassivePercent {
		// real downloads already ran at least about as fast as the last test showed:
		// that is a measurement, no need to spend traffic on another one
		speed, now = p.speed, p.at
		log.Debugln("[Throughput] %s %s: taken from real traffic %s", t.name(), proxy.Name(), formatMbps(speed))
	} else {
		var err error
		speed, err = t.measure(proxy)
		if err != nil {
			log.Debugln("[Throughput] %s %s: %v", t.name(), proxy.Name(), err)
		}
		now = time.Now()
	}
	for k, r := range throughputCache {
		if now.Sub(r.at) > throughputCacheTTL {
			delete(throughputCache, k)
		}
	}
	throughputCache[key] = throughputResult{speed: speed, at: now}
	recordThroughputHistory(key, SpeedSample{Time: now, Speed: speed})
	return speed
}

func recordThroughputHistory(key throughputCacheKey, sample SpeedSample) {
	throughputHistoryMu.Lock()
	defer throughputHistoryMu.Unlock()
	h := append(throughputHistory[key], sample)
	if len(h) > throughputHistoryLen {
		h = append([]SpeedSample(nil), h[len(h)-throughputHistoryLen:]...)
	}
	throughputHistory[key] = h
	for k, v := range throughputHistory {
		if len(v) > 0 && sample.Time.Sub(v[len(v)-1].Time) > throughputCacheTTL {
			delete(throughputHistory, k)
		}
	}
}

// history returns the recent speed tests of the given proxies, oldest first.
func (t *throughputTester) history(names []string) map[string][]SpeedSample {
	throughputHistoryMu.RLock()
	defer throughputHistoryMu.RUnlock()
	out := make(map[string][]SpeedSample, len(names))
	for _, name := range names {
		key := throughputCacheKey{proxy: name, url: t.url, timeout: t.timeout, maxBytes: t.maxBytes}
		if h := throughputHistory[key]; len(h) > 0 {
			out[name] = append([]SpeedSample(nil), h...)
		}
	}
	return out
}

func (t *throughputTester) measure(proxy C.Proxy) (uint64, error) {
	tlsConfig, err := ca.GetTLSConfig(ca.Option{})
	if err != nil {
		return 0, err
	}
	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			var metadata C.Metadata
			if err := metadata.SetRemoteAddress(addr); err != nil {
				return nil, err
			}
			return proxy.DialContext(ctx, &metadata)
		},
		TLSHandshakeTimeout: throughputDialTimeout,
		TLSClientConfig:     tlsConfig,
		DisableKeepAlives:   true,
	}
	defer transport.CloseIdleConnections()

	ctx, cancel := context.WithTimeout(t.ctx, throughputDialTimeout+t.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, t.url, nil)
	if err != nil {
		return 0, err
	}

	resp, err := (&http.Client{Transport: transport}).Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	// latency is covered by url-test itself, only count the transfer phase
	timer := time.AfterFunc(t.timeout, cancel)
	defer timer.Stop()
	return measureBody(resp.Body, t.maxBytes)
}

// measureBody reads up to maxBytes and returns the steady rate after the warm-up bytes,
// or the whole-transfer rate when too little arrived after the warm-up.
func measureBody(body io.Reader, maxBytes int64) (uint64, error) {
	buf := make([]byte, 32<<10)
	start := time.Now()
	var total, markBytes int64
	var markTime time.Time
	var err error
	for total < maxBytes {
		want := int64(len(buf))
		if rest := maxBytes - total; rest < want {
			want = rest
		}
		var n int
		n, err = body.Read(buf[:want])
		total += int64(n)
		if markTime.IsZero() && total >= throughputWarmupBytes {
			markTime, markBytes = time.Now(), total
		}
		if err != nil {
			break
		}
	}
	if err == io.EOF {
		err = nil
	}
	now := time.Now()
	if !markTime.IsZero() && total-markBytes >= throughputMinMeasuredBytes {
		if d := now.Sub(markTime); d > 0 {
			return uint64(float64(total-markBytes) / d.Seconds()), nil
		}
	}
	if total == 0 {
		return 0, err
	}
	d := now.Sub(start)
	if d <= 0 {
		return 0, err
	}
	return uint64(float64(total) / d.Seconds()), nil
}

func (t *throughputTester) speedOf(name string) uint64 {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.speeds[name]
}

// pick returns the fastest alive proxy; among proxies whose speed is within
// tolerance percent of the fastest, the lowest latency one wins.
// The current proxy is kept as long as it is alive and still within tolerance,
// so latency jitter inside the same tier doesn't move new connections around.
// It returns nil when there is no usable result yet, so caller can fall back to latency.
func (t *throughputTester) pick(proxies []C.Proxy, testUrl string, current C.Proxy) C.Proxy {
	t.mu.RLock()
	defer t.mu.RUnlock()

	var maxSpeed uint64
	for _, proxy := range proxies {
		if !proxy.AliveForTestUrl(testUrl) {
			continue
		}
		if s := t.speeds[proxy.Name()]; s > maxSpeed {
			maxSpeed = s
		}
	}
	if maxSpeed == 0 {
		return nil
	}

	floor := maxSpeed * uint64(100-t.tolerance) / 100
	var best C.Proxy
	for _, proxy := range proxies {
		if !proxy.AliveForTestUrl(testUrl) || t.speeds[proxy.Name()] < floor {
			continue
		}
		if current != nil && proxy.Name() == current.Name() {
			return proxy
		}
		if best == nil || proxy.LastDelayForTestUrl(testUrl) < best.LastDelayForTestUrl(testUrl) {
			best = proxy
		}
	}
	return best
}

func (t *throughputTester) snapshot() (map[string]uint64, time.Time) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	speeds := make(map[string]uint64, len(t.speeds))
	for k, v := range t.speeds {
		speeds[k] = v
	}
	return speeds, t.lastTest
}

func topSpeeds(speeds map[string]uint64, n int) string {
	names := make([]string, 0, len(speeds))
	for name, s := range speeds {
		if s > 0 {
			names = append(names, name)
		}
	}
	sort.Slice(names, func(i, j int) bool { return speeds[names[i]] > speeds[names[j]] })
	if len(names) > n {
		names = names[:n]
	}
	out := ""
	for i, name := range names {
		if i > 0 {
			out += ", "
		}
		out += name + " " + formatMbps(speeds[name])
	}
	if out == "" {
		return "none"
	}
	return out
}

func formatMbps(bytesPerSecond uint64) string {
	mbps := float64(bytesPerSecond) * 8 / 1e6
	return strconv.FormatFloat(mbps, 'f', 1, 64) + "Mbps"
}

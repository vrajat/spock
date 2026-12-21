// An S3 latency emulation proxy in front of MinIO.
//
// Each request waits a first-byte delay sampled from a lognormal distribution fitted to the
// -p50 and -p99 flags (-p99 == -p50 means a fixed delay), then is forwarded unchanged: Range
// headers, the Host header and SigV4 signatures pass through, so a signed client works as if it
// spoke to the upstream directly. The response body is streamed at -mbps per response stream
// (0 = unlimited). On SIGINT or SIGTERM it prints the request count and the sampled delay
// percentiles.
//
// Not emulated: throttling or 503 responses, per-prefix request-rate limits, upload bandwidth,
// connection setup cost, or anything beyond localhost TCP.
package main

import (
	"flag"
	"fmt"
	"log"
	"math"
	"math/rand"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"sort"
	"sync"
	"syscall"
	"time"
)

// z99 is the standard normal quantile of 0.99.
const z99 = 2.3263478740408408

type sampler struct {
	mu    sync.Mutex
	rng   *rand.Rand
	mu_   float64 // log-space mean (ln of the median)
	sigma float64
	fixed time.Duration
	seen  []float64 // sampled delays in ms
	bytes int64
}

func newSampler(p50, p99 time.Duration, seed int64) *sampler {
	s := &sampler{rng: rand.New(rand.NewSource(seed)), fixed: p50}
	if p99 > p50 && p50 > 0 {
		s.mu_ = math.Log(float64(p50))
		s.sigma = (math.Log(float64(p99)) - s.mu_) / z99
	}
	return s
}

func (s *sampler) next() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	d := s.fixed
	if s.sigma > 0 {
		d = time.Duration(math.Exp(s.mu_ + s.sigma*s.rng.NormFloat64()))
	}
	s.seen = append(s.seen, float64(d)/float64(time.Millisecond))
	return d
}

func (s *sampler) addBytes(n int) {
	s.mu.Lock()
	s.bytes += int64(n)
	s.mu.Unlock()
}

func (s *sampler) summary() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.seen) == 0 {
		return "no requests"
	}
	v := append([]float64(nil), s.seen...)
	sort.Float64s(v)
	at := func(q float64) float64 {
		i := int(math.Ceil(q*float64(len(v)))) - 1
		if i < 0 {
			i = 0
		}
		return v[i]
	}
	return fmt.Sprintf("requests=%d response_bytes=%d sampled_delay_ms p50=%.1f p90=%.1f p99=%.1f max=%.1f",
		len(v), s.bytes, at(.50), at(.90), at(.99), v[len(v)-1])
}

// throttled paces the writes of one response to bytesPerSec.
type throttled struct {
	http.ResponseWriter
	rate  float64
	start time.Time
	sent  int64
	stats *sampler
}

func (t *throttled) Write(p []byte) (int, error) {
	const chunk = 16 << 10
	total := 0
	for len(p) > 0 {
		n := len(p)
		if n > chunk {
			n = chunk
		}
		if t.rate > 0 {
			if t.start.IsZero() {
				t.start = time.Now()
			}
			// The chunk completes at start + (sent+n)/rate.
			due := t.start.Add(time.Duration(float64(t.sent+int64(n)) / t.rate * float64(time.Second)))
			if wait := time.Until(due); wait > 0 {
				time.Sleep(wait)
			}
		}
		w, err := t.ResponseWriter.Write(p[:n])
		t.sent += int64(w)
		total += w
		if err != nil {
			return total, err
		}
		p = p[n:]
	}
	t.stats.addBytes(total)
	return total, nil
}

func (t *throttled) Flush() {
	if f, ok := t.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (t *throttled) Unwrap() http.ResponseWriter { return t.ResponseWriter }

func main() {
	listen := flag.String("listen", "127.0.0.1:19035", "listen address")
	upstream := flag.String("upstream", "http://127.0.0.1:19000", "object store URL")
	p50 := flag.Duration("p50", 25*time.Millisecond, "median first-byte delay")
	p99 := flag.Duration("p99", 100*time.Millisecond, "99th percentile first-byte delay (equal to -p50: fixed)")
	mbps := flag.Float64("mbps", 80, "response bandwidth per stream in MiB/s (0: unlimited)")
	seed := flag.Int64("seed", 1, "random seed of the delay sampler")
	flag.Parse()
	if *p99 < *p50 {
		log.Fatal("-p99 must not be below -p50")
	}

	target, err := url.Parse(*upstream)
	if err != nil {
		log.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	// No transparent gzip: it would add a header and change what a Range request returns.
	proxy.Transport = &http.Transport{
		DisableCompression:  true,
		MaxIdleConns:        512,
		MaxIdleConnsPerHost: 512,
		IdleConnTimeout:     60 * time.Second,
	}
	// The incoming Host header is kept (the default of the reverse proxy), which is what the
	// client signed.
	stats := newSampler(*p50, *p99, *seed)
	rate := *mbps * (1 << 20)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		timer := time.NewTimer(stats.next())
		defer timer.Stop()
		select {
		case <-timer.C:
			proxy.ServeHTTP(&throttled{ResponseWriter: w, rate: rate, stats: stats}, r)
		case <-r.Context().Done():
		}
	})

	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatal(err)
	}
	srv := &http.Server{Handler: handler}
	done := make(chan os.Signal, 1)
	signal.Notify(done, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-done
		fmt.Println(stats.summary())
		os.Exit(0)
	}()
	log.Printf("proxy %s -> %s p50=%s p99=%s mbps=%.1f seed=%d", *listen, *upstream, *p50, *p99, *mbps, *seed)
	log.Fatal(srv.Serve(ln))
}

// Command minutes is a standalone sizing experiment for minute-aligned SUM
// rankings. It uses generated IPv4 flow observations and no production input.
package main

import (
	"flag"
	"fmt"
	"log"
	"math"
	"runtime"
	"slices"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	minutesRetained = 240
	maxK            = 100
)

var widths = [...]int{5, 15, 60, 240}

// The two words encode source and destination IPv4 addresses, source and
// destination ports, and IP protocol; three bytes are reserved. Tenant is
// implicit in the selected map. A key consumes 16 bytes, with no dictionary.
type flow struct{ addresses, portsProtocol uint64 }
type table map[flow]uint64
type minute []table
type entry struct {
	flow  flow
	bytes uint64
}
type snapshot [len(widths)][][]entry

type engine struct {
	history [minutesRetained]minute
	totals  [len(widths)]minute
	current atomic.Pointer[snapshot]
	keys    [][]flow
}

func key(tenant, index int) flow {
	src := uint32(0x0a000001 + tenant)
	dst := uint32(0x0a100001 + index)
	srcPort := uint16(1024 + index%60000)
	return flow{uint64(src)<<32 | uint64(dst), uint64(srcPort)<<48 | uint64(443)<<32 | uint64(6)<<24}
}

func better(a, b entry) bool {
	if a.bytes != b.bytes {
		return a.bytes > b.bytes
	}
	if a.flow.addresses != b.flow.addresses {
		return a.flow.addresses < b.flow.addresses
	}
	return a.flow.portsProtocol < b.flow.portsProtocol
}

func order(a, b entry) int {
	if better(a, b) {
		return -1
	}
	if better(b, a) {
		return 1
	}
	return 0
}

func siftDown(h []entry, i int) {
	for 2*i+1 < len(h) {
		child := 2*i + 1
		if child+1 < len(h) && better(h[child], h[child+1]) {
			child++
		}
		if !better(h[i], h[child]) {
			return
		}
		h[i], h[child] = h[child], h[i]
		i = child
	}
}

// rank takes exactly min(K, len(m)) output entries. This also supports small
// boards where publishing extra zero entries would manufacture ranks.
func rank(m table, out []entry) {
	n := 0
	for k, v := range m {
		candidate := entry{k, v}
		if n < len(out) {
			out[n] = candidate
			n++
			if n == len(out) {
				for i := n/2 - 1; i >= 0; i-- {
					siftDown(out, i)
				}
			}
		} else if better(candidate, out[0]) {
			out[0] = candidate
			siftDown(out, 0)
		}
	}
	slices.SortFunc(out, order)
}

// Each quarter's full sample total is distributed across its fifteen minutes.
func samplesThrough(minutes, perQuarter int) int {
	return (minutes/15)*perQuarter + (minutes%15)*perQuarter/15
}

func (e *engine) tick(number, perQuarter int, churn, unique bool) {
	start := samplesThrough(number, perQuarter)
	events := samplesThrough(number+1, perQuarter) - start
	tenants := len(e.keys)
	inbound := make(minute, tenants)
	first := 0
	flowsPerTenant := len(e.keys[0])
	if churn {
		first = number * flowsPerTenant
	}
	for tenant := range inbound {
		capacity := flowsPerTenant
		if unique {
			capacity = (events + tenants - 1) / tenants
		}
		inbound[tenant] = make(table, capacity)
		for i := range e.keys[tenant] {
			e.keys[tenant][i] = key(tenant, first+i)
		}
	}
	for i := 0; i < events; i++ {
		tenant := (start + i) % tenants
		var k flow
		if unique {
			k = key(tenant, (start+i)/tenants)
		} else {
			k = e.keys[tenant][(i/tenants)%flowsPerTenant]
		}
		weight := uint64(64+(i*17+number*11)%1437) * 1000
		inbound[tenant][k] += weight
	}
	entries := 0
	for w, width := range widths {
		for tenant, incoming := range inbound {
			m := e.totals[w][tenant]
			if m == nil {
				m = make(table)
				e.totals[w][tenant] = m
			}
			if number >= width {
				for k, v := range e.history[(number-width)%minutesRetained][tenant] {
					if m[k] == v {
						delete(m, k)
					} else {
						m[k] -= v
					}
				}
			}
			for k, v := range incoming {
				m[k] += v
			}
			entries += min(maxK, len(m))
		}
	}
	published := new(snapshot)
	data := make([]entry, entries)
	for w := range widths {
		published[w] = make([][]entry, tenants)
		for tenant, m := range e.totals[w] {
			size := min(maxK, len(m))
			published[w][tenant] = data[:size:size]
			rank(m, published[w][tenant])
			data = data[size:]
		}
	}
	e.history[number%minutesRetained] = inbound
	e.current.Store(published)
}

// Rebuild two tenants' totals from the retained minutes and full-sort an
// independent result. This runs after collecting the measurement.
func (e *engine) verify(exclusiveEnd int) {
	for _, tenant := range []int{0, len(e.keys) - 1} {
		for w, width := range widths {
			recomputed := make(table)
			for i := exclusiveEnd - width; i < exclusiveEnd; i++ {
				for k, v := range e.history[i%minutesRetained][tenant] {
					recomputed[k] += v
				}
			}
			candidates := make([]entry, 0, len(recomputed))
			for k, v := range recomputed {
				candidates = append(candidates, entry{k, v})
			}
			slices.SortFunc(candidates, order)
			if !slices.Equal(candidates[:min(maxK, len(candidates))], e.current.Load()[w][tenant]) {
				panic("oracle mismatch")
			}
		}
	}
}

func usage() (time.Duration, float64) {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		panic(err)
	}
	us := int64(ru.Utime.Sec+ru.Stime.Sec)*1e6 + int64(ru.Utime.Usec+ru.Stime.Usec)
	rss := float64(ru.Maxrss)
	if runtime.GOOS == "linux" {
		rss *= 1024
	}
	return time.Duration(us) * time.Microsecond, rss / (1 << 20)
}

func main() {
	churn := flag.Bool("churn", false, "use fresh disjoint five-tuples every minute")
	unique := flag.Bool("unique-per-event", false, "give every arriving observation a fresh flow key")
	tenantCount := flag.Int("tenants", 32, "uniformly active tenants")
	quarter := flag.Int("samples-per-15m", 0, "exact total accepted observations per 15 minutes; overrides per-second rate")
	rate := flag.Int("samples-per-second", 2048, "accepted observations per simulated second")
	flows := flag.Int("flows-per-tenant-minute", 128, "distinct flow keys per tenant per minute unless unique-per-event")
	flag.Parse()
	if *quarter < 0 || *rate <= 0 || *rate > math.MaxInt/900 {
		log.Fatal("invalid sample rate")
	}
	perQuarter := *quarter
	if perQuarter == 0 {
		perQuarter = *rate * 900
	}
	const measuredMinutes = 30
	if perQuarter > math.MaxInt/(minutesRetained+measuredMinutes) || *tenantCount <= 0 || perQuarter/15 < *tenantCount {
		log.Fatal("specify a positive tenant count and at least one observation per tenant per minute")
	}
	if *churn && *unique {
		log.Fatal("select either churn by minute or a new key per event")
	}
	if !*unique && (*flows <= 0 || *flows > perQuarter/15/(*tenantCount)) {
		log.Fatal("need one observation per configured distinct key per minute")
	}
	runtime.GOMAXPROCS(2)
	e := new(engine)
	e.keys = make([][]flow, *tenantCount)
	for tenant := range e.keys {
		if !*unique {
			e.keys[tenant] = make([]flow, *flows)
		}
	}
	for w := range widths {
		e.totals[w] = make(minute, *tenantCount)
	}
	for n := 0; n < minutesRetained; n++ {
		e.tick(n, perQuarter, *churn, *unique)
	}
	runtime.GC()
	before, _ := usage()
	const end = minutesRetained + measuredMinutes
	for n := minutesRetained; n < end; n++ {
		e.tick(n, perQuarter, *churn, *unique)
	}
	runtime.GC()
	after, peak := usage()
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	union := 0
	visible := 0
	for _, totals := range e.totals[len(widths)-1] {
		union += len(totals)
	}
	for _, window := range e.current.Load() {
		for _, board := range window {
			visible += len(board)
		}
	}
	wantUnion := (*flows) * (*tenantCount)
	if *unique {
		wantUnion = samplesThrough(end, perQuarter) - samplesThrough(end-minutesRetained, perQuarter)
	} else if *churn {
		wantUnion *= minutesRetained
	}
	if union != wantUnion {
		panic("4h unique count differs from input")
	}
	minPairs, maxPairs := math.MaxInt, 0
	for n := end - minutesRetained; n < end; n++ {
		perMinute := 0
		for _, m := range e.history[n%minutesRetained] {
			perMinute += len(m)
		}
		want := (*flows) * (*tenantCount)
		if *unique {
			want = samplesThrough(n+1, perQuarter) - samplesThrough(n, perQuarter)
		}
		if perMinute != want {
			panic("minute distinct count differs from input")
		}
		minPairs = min(minPairs, perMinute)
		maxPairs = max(maxPairs, perMinute)
	}
	cpu := after - before
	measuredEvents := samplesThrough(end, perQuarter) - samplesThrough(minutesRetained, perQuarter)
	fmt.Printf("go=%s os=%s/%s GOMAXPROCS=%d churn=%t unique_per_event=%t samples/15m=%d events/s=%.3f tenants=%d distinct_pairs/minute=%d..%d distinct_pairs/4h=%d measured_minutes=%d published_entries=%d\n", runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.GOMAXPROCS(0), *churn, *unique, perQuarter, float64(perQuarter)/900, *tenantCount, minPairs, maxPairs, union, measuredMinutes, visible)
	fmt.Printf("live_heap_MiB=%.2f peak_process_RSS_MiB=%.2f cpu_s/minute=%.4f cpu_ns/event=%.1f\n", float64(mem.HeapAlloc)/(1<<20), peak, cpu.Seconds()/measuredMinutes, float64(cpu.Nanoseconds())/float64(measuredEvents))
	e.verify(end)
	fmt.Println("oracle=passed")
}

package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"time"

	"github.com/integral0909/halyard/client"
)

// runBench drives a running cluster with concurrent clients and prints
// throughput and latency. Each client runs one operation at a time.
func runBench(args []string) error {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	addrs := fs.String("addrs", defaultAddrs(), "node addresses")
	clients := fs.Int("clients", 16, "concurrent clients")
	duration := fs.Duration("duration", 10*time.Second, "measurement time")
	reads := fs.Float64("reads", 0.5, "fraction of operations that are reads")
	keys := fs.Int("keys", 10000, "number of distinct keys")
	valueSize := fs.Int("value-size", 100, "value size in bytes")
	_ = fs.Parse(args)

	value := make([]byte, *valueSize)
	for i := range value {
		value[i] = 'a' + byte(i%26)
	}
	type result struct {
		reads, writes []time.Duration
		errs          int
	}
	results := make([]result, *clients)
	ctx := context.Background()
	var wg sync.WaitGroup
	start := time.Now()
	deadline := start.Add(*duration)
	for i := 0; i < *clients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			cl, err := client.New(client.Config{Addrs: splitAddrs(*addrs)})
			if err != nil {
				results[i].errs++
				return
			}
			defer cl.Close()
			rng := rand.New(rand.NewSource(int64(i) + time.Now().UnixNano()))
			for time.Now().Before(deadline) {
				key := []byte(fmt.Sprintf("bench-%08d", rng.Intn(*keys)))
				t0 := time.Now()
				if rng.Float64() < *reads {
					_, _, _, err = cl.Get(ctx, key)
					if err == nil {
						results[i].reads = append(results[i].reads, time.Since(t0))
					}
				} else {
					_, err = cl.Put(ctx, key, value)
					if err == nil {
						results[i].writes = append(results[i].writes, time.Since(t0))
					}
				}
				if err != nil {
					results[i].errs++
				}
			}
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start)
	var all, rs, ws []time.Duration
	errs := 0
	for _, r := range results {
		rs = append(rs, r.reads...)
		ws = append(ws, r.writes...)
		errs += r.errs
	}
	all = append(append(all, rs...), ws...)
	fmt.Printf("clients=%d duration=%v reads=%.0f%% keys=%d value=%dB\n", *clients, elapsed.Round(time.Millisecond), *reads*100, *keys, *valueSize)
	fmt.Printf("total   %8d ops  %9.0f ops/s  errors %d\n", len(all), float64(len(all))/elapsed.Seconds(), errs)
	printLat("reads ", rs, elapsed)
	printLat("writes", ws, elapsed)
	return nil
}

func printLat(name string, d []time.Duration, elapsed time.Duration) {
	if len(d) == 0 {
		return
	}
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
	pct := func(p float64) time.Duration { return d[min(len(d)-1, int(p*float64(len(d))))] }
	fmt.Printf("%s  %8d ops  %9.0f ops/s  p50 %v  p99 %v  max %v\n", name, len(d), float64(len(d))/elapsed.Seconds(),
		pct(0.50).Round(10*time.Microsecond), pct(0.99).Round(10*time.Microsecond), d[len(d)-1].Round(10*time.Microsecond))
}

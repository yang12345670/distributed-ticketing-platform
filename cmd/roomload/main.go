// Command roomload exercises a dedicated waiting room over loopback HTTP.
package main

import (
	"encoding/json"
	"flag"
	"log"
	"os"
	"time"

	"ticketing/internal/roomload"
)

func main() {
	api := flag.String("api", "127.0.0.1:18191", "isolated HTTP server address")
	addr := flag.String("redis", "127.0.0.1:16390", "isolated Redis server address")
	n := flag.Int("users", 100000, "distinct live sessions")
	workers := flag.Int("workers", 128, "maximum simultaneous HTTP requests")
	maxActive := flag.Int("max-active", 100, "server admission cap")
	ramp := flag.Duration("ramp", 20*time.Second, "time to spread first joins")
	hold := flag.Duration("hold", time.Minute, "time to measure after all first joins")
	flag.Parse()
	result := roomload.Run(roomload.Config{API: *api, Redis: *addr, Users: *n, Workers: *workers, MaxActive: *maxActive, Ramp: *ramp, Hold: *hold}, nil)
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(result); err != nil {
		log.Fatal(err)
	}
	if !result.Pass {
		os.Exit(1)
	}
}

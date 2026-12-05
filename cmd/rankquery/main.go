// Command rankquery serves region-scoped Top-K queries from key-disjoint
// worker boards. Worker endpoints are assigned in the JSON routes file.
package main

import (
	"flag"
	"log"
	"net/http"
	"time"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:8090", "HTTP listen address")
	routesFile := flag.String("routes", "", "JSON file mapping each region name to its worker base URLs")
	timeout := flag.Duration("timeout", 2*time.Second, "overall worker query deadline")
	flag.Parse()
	if *routesFile == "" || flag.NArg() != 0 {
		log.Fatal("specify -routes <file> and optional -listen and -timeout")
	}
	routes, err := loadRoutes(*routesFile)
	if err != nil {
		log.Fatal(err)
	}
	g, err := newGateway(routes, http.DefaultClient, time.Now, *timeout)
	if err != nil {
		log.Fatal(err)
	}
	server := http.Server{
		Addr: *listen, Handler: g, ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout: *timeout + 5*time.Second, IdleTimeout: time.Minute, MaxHeaderBytes: 32 << 10,
	}
	log.Printf("ranking query gateway listening on %s", *listen)
	log.Fatal(server.ListenAndServe())
}

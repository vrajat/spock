// A local reverse proxy with a fixed delay before forwarding each request.
package main

import (
	"flag"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"time"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:19035", "listen address")
	upstream := flag.String("upstream", "http://127.0.0.1:19000", "object store URL")
	delay := flag.Duration("delay", 35*time.Millisecond, "delay per request")
	flag.Parse()

	target, err := url.Parse(*upstream)
	if err != nil {
		log.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		timer := time.NewTimer(*delay)
		defer timer.Stop()
		select {
		case <-timer.C:
			proxy.ServeHTTP(w, r)
		case <-r.Context().Done():
		}
	})
	log.Fatal(http.ListenAndServe(*listen, handler))
}

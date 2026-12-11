// centinela.go - Disparador de la votación (igual al de la guía)
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"
)

const ctrigger = 3

type tmsg struct {
	Code int    `json:"code"`
	Addr string `json:"addr"`
	Op   int    `json:"op"`
}

func main() {
	nodes := flag.String("nodes", "nodo1:8000,nodo2:8000,nodo3:8000,nodo4:8000,nodo5:8000", "Nodos")
	flag.Parse()
	var wg sync.WaitGroup
	for _, n := range strings.Split(*nodes, ",") {
		wg.Add(1)
		go func(addr string) {
			defer wg.Done()
			conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
			if err != nil {
				fmt.Println("[CENTINELA ERROR]", addr, err)
				return
			}
			defer conn.Close()
			json.NewEncoder(conn).Encode(tmsg{Code: ctrigger, Addr: "centinela"})
			fmt.Println("[CENTINELA OK]", addr)
		}(strings.TrimSpace(n))
	}
	wg.Wait()
}

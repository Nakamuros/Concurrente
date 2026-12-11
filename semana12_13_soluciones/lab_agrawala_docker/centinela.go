// centinela.go - Disparador TRIGGER simultáneo (igual al de la guía)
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

type Info struct {
	Tipo string `json:"tipo"`
}

func main() {
	nodes := flag.String("nodes", "nodo1:9000,nodo2:9000,nodo3:9000,nodo4:9000", "Nodos")
	flag.Parse()
	payload, _ := json.Marshal(Info{Tipo: "TRIGGER"})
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
			fmt.Fprintln(conn, string(payload))
			fmt.Println("[CENTINELA OK] TRIGGER a", addr)
		}(strings.TrimSpace(n))
	}
	wg.Wait()
}

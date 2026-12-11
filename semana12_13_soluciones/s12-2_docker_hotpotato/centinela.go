// centinela.go - Inyector del token (sirve desde el host o como servicio interno del compose)
// Uso host:    go run centinela.go -target=localhost:9002 -valor=50
// Uso compose: docker compose --profile test run --rm centinela
package main

import (
	"flag"
	"fmt"
	"net"
	"time"
)

func main() {
	target := flag.String("target", "localhost:9002", "Nodo destino host:puerto")
	valor := flag.Int("valor", 15, "Valor inicial de la papa caliente")
	flag.Parse()

	var conn net.Conn
	var err error
	for i := 1; i <= 5; i++ { // el nodo puede estar arrancando
		conn, err = net.DialTimeout("tcp", *target, 2*time.Second)
		if err == nil {
			break
		}
		time.Sleep(time.Second)
	}
	if err != nil {
		fmt.Printf("[CENTINELA ERROR] No se pudo conectar a %s: %v\n", *target, err)
		return
	}
	defer conn.Close()
	fmt.Fprintf(conn, "%d\n", *valor)
	fmt.Printf("[CENTINELA OK] Papa caliente %d inyectada en %s\n", *valor, *target)
}

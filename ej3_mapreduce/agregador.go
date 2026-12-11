// agregador.go - FAN-IN / REDUCE: suma los conteos parciales (9010).
// Cuando recibe los 3 conteos imprime el total. Estado protegido con Mutex.
// Uso: go run agregador.go
package main

import (
	"encoding/json"
	"fmt"
	"net"
	"sync"
)

type Mensaje struct {
	Tipo     string   `json:"tipo"`
	Origen   string   `json:"origen"`
	Lineas   []string `json:"lineas"`
	Conteo   int      `json:"conteo"`
	Segmento int      `json:"segmento"`
}

const numWorkers = 3

var (
	total     int
	recibidos int
	mu        sync.Mutex
)

func main() {
	ln, err := net.Listen("tcp", "localhost:9010")
	if err != nil {
		panic(err)
	}
	defer ln.Close()
	fmt.Println("[AGREGADOR] Escuchando conteos en 9010...")

	for {
		conn, err := ln.Accept()
		if err == nil {
			go reducir(conn)
		}
	}
}

func reducir(conn net.Conn) {
	defer conn.Close()
	var msg Mensaje
	if err := json.NewDecoder(conn).Decode(&msg); err != nil {
		return
	}

	mu.Lock()
	defer mu.Unlock()
	total += msg.Conteo
	recibidos++
	fmt.Printf("[AGREGADOR] %s (seg %d): +%d  -> acumulado %d (%d/%d)\n",
		msg.Origen, msg.Segmento, msg.Conteo, total, recibidos, numWorkers)

	if recibidos == numWorkers {
		fmt.Printf("[AGREGADOR] ===== TOTAL INTENTOS FALLIDOS SSH: %d =====\n", total)
		total, recibidos = 0, 0 // listo para el siguiente lote
	}
}

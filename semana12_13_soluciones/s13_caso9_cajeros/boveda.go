// Semana 13 - Caso 9: nodo Bóveda (puerto 9100). Guarda el saldo de la cuenta compartida.
// Atiende LEER (devuelve saldo) y ACTUALIZAR (fija nuevo saldo).
// Ojo: el mutex local solo protege cada operación suelta; la secuencia LEER -> ACTUALIZAR
// de un cajero NO es atómica: eso es lo que protege Ricart-Agrawala entre cajeros.
// Uso: go run boveda.go
package main

import (
	"encoding/json"
	"fmt"
	"net"
	"sync"
)

type Peticion struct {
	Op     string  `json:"op"` // LEER | ACTUALIZAR
	Cajero string  `json:"cajero"`
	Saldo  float64 `json:"saldo"`
}

var (
	mu    sync.Mutex
	saldo = 10000.0
)

func main() {
	ln, err := net.Listen("tcp", "localhost:9100")
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Printf("[BOVEDA] Escuchando en 9100. Saldo inicial S/ %.2f\n", saldo)
	for {
		conn, err := ln.Accept()
		if err != nil {
			continue
		}
		go manejar(conn)
	}
}

func manejar(conn net.Conn) {
	defer conn.Close()
	var p Peticion
	if err := json.NewDecoder(conn).Decode(&p); err != nil {
		return
	}
	mu.Lock()
	switch p.Op {
	case "LEER":
		fmt.Printf("[BOVEDA] %s lee saldo: S/ %.2f\n", p.Cajero, saldo)
	case "ACTUALIZAR":
		saldo = p.Saldo
		fmt.Printf("[BOVEDA] %s actualiza saldo a S/ %.2f\n", p.Cajero, saldo)
	}
	resp := Peticion{Op: "OK", Saldo: saldo}
	mu.Unlock()
	json.NewEncoder(conn).Encode(resp)
}

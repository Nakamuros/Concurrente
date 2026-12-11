// coordinador.go - Two-Phase Commit (puerto 9001)
// Fase 1 (fan-out PREPARE + fan-in de votos): pregunta a Pago e Inventario.
// Fase 2: si TODOS votan READY -> COMMIT; si alguno vota ABORT (o no responde) -> ROLLBACK.
// Uso: go run coordinador.go
package main

import (
	"encoding/json"
	"fmt"
	"net"
	"sync"
	"time"
)

type Mensaje struct {
	Tipo     string  `json:"tipo"` // TX, PREPARE, READY, ABORT, COMMIT, ROLLBACK, ACK
	Origen   string  `json:"origen"`
	TxID     string  `json:"tx_id"`
	Monto    float64 `json:"monto"`
	Producto string  `json:"producto"`
	Cantidad int     `json:"cantidad"`
}

var participantes = map[string]string{
	"PAGO":       "localhost:9002",
	"INVENTARIO": "localhost:9003",
}

func main() {
	ln, err := net.Listen("tcp", "localhost:9001")
	if err != nil {
		panic(err)
	}
	defer ln.Close()
	fmt.Println("[COORDINADOR 2PC] Escuchando transacciones en 9001...")

	for {
		conn, err := ln.Accept()
		if err == nil {
			go manejarTransaccion(conn)
		}
	}
}

func manejarTransaccion(conn net.Conn) {
	defer conn.Close()
	var tx Mensaje
	if err := json.NewDecoder(conn).Decode(&tx); err != nil {
		return
	}
	fmt.Printf("\n[COORD] ===== %s: pagar %.2f y descontar %d x %s =====\n", tx.TxID, tx.Monto, tx.Cantidad, tx.Producto)

	// ---------- FASE 1: PREPARE (fan-out) y recoleccion de votos (fan-in) ----------
	votos := make(chan Mensaje, len(participantes))
	var wg sync.WaitGroup
	for nombre, dir := range participantes {
		wg.Add(1)
		go func(nombre, dir string) {
			defer wg.Done()
			prep := tx
			prep.Tipo, prep.Origen = "PREPARE", "COORDINADOR"
			resp, err := solicitar(dir, prep)
			if err != nil { // caido o timeout = voto ABORT
				resp = Mensaje{Tipo: "ABORT", Origen: nombre}
			}
			votos <- resp
		}(nombre, dir)
	}
	wg.Wait()
	close(votos)

	decision := "COMMIT"
	for v := range votos {
		fmt.Printf("[COORD] Voto de %s: %s\n", v.Origen, v.Tipo)
		if v.Tipo != "READY" {
			decision = "ROLLBACK"
		}
	}
	fmt.Printf("[COORD] Decision global para %s: %s\n", tx.TxID, decision)

	// ---------- FASE 2: difundir la decision y esperar ACK ----------
	var wg2 sync.WaitGroup
	for nombre, dir := range participantes {
		wg2.Add(1)
		go func(nombre, dir string) {
			defer wg2.Done()
			dec := tx
			dec.Tipo, dec.Origen = decision, "COORDINADOR"
			if resp, err := solicitar(dir, dec); err == nil {
				fmt.Printf("[COORD] %s confirmo %s (%s)\n", nombre, decision, resp.Tipo)
			}
		}(nombre, dir)
	}
	wg2.Wait()
	fmt.Printf("[COORD] ===== %s finalizada con %s =====\n", tx.TxID, decision)
}

// solicitar envia un mensaje y espera la respuesta EN LA MISMA conexion (peticion-respuesta)
func solicitar(dir string, msg Mensaje) (Mensaje, error) {
	var resp Mensaje
	conn, err := net.DialTimeout("tcp", dir, 2*time.Second)
	if err != nil {
		return resp, err
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(3 * time.Second)) // si no responde, se considera ABORT
	if err := json.NewEncoder(conn).Encode(msg); err != nil {
		return resp, err
	}
	err = json.NewDecoder(conn).Decode(&resp)
	return resp, err
}

// nodo1_monto.go - Etapa 1 del pipeline: Filtro por Monto
// Escucha en 9001 y reenvia a 9002 SOLO las transacciones con monto > umbral.
// Uso: go run nodo1_monto.go
package main

import (
	"encoding/json"
	"fmt"
	"net"
)

type Transaccion struct {
	ID     string  `json:"id"`
	Cuenta string  `json:"cuenta"`
	Monto  float64 `json:"monto"`
	Pais   string  `json:"pais"`
}

type Mensaje struct {
	Tipo        string      `json:"tipo"`   // "TX" o "ALERTA"
	Origen      string      `json:"origen"` // nodo emisor
	Transaccion Transaccion `json:"transaccion"`
	Motivos     []string    `json:"motivos"` // razones de riesgo acumuladas en el pipeline
}

const umbralMonto = 5000.0

func main() {
	ln, err := net.Listen("tcp", "localhost:9001")
	if err != nil {
		panic(err)
	}
	defer ln.Close()
	fmt.Println("[NODO 1 - MONTO] Escuchando en 9001. Umbral:", umbralMonto)

	for {
		conn, err := ln.Accept()
		if err == nil {
			go filtrarMonto(conn)
		}
	}
}

func filtrarMonto(conn net.Conn) {
	defer conn.Close()
	var msg Mensaje
	if err := json.NewDecoder(conn).Decode(&msg); err != nil {
		return
	}
	tx := msg.Transaccion

	if tx.Monto <= umbralMonto {
		fmt.Printf("[NODO 1] %s monto %.2f <= %.2f -> DESCARTADA (bajo riesgo)\n", tx.ID, tx.Monto, umbralMonto)
		return // no se reenvia: el pipeline filtra
	}
	msg.Origen = "NODO1_MONTO"
	msg.Motivos = append(msg.Motivos, fmt.Sprintf("monto alto (%.2f)", tx.Monto))
	fmt.Printf("[NODO 1] %s monto %.2f supera umbral -> reenviando a 9002\n", tx.ID, tx.Monto)
	enviar("localhost:9002", msg)
}

func enviar(dir string, msg Mensaje) {
	conn, err := net.Dial("tcp", dir)
	if err != nil {
		fmt.Println("[NODO 1 ERROR] no se pudo conectar a", dir)
		return
	}
	defer conn.Close()
	json.NewEncoder(conn).Encode(msg)
}

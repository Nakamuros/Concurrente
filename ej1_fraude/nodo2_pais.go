// nodo2_pais.go - Etapa 2 del pipeline: Detectar Pais Sospechoso
// Escucha en 9002 y reenvia a 9003 SOLO si el pais esta en la lista de riesgo.
// Uso: go run nodo2_pais.go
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
	Tipo        string      `json:"tipo"`
	Origen      string      `json:"origen"`
	Transaccion Transaccion `json:"transaccion"`
	Motivos     []string    `json:"motivos"`
}

// Lista de paises de alto riesgo (solo lectura -> no necesita mutex)
var paisesSospechosos = map[string]bool{"KY": true, "PA": true, "VG": true, "RU": true}

func main() {
	ln, err := net.Listen("tcp", "localhost:9002")
	if err != nil {
		panic(err)
	}
	defer ln.Close()
	fmt.Println("[NODO 2 - PAIS] Escuchando en 9002...")

	for {
		conn, err := ln.Accept()
		if err == nil {
			go filtrarPais(conn)
		}
	}
}

func filtrarPais(conn net.Conn) {
	defer conn.Close()
	var msg Mensaje
	if err := json.NewDecoder(conn).Decode(&msg); err != nil {
		return
	}
	tx := msg.Transaccion

	if !paisesSospechosos[tx.Pais] {
		fmt.Printf("[NODO 2] %s pais %s no sospechoso -> DESCARTADA\n", tx.ID, tx.Pais)
		return
	}
	msg.Origen = "NODO2_PAIS"
	msg.Motivos = append(msg.Motivos, "pais sospechoso ("+tx.Pais+")")
	fmt.Printf("[NODO 2] %s pais %s sospechoso -> reenviando a 9003\n", tx.ID, tx.Pais)
	enviar("localhost:9003", msg)
}

func enviar(dir string, msg Mensaje) {
	conn, err := net.Dial("tcp", dir)
	if err != nil {
		fmt.Println("[NODO 2 ERROR] no se pudo conectar a", dir)
		return
	}
	defer conn.Close()
	json.NewEncoder(conn).Encode(msg)
}

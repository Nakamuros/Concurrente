// nodo3_alerta.go - Etapa 3 del pipeline: Generar Alerta JSON
// Escucha en 9003, arma la alerta y la imprime en JSON. Lleva un contador
// de alertas protegido con mutex (varias goroutines pueden llegar a la vez).
// Uso: go run nodo3_alerta.go
package main

import (
	"encoding/json"
	"fmt"
	"net"
	"sync"
	"time"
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

type Alerta struct {
	NumAlerta   int         `json:"num_alerta"`
	Nivel       string      `json:"nivel"`
	Hora        string      `json:"hora"`
	Transaccion Transaccion `json:"transaccion"`
	Motivos     []string    `json:"motivos"`
}

var (
	totalAlertas int
	mu           sync.Mutex
)

func main() {
	ln, err := net.Listen("tcp", "localhost:9003")
	if err != nil {
		panic(err)
	}
	defer ln.Close()
	fmt.Println("[NODO 3 - ALERTA] Escuchando en 9003...")

	for {
		conn, err := ln.Accept()
		if err == nil {
			go generarAlerta(conn)
		}
	}
}

func generarAlerta(conn net.Conn) {
	defer conn.Close()
	var msg Mensaje
	if err := json.NewDecoder(conn).Decode(&msg); err != nil {
		return
	}

	mu.Lock()
	totalAlertas++
	num := totalAlertas
	mu.Unlock()

	alerta := Alerta{
		NumAlerta:   num,
		Nivel:       "ALTO",
		Hora:        time.Now().Format("15:04:05"),
		Transaccion: msg.Transaccion,
		Motivos:     msg.Motivos,
	}
	salida, _ := json.MarshalIndent(alerta, "", "  ")
	fmt.Printf("[NODO 3] *** ALERTA DE FRAUDE ***\n%s\n", salida)
}

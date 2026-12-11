// nodo.go - Nodo de simulacion que trabaja por fases y espera la barrera.
// Uso: go run nodo.go -puerto 9101 -nombre N1   (N2 en 9102, N3 en 9103)
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"net"
	"time"
)

type Mensaje struct {
	Tipo   string `json:"tipo"`
	Origen string `json:"origen"`
	Fase   int    `json:"fase"`
}

const totalFases = 3

func main() {
	puerto := flag.String("puerto", "9101", "Puerto local")
	nombre := flag.String("nombre", "N1", "Nombre del nodo")
	flag.Parse()
	miDir := "localhost:" + *puerto

	ln, err := net.Listen("tcp", miDir)
	if err != nil {
		panic(err)
	}
	defer ln.Close()

	// El listener corre en otra goroutine y pasa los CONTINUAR al main por un canal
	continuar := make(chan int)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			var msg Mensaje
			if json.NewDecoder(conn).Decode(&msg) == nil && msg.Tipo == "CONTINUAR" {
				continuar <- msg.Fase
			}
			conn.Close()
		}
	}()

	for fase := 1; fase <= totalFases; fase++ {
		// 1. Calculo local de la fase (tiempo distinto en cada nodo)
		dur := time.Duration(200+rand.Intn(800)) * time.Millisecond
		fmt.Printf("[%s] Fase %d: calculando (%v)...\n", *nombre, fase, dur)
		time.Sleep(dur)

		// 2. Avisar al coordinador (fan-in)
		enviar("localhost:9000", Mensaje{Tipo: "FASE_COMPLETADA", Origen: miDir, Fase: fase})
		fmt.Printf("[%s] Fase %d terminada. Esperando en la barrera...\n", *nombre, fase)

		// 3. Bloquearse hasta recibir CONTINUAR de esta fase
		for f := range continuar {
			if f == fase {
				break
			}
		}
		fmt.Printf("[%s] CONTINUAR recibido -> barrera de la fase %d superada\n", *nombre, fase)
	}
	fmt.Printf("[%s] Simulacion terminada\n", *nombre)
}

func enviar(dir string, msg Mensaje) {
	conn, err := net.Dial("tcp", dir)
	if err != nil {
		fmt.Println("[NODO ERROR] coordinador caido")
		return
	}
	defer conn.Close()
	json.NewEncoder(conn).Encode(msg)
}

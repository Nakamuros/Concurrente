// coordinador.go - Barrera distribuida (puerto 9000)
// FAN-IN: recibe "FASE_COMPLETADA" de los N nodos.
// FAN-OUT: cuando llegaron los N, envia "CONTINUAR" a todos.
// Uso: go run coordinador.go -n 3
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"sync"
)

type Mensaje struct {
	Tipo   string `json:"tipo"`   // "FASE_COMPLETADA" o "CONTINUAR"
	Origen string `json:"origen"` // direccion host:puerto del nodo (para responderle)
	Fase   int    `json:"fase"`
}

var (
	N        int
	llegados = map[int][]string{} // fase -> direcciones de nodos que ya reportaron
	mu       sync.Mutex
)

func main() {
	n := flag.Int("n", 3, "Numero de nodos que deben llegar a la barrera")
	flag.Parse()
	N = *n

	ln, err := net.Listen("tcp", "localhost:9000")
	if err != nil {
		panic(err)
	}
	defer ln.Close()
	fmt.Printf("[COORDINADOR] Barrera para %d nodos en puerto 9000\n", N)

	for {
		conn, err := ln.Accept()
		if err == nil {
			go recibirReporte(conn)
		}
	}
}

func recibirReporte(conn net.Conn) {
	defer conn.Close()
	var msg Mensaje
	if err := json.NewDecoder(conn).Decode(&msg); err != nil || msg.Tipo != "FASE_COMPLETADA" {
		return
	}

	mu.Lock()
	llegados[msg.Fase] = append(llegados[msg.Fase], msg.Origen)
	cuantos := len(llegados[msg.Fase])
	fmt.Printf("[COORDINADOR] Fase %d: llego %s (%d/%d)\n", msg.Fase, msg.Origen, cuantos, N)

	var liberar []string
	if cuantos == N { // el ultimo en llegar abre la barrera
		liberar = llegados[msg.Fase]
		delete(llegados, msg.Fase)
	}
	mu.Unlock()

	if liberar != nil {
		fmt.Printf("[COORDINADOR] Fase %d completa por todos -> CONTINUAR (fan-out)\n", msg.Fase)
		var wg sync.WaitGroup
		for _, dir := range liberar {
			wg.Add(1)
			go func(d string) {
				defer wg.Done()
				enviar(d, Mensaje{Tipo: "CONTINUAR", Origen: "COORDINADOR", Fase: msg.Fase})
			}(dir)
		}
		wg.Wait()
	}
}

func enviar(dir string, msg Mensaje) {
	conn, err := net.Dial("tcp", dir)
	if err != nil {
		fmt.Println("[COORDINADOR ERROR] no responde", dir)
		return
	}
	defer conn.Close()
	json.NewEncoder(conn).Encode(msg)
}

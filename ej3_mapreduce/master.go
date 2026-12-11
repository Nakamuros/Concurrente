// master.go - FAN-OUT: recibe un lote de lineas de log (9001), lo parte en 3
// segmentos contiguos y envia cada segmento a un worker distinto.
// Uso: go run master.go
package main

import (
	"encoding/json"
	"fmt"
	"net"
	"sync"
)

type Mensaje struct {
	Tipo     string   `json:"tipo"` // "LOGS", "SEGMENTO", "CONTEO"
	Origen   string   `json:"origen"`
	Lineas   []string `json:"lineas"`   // carga de trabajo
	Conteo   int      `json:"conteo"`   // resultado parcial
	Segmento int      `json:"segmento"` // numero de segmento
}

var workers = []string{"localhost:9002", "localhost:9003", "localhost:9004"}

func main() {
	ln, err := net.Listen("tcp", "localhost:9001")
	if err != nil {
		panic(err)
	}
	defer ln.Close()
	fmt.Println("[MASTER] Escuchando en 9001. Workers:", workers)

	for {
		conn, err := ln.Accept()
		if err == nil {
			go repartir(conn)
		}
	}
}

func repartir(conn net.Conn) {
	defer conn.Close()
	var msg Mensaje
	if err := json.NewDecoder(conn).Decode(&msg); err != nil {
		return
	}
	n := len(msg.Lineas)
	k := len(workers)
	fmt.Printf("[MASTER] Recibidas %d lineas. Partiendo en %d segmentos...\n", n, k)

	// Particion en bloques contiguos: tam = ceil(n/k)
	tam := (n + k - 1) / k
	var wg sync.WaitGroup
	for i := 0; i < k; i++ {
		ini := i * tam
		fin := ini + tam
		if ini > n {
			ini = n
		}
		if fin > n {
			fin = n
		}
		seg := Mensaje{Tipo: "SEGMENTO", Origen: "MASTER", Lineas: msg.Lineas[ini:fin], Segmento: i + 1}
		wg.Add(1)
		go func(dir string, m Mensaje) { // envio en paralelo
			defer wg.Done()
			enviar(dir, m)
			fmt.Printf("[MASTER] Segmento %d (%d lineas) -> %s\n", m.Segmento, len(m.Lineas), dir)
		}(workers[i], seg)
	}
	wg.Wait()
}

func enviar(dir string, msg Mensaje) {
	conn, err := net.Dial("tcp", dir)
	if err != nil {
		fmt.Println("[MASTER ERROR] worker caido:", dir)
		return
	}
	defer conn.Close()
	json.NewEncoder(conn).Encode(msg)
}

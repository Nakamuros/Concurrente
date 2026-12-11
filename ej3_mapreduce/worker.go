// worker.go - MAP: cuenta intentos fallidos de SSH en su segmento y envia
// el conteo parcial al agregador (9010).
// Uso: go run worker.go -puerto 9002 -nombre W1   (y 9003 W2, 9004 W3)
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"strings"
)

type Mensaje struct {
	Tipo     string   `json:"tipo"`
	Origen   string   `json:"origen"`
	Lineas   []string `json:"lineas"`
	Conteo   int      `json:"conteo"`
	Segmento int      `json:"segmento"`
}

func main() {
	puerto := flag.String("puerto", "9002", "Puerto local")
	nombre := flag.String("nombre", "W1", "Nombre del worker")
	flag.Parse()

	ln, err := net.Listen("tcp", "localhost:"+*puerto)
	if err != nil {
		panic(err)
	}
	defer ln.Close()
	fmt.Printf("[%s] Worker escuchando en %s\n", *nombre, *puerto)

	for {
		conn, err := ln.Accept()
		if err == nil {
			go contar(conn, *nombre)
		}
	}
}

// esFalloSSH: una linea cuenta si es del demonio sshd y es un fallo de login
func esFalloSSH(linea string) bool {
	return strings.Contains(linea, "sshd") &&
		(strings.Contains(linea, "Failed password") || strings.Contains(linea, "Invalid user"))
}

func contar(conn net.Conn, nombre string) {
	defer conn.Close()
	var msg Mensaje
	if err := json.NewDecoder(conn).Decode(&msg); err != nil {
		return
	}
	c := 0
	for _, l := range msg.Lineas {
		if esFalloSSH(l) {
			c++
		}
	}
	fmt.Printf("[%s] Segmento %d: %d lineas, %d fallos SSH\n", nombre, msg.Segmento, len(msg.Lineas), c)

	enviar("localhost:9010", Mensaje{Tipo: "CONTEO", Origen: nombre, Conteo: c, Segmento: msg.Segmento})
}

func enviar(dir string, msg Mensaje) {
	conn, err := net.Dial("tcp", dir)
	if err != nil {
		fmt.Println("[WORKER ERROR] agregador caido")
		return
	}
	defer conn.Close()
	json.NewEncoder(conn).Encode(msg)
}

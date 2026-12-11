// Semana 13 - Caso 8: nodo semilla (localhost:8000). Lleva la lista de nodos registrados.
//
//	REGISTRAR -> guarda la dirección del nodo
//	PEERS     -> devuelve todas las direcciones registradas menos la del que pregunta
//
// Uso: go run semilla.go
package main

import (
	"encoding/json"
	"fmt"
	"net"
	"sync"
)

type Msg struct {
	Tipo  string   `json:"tipo"`
	Addr  string   `json:"nodeAddr"`
	Addrs []string `json:"addrs,omitempty"`
}

var (
	mu    sync.Mutex
	nodos []string
)

func main() {
	ln, err := net.Listen("tcp", "localhost:8000")
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println("[SEMILLA] escuchando en localhost:8000")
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
	var m Msg
	if json.NewDecoder(conn).Decode(&m) != nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	switch m.Tipo {
	case "REGISTRAR":
		nodos = append(nodos, m.Addr)
		fmt.Println("[SEMILLA] registrado", m.Addr, "->", nodos)
		json.NewEncoder(conn).Encode(Msg{Tipo: "OK"})
	case "PEERS":
		var otros []string
		for _, n := range nodos {
			if n != m.Addr {
				otros = append(otros, n)
			}
		}
		json.NewEncoder(conn).Encode(Msg{Tipo: "PEERS", Addrs: otros})
	}
}

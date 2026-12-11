// Semana 12 - Problema 2: Detección de caída de nodos por Heartbeat en malla
// Base: codehpp2p.go (registro + notificación) con mutex.
// Cada 3 s hace PING a todos los de addrs. Si un nodo falla 3 veces seguidas,
// se elimina de la bitácora y se avisa a los demás con BAJA.
// Uso: go run nodo.go
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"time"
)

const maxFallas = 3

type Mensaje struct {
	Tipo  string   `json:"tipo"` // REGISTRO, NUEVO, PING, BAJA
	Addr  string   `json:"addr"`
	Addrs []string `json:"addrs,omitempty"`
	Caido string   `json:"caido,omitempty"`
}

var (
	miAddr string
	mu     sync.Mutex // protege addrs y fallas
	addrs  []string
	fallas = map[string]int{}
)

func main() {
	in := bufio.NewReader(os.Stdin)
	fmt.Print("Mi dirección (ej. localhost:8001): ")
	miAddr = leer(in)
	fmt.Print("Dirección de un nodo de la red (Enter si soy el primero): ")
	remoto := leer(in)

	ln, err := net.Listen("tcp", miAddr)
	if err != nil {
		fmt.Println("No se pudo escuchar:", err)
		return
	}
	if remoto != "" {
		registrarCliente(remoto)
	}
	go heartbeat()
	servidor(ln)
}

func leer(r *bufio.Reader) string {
	s, _ := r.ReadString('\n')
	return strings.TrimSpace(s)
}

func servidor(ln net.Listener) {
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
	var msg Mensaje
	if err := json.NewDecoder(conn).Decode(&msg); err != nil {
		return
	}
	switch msg.Tipo {
	case "REGISTRO":
		mu.Lock()
		copia := append([]string{}, addrs...)
		addrs = append(addrs, msg.Addr)
		mu.Unlock()
		json.NewEncoder(conn).Encode(Mensaje{Tipo: "BITACORA", Addrs: copia})
		for _, a := range copia {
			go enviar(a, Mensaje{Tipo: "NUEVO", Addr: msg.Addr})
		}
		fmt.Println("Se unió", msg.Addr)
	case "NUEVO":
		mu.Lock()
		addrs = append(addrs, msg.Addr)
		mu.Unlock()
		fmt.Println("Notificado nuevo nodo", msg.Addr)
	case "PING":
		// basta con aceptar la conexión: el Dial del otro ya tuvo éxito
	case "BAJA":
		if quitar(msg.Caido) {
			fmt.Printf("[BAJA] %s avisó que %s cayó. Bitácora: %v\n", msg.Addr, msg.Caido, bitacora())
		}
	}
}

// quitar elimina addr de la bitácora; devuelve true si estaba.
func quitar(addr string) bool {
	mu.Lock()
	defer mu.Unlock()
	for i, a := range addrs {
		if a == addr {
			addrs = append(addrs[:i], addrs[i+1:]...)
			delete(fallas, addr)
			return true
		}
	}
	return false
}

func bitacora() []string {
	mu.Lock()
	defer mu.Unlock()
	return append([]string{}, addrs...)
}

func heartbeat() {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		for _, a := range bitacora() {
			go ping(a)
		}
	}
}

func ping(addr string) {
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err == nil {
		json.NewEncoder(conn).Encode(Mensaje{Tipo: "PING", Addr: miAddr})
		conn.Close()
		mu.Lock()
		fallas[addr] = 0
		mu.Unlock()
		return
	}
	mu.Lock()
	fallas[addr]++
	n := fallas[addr]
	mu.Unlock()
	fmt.Printf("[HEARTBEAT] %s no responde (%d/%d)\n", addr, n, maxFallas)
	if n >= maxFallas && quitar(addr) {
		vivos := bitacora()
		fmt.Printf("[CAIDA] %s eliminado. Bitácora: %v. Avisando a los demás...\n", addr, vivos)
		for _, v := range vivos {
			go enviar(v, Mensaje{Tipo: "BAJA", Addr: miAddr, Caido: addr})
		}
	}
}

func registrarCliente(remoto string) {
	conn, err := net.Dial("tcp", remoto)
	if err != nil {
		fmt.Println("No se pudo registrar en", remoto, err)
		return
	}
	defer conn.Close()
	json.NewEncoder(conn).Encode(Mensaje{Tipo: "REGISTRO", Addr: miAddr})
	var resp Mensaje
	json.NewDecoder(conn).Decode(&resp)
	mu.Lock()
	addrs = append(resp.Addrs, remoto)
	fmt.Println("Bitácora inicial recibida:", addrs)
	mu.Unlock()
}

func enviar(addr string, msg Mensaje) {
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		return
	}
	defer conn.Close()
	json.NewEncoder(conn).Encode(msg)
}

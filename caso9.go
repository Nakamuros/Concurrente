// TCP 1: Heartbeat monitor

// Idea: guardo un map[id]*Nodo con la hora del último ping,
// protegido con sync.Mutex. Una goroutine monitor revisa cada
// segundo con un time.Ticker y marca como INACTIVO todo nodo
// que lleve más de 10 s sin enviar señal.

package main

import (
	"bufio"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

const timeout = 10 * time.Second

type Nodo struct {
	ultimo time.Time
	activo bool
}

var (
	mu    sync.Mutex
	nodos = make(map[string]*Nodo)
)

func handle(conn net.Conn) {
	defer conn.Close()
	sc := bufio.NewScanner(conn)
	for sc.Scan() {
		// mensaje: PING <idNodo>
		p := strings.Fields(sc.Text())
		if len(p) != 2 || p[0] != "PING" {
			continue
		}
		id := p[1]
		mu.Lock()
		n, ok := nodos[id]
		if !ok {
			n = &Nodo{}
			nodos[id] = n
			fmt.Println("Nuevo nodo:", id)
		} else if !n.activo {
			fmt.Println("Nodo", id, "volvio a estar ACTIVO")
		}
		n.ultimo = time.Now()
		n.activo = true
		mu.Unlock()
		fmt.Fprintln(conn, "PONG")
	}
}

// Revisa cada segundo que nodos llevan mas de 10 s sin ping
func monitor() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		mu.Lock()
		for id, n := range nodos {
			if n.activo && time.Since(n.ultimo) > timeout {
				n.activo = false
				fmt.Printf("Nodo %s INACTIVO (sin senal hace %v)\n", id, time.Since(n.ultimo).Round(time.Second))
			}
		}
		mu.Unlock()
	}
}

func servidor() {
	ln, err := net.Listen("tcp", ":8006")
	if err != nil {
		panic(err)
	}
	defer ln.Close()
	go monitor()
	fmt.Println("Heartbeat monitor en :8006")
	for {
		conn, err := ln.Accept()
		if err != nil {
			continue
		}
		go handle(conn)
	}
}

// go run main.go client <id> <N segundos>
func cliente(id string, n int) {
	conn, err := net.Dial("tcp", "127.0.0.1:8006")
	if err != nil {
		panic(err)
	}
	defer conn.Close()
	r := bufio.NewReader(conn)
	for {
		fmt.Fprintf(conn, "PING %s\n", id)
		resp, err := r.ReadString('\n')
		if err != nil {
			fmt.Println("servidor cerro")
			return
		}
		fmt.Print(id, " <- ", resp)
		time.Sleep(time.Duration(n) * time.Second)
	}
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "client" {
		id, n := "nodo1", 3
		if len(os.Args) > 2 {
			id = os.Args[2]
		}
		if len(os.Args) > 3 {
			n, _ = strconv.Atoi(os.Args[3])
		}
		cliente(id, n)
	} else {
		servidor()
	}
}

/*
# Terminal 1
go run -race caso9.go
# Terminal 2: ping cada 2 s (siempre activo)
go run -race caso9.go client nodo1 2
# Terminal 3: ping cada 13 s (> 10 s, se marca inactivo y luego vuelve)
go run -race caso9.go client nodo2 13
# Cierra la Terminal 2 con Ctrl+C: a los 10 s nodo1 aparece INACTIVO
*/

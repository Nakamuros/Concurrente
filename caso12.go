// TCP 2: Proxy round-robin con 3 backends

// Idea: atomic.AddUint64 da un contador seguro
// entre goroutines, y n % 3 elige el backend.
// El proxy abre una conexión al backend elegido
// y copia los datos en ambos sentidos con dos io.Copy
// en goroutines. Cuando un lado cierra, termina.

package main

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"os"
	"sync/atomic"
)

var backends = []string{"127.0.0.1:9001", "127.0.0.1:9002", "127.0.0.1:9003"}
var siguiente uint64

// Elige el backend en orden circular (seguro con varias goroutines)
func elegirBackend() string {
	n := atomic.AddUint64(&siguiente, 1) - 1
	return backends[n%uint64(len(backends))]
}

func handleProxy(cliente net.Conn) {
	defer cliente.Close()
	addr := elegirBackend()
	backend, err := net.Dial("tcp", addr)
	if err != nil {
		fmt.Println("backend caido:", addr)
		fmt.Fprintln(cliente, "ERROR: backend no disponible")
		return
	}
	defer backend.Close()
	fmt.Println(cliente.RemoteAddr(), "->", addr)

	// Copiar en ambos sentidos hasta que uno cierre
	done := make(chan struct{}, 2)
	go func() { io.Copy(backend, cliente); done <- struct{}{} }()
	go func() { io.Copy(cliente, backend); done <- struct{}{} }()
	<-done
}

func proxy() {
	ln, err := net.Listen("tcp", ":9000")
	if err != nil {
		panic(err)
	}
	defer ln.Close()
	fmt.Println("Proxy round-robin en :9000 ->", backends)
	for {
		conn, err := ln.Accept()
		if err != nil {
			continue
		}
		go handleProxy(conn)
	}
}

// Backend simple: responde indicando quien atendio
func backend(port string) {
	ln, err := net.Listen("tcp", ":"+port)
	if err != nil {
		panic(err)
	}
	defer ln.Close()
	fmt.Println("Backend en :" + port)
	for {
		conn, err := ln.Accept()
		if err != nil {
			continue
		}
		go func(c net.Conn) {
			defer c.Close()
			sc := bufio.NewScanner(c)
			for sc.Scan() {
				fmt.Fprintf(c, "[backend %s] %s\n", port, sc.Text())
			}
		}(conn)
	}
}

// Cada cliente abre una conexion nueva -> le toca otro backend
func cliente(msg string) {
	conn, err := net.Dial("tcp", "127.0.0.1:9000")
	if err != nil {
		panic(err)
	}
	defer conn.Close()
	fmt.Fprintln(conn, msg)
	resp, _ := bufio.NewReader(conn).ReadString('\n')
	fmt.Print(resp)
}

func main() {
	if len(os.Args) < 2 {
		fmt.Println("uso: proxy | backend <puerto> | client <mensaje>")
		return
	}
	switch os.Args[1] {
	case "proxy":
		proxy()
	case "backend":
		backend(os.Args[2])
	case "client":
		msg := "hola"
		if len(os.Args) > 2 {
			msg = os.Args[2]
		}
		cliente(msg)
	}
}

/*
# Terminales 1, 2 y 3
go run -race caso12.go backend 9001
go run -race caso12.go backend 9002
go run -race caso12.go backend 9003
# Terminal 4
go run -race caso12.go proxy
# Terminal 5: ejecuta varias veces
go run -race caso12.go client msg1
go run -race caso12.go client msg2
*/

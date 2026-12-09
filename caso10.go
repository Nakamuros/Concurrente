// TCP 4: Límite de 5 conexiones con semáforo

// Idea: el semáforo es make(chan struct{}, 5). El select
// con default intenta ocupar un cupo sin bloquearse. Si el
// canal está lleno, rechaza al cliente y cierra la conexión.
// Cada handler libra su cupo con <-sem al terminar.

package main

import (
	"bufio"
	"fmt"
	"net"
	"os"
	"sync"
	"time"
)

const maxClientes = 5

var sem = make(chan struct{}, maxClientes) // semaforo de capacidad 5

func handle(conn net.Conn) {
	defer conn.Close()
	defer func() { <-sem }() // liberar el cupo al terminar
	fmt.Fprintf(conn, "BIENVENIDO (activos: %d/%d)\n", len(sem), maxClientes)
	sc := bufio.NewScanner(conn)
	for sc.Scan() {
		fmt.Fprintln(conn, "ECHO:", sc.Text())
	}
}

func servidor() {
	ln, err := net.Listen("tcp", ":8007")
	if err != nil {
		panic(err)
	}
	defer ln.Close()
	fmt.Println("Servidor con limite de", maxClientes, "conexiones en :8007")
	for {
		conn, err := ln.Accept()
		if err != nil {
			continue
		}
		select {
		case sem <- struct{}{}: // hay cupo
			fmt.Println("Aceptado", conn.RemoteAddr())
			go handle(conn)
		default: // semaforo lleno: rechazar sin bloquear
			fmt.Println("Rechazado", conn.RemoteAddr())
			fmt.Fprintln(conn, "RECHAZADO: servidor lleno")
			conn.Close()
		}
	}
}

// Lanza 7 clientes a la vez; cada uno se queda conectado 5 s
func cliente() {
	var wg sync.WaitGroup
	for i := 1; i <= 7; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			conn, err := net.Dial("tcp", "127.0.0.1:8007")
			if err != nil {
				fmt.Println(i, "error:", err)
				return
			}
			defer conn.Close()
			msg, _ := bufio.NewReader(conn).ReadString('\n')
			fmt.Printf("cliente %d: %s", i, msg)
			time.Sleep(5 * time.Second)
		}(i)
		time.Sleep(100 * time.Millisecond)
	}
	wg.Wait()
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "client" {
		cliente()
	} else {
		servidor()
	}
}

/*
# Terminal 1
go run -race caso10.go
# Terminal 2 (lanza 7 clientes: 5 aceptados, 2 rechazados)
go run -race caso10.go client
*/

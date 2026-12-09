// TCP 3: Autenticación custom (AUTH token_secret)

// Idea: el servidor lee la primera línea con un plazo
// de 5 s (SetReadDeadline). Si la línea no es AUTH token_secret,
// responde ERROR y hace return, y el defer conn.Close() cierra la
// conexión de inmediato. Si el token es válido, quita el plazo y
// el servidor funciona como eco.

package main

import (
	"bufio"
	"fmt"
	"net"
	"os"
	"strings"
	"time"
)

const token = "token_secret"

func handle(conn net.Conn) {
	defer conn.Close()
	r := bufio.NewReader(conn)

	// 1) El primer mensaje debe ser AUTH <token> (con 5 s de plazo)
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	linea, err := r.ReadString('\n')
	if err != nil {
		fmt.Println("Sin AUTH, cerrando", conn.RemoteAddr())
		return
	}
	if strings.TrimSpace(linea) != "AUTH "+token {
		fmt.Println("Token invalido de", conn.RemoteAddr())
		fmt.Fprintln(conn, "ERROR: autenticacion fallida")
		return // defer cierra la conexion de inmediato
	}
	conn.SetReadDeadline(time.Time{}) // quitar el plazo
	fmt.Fprintln(conn, "OK autenticado")
	fmt.Println("Autenticado", conn.RemoteAddr())

	// 2) Ya autenticado: servicio normal (eco)
	for {
		msg, err := r.ReadString('\n')
		if err != nil {
			return
		}
		fmt.Fprint(conn, "ECHO: ", msg)
	}
}

func servidor() {
	ln, err := net.Listen("tcp", ":8008")
	if err != nil {
		panic(err)
	}
	defer ln.Close()
	fmt.Println("Servidor con AUTH en :8008")
	for {
		conn, err := ln.Accept()
		if err != nil {
			continue
		}
		go handle(conn)
	}
}

// go run main.go client <token>
func cliente(tok string) {
	conn, err := net.Dial("tcp", "127.0.0.1:8008")
	if err != nil {
		panic(err)
	}
	defer conn.Close()
	r := bufio.NewReader(conn)
	fmt.Fprintf(conn, "AUTH %s\n", tok)
	resp, err := r.ReadString('\n')
	if err != nil {
		fmt.Println("conexion cerrada por el servidor")
		return
	}
	fmt.Print(resp)
	if !strings.HasPrefix(resp, "OK") {
		return
	}
	in := bufio.NewScanner(os.Stdin)
	for in.Scan() {
		fmt.Fprintln(conn, in.Text())
		resp, err := r.ReadString('\n')
		if err != nil {
			return
		}
		fmt.Print(resp)
	}
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "client" {
		tok := token
		if len(os.Args) > 2 {
			tok = os.Args[2]
		}
		cliente(tok)
	} else {
		servidor()
	}
}

/*
# Terminal 1
go run -race caso11.go
# Terminal 2: token correcto (luego escribe mensajes)
go run -race caso11.go client token_secret
# Terminal 3: token incorrecto -> "ERROR: autenticacion fallida" y se cierra
go run -race caso11.go client otro
*/

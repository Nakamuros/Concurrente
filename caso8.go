// TCP 5: Calculadora RPC con JSON-Lines

// Idea: json.Encoder escribe cada objeto seguido de \n (eso ya es JSON-Lines),
// y json.Decoder lee objeto por objeto desde la conexión. Usa una goroutine por cliente.

package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
)

type Request struct {
	Op string  `json:"op"`
	A  float64 `json:"a"`
	B  float64 `json:"b"`
}

type Response struct {
	Result float64 `json:"result"`
	Error  string  `json:"error,omitempty"`
}

func calcular(req Request) Response {
	switch req.Op {
	case "sum":
		return Response{Result: req.A + req.B}
	case "sub":
		return Response{Result: req.A - req.B}
	case "mul":
		return Response{Result: req.A * req.B}
	case "div":
		if req.B == 0 {
			return Response{Error: "division entre cero"}
		}
		return Response{Result: req.A / req.B}
	}
	return Response{Error: "operacion desconocida: " + req.Op}
}

func handle(conn net.Conn) {
	defer conn.Close()
	dec := json.NewDecoder(conn) // lee un objeto JSON por linea
	enc := json.NewEncoder(conn) // Encode agrega '\n' al final (JSON-Lines)
	for {
		var req Request
		if err := dec.Decode(&req); err != nil {
			return // EOF o JSON invalido: cerramos
		}
		resp := calcular(req)
		fmt.Printf("[%s] %+v -> %+v\n", conn.RemoteAddr(), req, resp)
		enc.Encode(resp)
	}
}

func servidor() {
	ln, err := net.Listen("tcp", ":8005")
	if err != nil {
		panic(err)
	}
	defer ln.Close()
	fmt.Println("Calculadora JSON-Lines en :8005")
	for {
		conn, err := ln.Accept()
		if err != nil {
			continue
		}
		go handle(conn) // una goroutine por cliente
	}
}

// El usuario escribe: sum 10 20
func cliente() {
	conn, err := net.Dial("tcp", "127.0.0.1:8005")
	if err != nil {
		panic(err)
	}
	defer conn.Close()
	enc := json.NewEncoder(conn)
	dec := json.NewDecoder(conn)
	in := bufio.NewScanner(os.Stdin)
	fmt.Println("Escribe: <op> <a> <b>   (op = sum, sub, mul, div)")
	for in.Scan() {
		p := strings.Fields(in.Text())
		if len(p) != 3 {
			fmt.Println("formato: sum 10 20")
			continue
		}
		a, _ := strconv.ParseFloat(p[1], 64)
		b, _ := strconv.ParseFloat(p[2], 64)
		enc.Encode(Request{Op: p[0], A: a, B: b}) // {"op":"sum","a":10,"b":20}\n
		var resp Response
		if err := dec.Decode(&resp); err != nil {
			fmt.Println("servidor cerro:", err)
			return
		}
		if resp.Error != "" {
			fmt.Println("Error:", resp.Error)
		} else {
			fmt.Println("Resultado:", resp.Result)
		}
	}
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "client" {
		cliente()
	} else {
		servidor()
	}
}

// # Terminal 1
// go run -race caso8.go
// # Terminal 2  (escribe: sum 10 20 / div 5 0 / mul 3 4)
// go run -race caso8.go client

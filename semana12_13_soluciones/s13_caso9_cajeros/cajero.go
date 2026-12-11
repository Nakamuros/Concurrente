// Semana 13 - Caso 9: Cajeros sobre cuenta compartida con Ricart-Agrawala (base 132agrawala1.go)
// Uso (3 terminales):
//
//	go run cajero.go -port 8001 -peers 8002,8003 -retiro 4000
//	go run cajero.go -port 8002 -peers 8001,8003 -retiro 4000
//	go run cajero.go -port 8003 -peers 8001,8002 -retiro 4000
//
// Presionar ENTER en los 3 para iniciar la negociación de tickets.
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"net"
	"os"
	"strings"
	"time"
)

const boveda = "localhost:9100"

type Info struct {
	Tipo     string `json:"tipo"` // SENDNUM | START
	NodeNum  int    `json:"nodeNum"`
	NodeAddr string `json:"nodeAddr"`
}

type MyInfo struct {
	contMsg  int
	first    bool
	nextNum  int
	nextAddr string
}

type Peticion struct {
	Op     string  `json:"op"`
	Cajero string  `json:"cajero"`
	Saldo  float64 `json:"saldo"`
}

var (
	addrs    []string
	myNum    int
	myAddr   string
	retiro   float64
	canStart chan bool
	chMyInfo chan MyInfo // monitor: protege MyInfo sin mutex
)

func main() {
	port := flag.String("port", "8001", "Puerto local")
	peers := flag.String("peers", "8002,8003", "Puertos de los otros cajeros")
	monto := flag.Float64("retiro", 4000, "Monto a retirar")
	ticket := flag.Int("ticket", 0, "Ticket fijo (0 = aleatorio)")
	flag.Parse()

	myAddr = "localhost:" + *port
	retiro = *monto
	for _, p := range strings.Split(*peers, ",") {
		addrs = append(addrs, "localhost:"+strings.TrimSpace(p))
	}
	myNum = *ticket
	if myNum == 0 {
		myNum = rand.New(rand.NewSource(time.Now().UnixNano())).Intn(1000000)
	}
	fmt.Printf("[Cajero %s] ticket=%d, quiere retirar S/ %.2f\n", myAddr, myNum, retiro)

	canStart = make(chan bool)
	chMyInfo = make(chan MyInfo)
	go func() { chMyInfo <- MyInfo{0, true, 1 << 30, ""} }()

	go func() {
		fmt.Println("Presione ENTER para solicitar la sección crítica...")
		bufio.NewReader(os.Stdin).ReadString('\n')
		for _, a := range addrs {
			go send(a, Info{"SENDNUM", myNum, myAddr})
		}
	}()
	server()
}

// menor: orden total (ticket, dirección) para que un empate no rompa la exclusión
func menor(n1 int, a1 string, n2 int, a2 string) bool {
	return n1 < n2 || (n1 == n2 && a1 < a2)
}

func server() {
	ln, err := net.Listen("tcp", myAddr)
	if err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
	defer ln.Close()
	for {
		conn, err := ln.Accept()
		if err != nil {
			continue
		}
		go handle(conn)
	}
}

func handle(conn net.Conn) {
	defer conn.Close()
	var info Info
	if err := json.NewDecoder(conn).Decode(&info); err != nil {
		return
	}
	switch info.Tipo {
	case "SENDNUM":
		myInfo := <-chMyInfo
		if menor(info.NodeNum, info.NodeAddr, myNum, myAddr) {
			myInfo.first = false
		} else if menor(info.NodeNum, info.NodeAddr, myInfo.nextNum, myInfo.nextAddr) {
			myInfo.nextNum = info.NodeNum
			myInfo.nextAddr = info.NodeAddr
		}
		myInfo.contMsg++
		go func() { chMyInfo <- myInfo }()
		if myInfo.contMsg == len(addrs) {
			if myInfo.first {
				criticalSection()
			} else {
				canStart <- true
			}
		}
	case "START":
		<-canStart
		criticalSection()
	}
}

func criticalSection() {
	fmt.Printf(">>> [%s] ENTRA A SC (ticket %d)\n", myAddr, myNum)
	saldo := pedirBoveda(Peticion{Op: "LEER", Cajero: myAddr}).Saldo
	time.Sleep(500 * time.Millisecond) // simula procesamiento: aquí habría carrera sin SC
	if saldo >= retiro {
		nuevo := saldo - retiro
		pedirBoveda(Peticion{Op: "ACTUALIZAR", Cajero: myAddr, Saldo: nuevo})
		fmt.Printf("    [%s] Retiro de S/ %.2f APROBADO. Saldo: %.2f -> %.2f\n", myAddr, retiro, saldo, nuevo)
	} else {
		fmt.Printf("    [%s] Retiro RECHAZADO: fondos insuficientes (saldo S/ %.2f)\n", myAddr, saldo)
	}
	fmt.Printf("<<< [%s] SALE DE SC\n", myAddr)

	myInfo := <-chMyInfo
	if myInfo.nextAddr == "" {
		fmt.Println("Soy el último cajero de la ronda")
	} else {
		fmt.Printf("Pasando turno a %s (ticket %d)\n", myInfo.nextAddr, myInfo.nextNum)
		send(myInfo.nextAddr, Info{Tipo: "START"})
	}
}

func pedirBoveda(p Peticion) Peticion {
	var resp Peticion
	conn, err := net.Dial("tcp", boveda)
	if err != nil {
		fmt.Println("Bóveda no disponible:", err)
		return resp
	}
	defer conn.Close()
	json.NewEncoder(conn).Encode(p)
	json.NewDecoder(conn).Decode(&resp)
	return resp
}

func send(addr string, msg Info) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		fmt.Println("No se pudo enviar a", addr)
		return
	}
	defer conn.Close()
	json.NewEncoder(conn).Encode(msg)
}

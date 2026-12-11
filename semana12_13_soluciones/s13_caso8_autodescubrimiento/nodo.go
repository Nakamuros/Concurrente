// Semana 13 - Caso 8: Ricart-Agrawala (132agrawala1.go) SIN ingresar puertos a mano.
// Al arrancar se registra en la semilla; al presionar ENTER le pide la lista addrs
// y recién ahí difunde SENDNUM.
// Uso: go run semilla.go   y luego en cada terminal:  go run nodo.go -port 8001   (8002, 8003...)
// Levante TODOS los nodos antes de presionar ENTER en cualquiera.
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"net"
	"os"
	"time"
)

const semilla = "localhost:8000"

type Info struct {
	Tipo     string   `json:"tipo"`
	NodeNum  int      `json:"nodeNum"`
	NodeAddr string   `json:"nodeAddr"`
	Addrs    []string `json:"addrs,omitempty"`
}

type MyInfo struct {
	contMsg  int
	first    bool
	nextNum  int
	nextAddr string
}

var (
	addrs    []string
	myNum    int
	myAddr   string
	listo    = make(chan bool) // se cierra cuando ya conozco addrs
	canStart chan bool
	chMyInfo chan MyInfo
)

func main() {
	port := flag.String("port", "8001", "Puerto local")
	flag.Parse()
	myAddr = "localhost:" + *port
	myNum = rand.New(rand.NewSource(time.Now().UnixNano())).Intn(1000000)

	canStart = make(chan bool)
	chMyInfo = make(chan MyInfo)
	go func() { chMyInfo <- MyInfo{0, true, 1 << 30, ""} }()

	ln, err := net.Listen("tcp", myAddr)
	if err != nil {
		fmt.Println(err)
		return
	}
	// 1. registro en la semilla (bootstrapping)
	pedirSemilla(Info{Tipo: "REGISTRAR", NodeAddr: myAddr})
	fmt.Printf("[%s] registrado en la semilla. Ticket=%d\n", myAddr, myNum)

	go func() {
		fmt.Println("Presione ENTER cuando todos los nodos estén arriba...")
		bufio.NewReader(os.Stdin).ReadString('\n')
		// 2. obtener addrs automáticamente
		addrs = pedirSemilla(Info{Tipo: "PEERS", NodeAddr: myAddr}).Addrs
		fmt.Printf("[%s] addrs descubiertas: %v\n", myAddr, addrs)
		close(listo)
		// 3. fase SENDNUM normal
		for _, a := range addrs {
			go send(a, Info{Tipo: "SENDNUM", NodeNum: myNum, NodeAddr: myAddr})
		}
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			continue
		}
		go handle(conn)
	}
}

func pedirSemilla(m Info) Info {
	var r Info
	conn, err := net.Dial("tcp", semilla)
	if err != nil {
		fmt.Println("Semilla no disponible:", err)
		os.Exit(1)
	}
	defer conn.Close()
	json.NewEncoder(conn).Encode(m)
	json.NewDecoder(conn).Decode(&r)
	return r
}

func handle(conn net.Conn) {
	defer conn.Close()
	var info Info
	if json.NewDecoder(conn).Decode(&info) != nil {
		return
	}
	<-listo // si un SENDNUM llega antes de conocer addrs, espera (len(addrs) aún no vale)
	switch info.Tipo {
	case "SENDNUM":
		myInfo := <-chMyInfo
		if info.NodeNum < myNum || (info.NodeNum == myNum && info.NodeAddr < myAddr) {
			myInfo.first = false
		} else if info.NodeNum < myInfo.nextNum {
			myInfo.nextNum, myInfo.nextAddr = info.NodeNum, info.NodeAddr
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
	fmt.Printf(">>> [%s] SECCION CRITICA (ticket %d)\n", myAddr, myNum)
	time.Sleep(time.Second)
	myInfo := <-chMyInfo
	if myInfo.nextAddr == "" {
		fmt.Println("Soy el último :)")
	} else {
		fmt.Printf("Siguiente: %s (%d)\n", myInfo.nextAddr, myInfo.nextNum)
		send(myInfo.nextAddr, Info{Tipo: "START"})
	}
}

func send(addr string, m Info) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return
	}
	defer conn.Close()
	json.NewEncoder(conn).Encode(m)
}

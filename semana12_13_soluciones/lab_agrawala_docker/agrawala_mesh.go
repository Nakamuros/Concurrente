// Laboratorio Ricart-Agrawala con Docker Compose
//
//	Actividad 2: desempate cuando dos nodos tienen el mismo ticket -> (NodeNum, NodeAddr)
//	Actividad 3: varias rondas sin reiniciar contenedores -> resetState() al terminar el turno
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

type Info struct {
	Tipo     string `json:"tipo"`
	NodeNum  int    `json:"nodeNum"`
	NodeAddr string `json:"nodeAddr"`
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
	nodeName string
	scWorkMs int
	ronda    int // solo lo toca quien tiene el turno
	canStart = make(chan bool)
	chMyInfo = make(chan MyInfo)
)

func main() {
	nameFlag := flag.String("name", getEnv("NODE_NAME", "nodo1"), "Nombre del nodo")
	portFlag := flag.Int("port", 9000, "Puerto TCP de escucha")
	peersFlag := flag.String("peers", getEnv("PEERS", ""), "Pares separados por coma")
	ticketFlag := flag.Int("ticket", 0, "Ticket inicial (0 = aleatorio)")
	scFlag := flag.Int("sc_ms", 1500, "Duración simulada en SC (ms)")
	flag.Parse()

	nodeName = *nameFlag
	scWorkMs = *scFlag
	myAddr = fmt.Sprintf("%s:%d", nodeName, *portFlag)
	for _, p := range strings.Split(*peersFlag, ",") {
		if c := strings.TrimSpace(p); c != "" && c != myAddr {
			addrs = append(addrs, c)
		}
	}
	if *ticketFlag > 0 {
		myNum = *ticketFlag
	} else {
		myNum = rand.New(rand.NewSource(time.Now().UnixNano())).Intn(9000) + 100
	}
	resetState()
	fmt.Printf("[%s] NODO LISTO | Addr: %s | Ticket: %d | Pares: %v\n", nodeName, myAddr, myNum, addrs)
	server(fmt.Sprintf("0.0.0.0:%d", *portFlag))
}

// ACTIVIDAD 3: en vez de crear canales nuevos (lo que generaría carreras sobre las variables
// globales), se deposita un estado limpio en el mismo canal monitor.
func resetState() {
	go func() { chMyInfo <- MyInfo{contMsg: 0, first: true, nextNum: 9999999, nextAddr: ""} }()
}

// ACTIVIDAD 2: orden total. Si los tickets empatan, gana la dirección menor alfabéticamente.
func antesQue(num1 int, addr1 string, num2 int, addr2 string) bool {
	return num1 < num2 || (num1 == num2 && addr1 < addr2)
}

func getEnv(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return fallback
}

func server(listenAddr string) {
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		fmt.Printf("[%s ERROR] No se pudo abrir %s: %v\n", nodeName, listenAddr, err)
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
	msg, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		return
	}
	var info Info
	if json.Unmarshal([]byte(msg), &info) != nil {
		return
	}
	switch info.Tipo {
	case "TRIGGER":
		fmt.Printf("[%s] TRIGGER -> difundiendo ticket %d\n", nodeName, myNum)
		out := Info{Tipo: "SENDNUM", NodeNum: myNum, NodeAddr: myAddr}
		for _, a := range addrs {
			go send(a, out)
		}
	case "SENDNUM":
		myInfo := <-chMyInfo
		fmt.Printf("[%s] SENDNUM de %s ticket=%d\n", nodeName, info.NodeAddr, info.NodeNum)
		// ANTES: info.NodeNum < myNum  (con empate ninguno se marcaba first=false -> 2 en SC)
		if antesQue(info.NodeNum, info.NodeAddr, myNum, myAddr) {
			myInfo.first = false
		} else if antesQue(info.NodeNum, info.NodeAddr, myInfo.nextNum, myInfo.nextAddr) {
			myInfo.nextNum = info.NodeNum
			myInfo.nextAddr = info.NodeAddr
		}
		myInfo.contMsg++
		go func() { chMyInfo <- myInfo }()
		if myInfo.contMsg == len(addrs) {
			if myInfo.first {
				fmt.Printf("[%s] ¡TENGO EL MENOR TICKET (%d)! Entrando a SC...\n", nodeName, myNum)
				criticalSection()
			} else {
				fmt.Printf("[%s] Esperando START...\n", nodeName)
				canStart <- true
			}
		}
	case "START":
		<-canStart
		criticalSection()
	}
}

func criticalSection() {
	ronda++
	fmt.Printf(">>> [%s | %s] ENTRANDO A SC (Ticket=%d, ronda %d)\n",
		time.Now().Format("15:04:05.000"), nodeName, myNum, ronda)
	time.Sleep(time.Duration(scWorkMs) * time.Millisecond)
	fmt.Printf("<<< [%s | %s] SALIENDO DE SC\n", time.Now().Format("15:04:05.000"), nodeName)

	myInfo := <-chMyInfo // saco el estado de esta ronda (ya no se devuelve)
	if myInfo.nextAddr == "" {
		fmt.Printf("[%s] Soy el ÚLTIMO de la ronda %d.\n", nodeName, ronda)
	} else {
		fmt.Printf("[%s] Cediendo turno a %s (Ticket=%d)\n", nodeName, myInfo.nextAddr, myInfo.nextNum)
		send(myInfo.nextAddr, Info{Tipo: "START", NodeNum: myNum, NodeAddr: myAddr})
	}
	resetState() // ACTIVIDAD 3: listo para el siguiente TRIGGER
}

func send(addr string, msg Info) {
	b, _ := json.Marshal(msg)
	for i := 1; i <= 5; i++ {
		conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
		if err == nil {
			fmt.Fprintln(conn, string(b))
			conn.Close()
			return
		}
		time.Sleep(400 * time.Millisecond)
	}
	fmt.Printf("[%s ERROR] No se pudo enviar %s a %s\n", nodeName, msg.Tipo, addr)
}

// Laboratorio Consenso - Ejercicio 2: quórum con falla de un nodo
// Problema original: consensus() solo decide cuando len(info) == N. Si nodo5 está caído
// nunca llega su voto, len(info) se queda en 4 y los nodos esperan para siempre.
// Solución: al llegar el primer voto de una ronda se arranca un timeout. Se decide:
//   - de inmediato si llegan los N votos, o
//   - al vencer el timeout si hay al menos quórum = N/2 + 1 votos (si no, "SIN QUÓRUM").
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"net"
	"os"
	"strings"
	"time"
)

const (
	cnum = iota
	opa
	opb
	ctrigger
)

type tmsg struct {
	Code int    `json:"code"`
	Addr string `json:"addr"`
	Op   int    `json:"op"`
}

// Estado de una ronda; vive dentro del canal monitor chInfo
type Ronda struct {
	id    int
	votos map[string]int
	timer bool // ya se lanzó el timeout de esta ronda
}

var (
	localAddr string
	nodeName  string
	myVote    int
	delayMs   int
	timeoutMs int
	addrs     []string
	chInfo    = make(chan Ronda)
)

func main() {
	nameFlag := flag.String("name", getEnv("NODE_NAME", "nodo1"), "Nombre del nodo")
	portFlag := flag.Int("port", 8000, "Puerto TCP")
	peersFlag := flag.String("peers", getEnv("PEERS", ""), "Pares separados por coma")
	voteFlag := flag.Int("vote", 0, "1=A, 2=B, 0=aleatorio")
	delayFlag := flag.Int("delay_ms", 300, "Retardo antes de difundir (ms)")
	toFlag := flag.Int("timeout_ms", 3000, "Timeout para decidir con quórum (ms)")
	flag.Parse()

	nodeName, delayMs, timeoutMs = *nameFlag, *delayFlag, *toFlag
	localAddr = fmt.Sprintf("%s:%d", nodeName, *portFlag)
	for _, p := range strings.Split(*peersFlag, ",") {
		if c := strings.TrimSpace(p); c != "" && c != localAddr {
			addrs = append(addrs, c)
		}
	}
	if *voteFlag == opa || *voteFlag == opb {
		myVote = *voteFlag
	} else {
		myVote = rand.New(rand.NewSource(time.Now().UnixNano())).Intn(2) + 1
	}
	go func() { chInfo <- Ronda{id: 1, votos: map[string]int{}} }()

	fmt.Printf("[%s] LISTO | voto=%s | N=%d | quórum=%d\n", nodeName, nombre(myVote), len(addrs)+1, quorum())
	server(fmt.Sprintf("0.0.0.0:%d", *portFlag))
}

func quorum() int { return (len(addrs)+1)/2 + 1 }

func nombre(op int) string {
	if op == opa {
		return "A"
	}
	return "B"
}

func getEnv(k, f string) string {
	if v, ok := os.LookupEnv(k); ok && v != "" {
		return v
	}
	return f
}

func server(addr string) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatal(err)
	}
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
	var msg tmsg
	if json.NewDecoder(conn).Decode(&msg) != nil {
		return
	}
	switch msg.Code {
	case ctrigger:
		propio := tmsg{Code: cnum, Addr: localAddr, Op: myVote}
		consensus(propio)
		time.Sleep(time.Duration(delayMs) * time.Millisecond)
		for _, a := range addrs {
			go send(a, propio)
		}
	case cnum:
		fmt.Printf("[%s] voto de %s -> %s\n", nodeName, msg.Addr, nombre(msg.Op))
		consensus(msg)
	}
}

func consensus(msg tmsg) {
	r := <-chInfo
	r.votos[msg.Addr] = msg.Op
	if !r.timer {
		r.timer = true
		id := r.id
		time.AfterFunc(time.Duration(timeoutMs)*time.Millisecond, func() { porTimeout(id) })
	}
	if len(r.votos) == len(addrs)+1 {
		decidir(r.votos, "todos los votos")
		r = Ronda{id: r.id + 1, votos: map[string]int{}}
	}
	go func() { chInfo <- r }()
}

func porTimeout(id int) {
	r := <-chInfo
	if r.id == id { // la ronda sigue abierta: faltan votos
		if len(r.votos) >= quorum() {
			decidir(r.votos, fmt.Sprintf("timeout con quórum %d/%d", len(r.votos), len(addrs)+1))
		} else {
			fmt.Printf(">>> [%s] SIN QUÓRUM (%d de %d necesarios). No se decide.\n", nodeName, len(r.votos), quorum())
		}
		r = Ronda{id: r.id + 1, votos: map[string]int{}}
	}
	go func() { chInfo <- r }()
}

func decidir(votos map[string]int, motivo string) {
	ca, cb := 0, 0
	for _, op := range votos {
		if op == opa {
			ca++
		} else {
			cb++
		}
	}
	res := "B"
	if ca > cb { // empate -> B (igual que la guía)
		res = "A"
	}
	fmt.Printf(">>> [%s] (%s) A=%d B=%d -> ¡GO %s!\n", nodeName, motivo, ca, cb, res)
}

func send(addr string, msg tmsg) {
	for i := 1; i <= 3; i++ {
		conn, err := net.DialTimeout("tcp", addr, time.Second)
		if err == nil {
			json.NewEncoder(conn).Encode(msg)
			conn.Close()
			return
		}
		time.Sleep(300 * time.Millisecond)
	}
	log.Printf("[%s] no se pudo enviar voto a %s (¿caído?)\n", nodeName, addr)
}

// Semana 13 - Caso 3 + Caso 7 (base 132agrawala1.go)
//
//	Caso 3: el ticket es un reloj de Lamport y el empate se rompe con el puerto:
//	        prioridad = (Timestamp, Puerto) con tieneMayorPrioridad(t1,p1,t2,p2).
//	Caso 7: START se envía con net.DialTimeout(2s). Si el sucesor no responde,
//	        se salta al siguiente de la lista ordenada de tickets recibidos.
//
// Uso (3 terminales; -clock fuerza empates si todos usan el mismo valor):
//
//	go run nodo.go -port 8001 -peers 8002,8003 -clock 0
//	go run nodo.go -port 8002 -peers 8001,8003 -clock 0
//	go run nodo.go -port 8003 -peers 8001,8002 -clock 0
//
// ENTER en cada consola para pedir la sección crítica.
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Info struct {
	Tipo      string `json:"tipo"` // SENDNUM | START
	Timestamp int    `json:"timestamp"`
	Puerto    int    `json:"puerto"`
}

type Ticket struct {
	Timestamp int
	Puerto    int
}

// MyInfo: estado protegido por el canal monitor chMyInfo
type MyInfo struct {
	contMsg int
	tickets []Ticket // tickets de los pares (para saber a quién saltar si alguien cae)
}

var (
	miPuerto int
	peers    []int
	miTicket Ticket
	scMs     int

	muReloj sync.Mutex
	reloj   int // reloj lógico de Lamport

	canStart chan bool
	chMyInfo chan MyInfo
)

func main() {
	port := flag.Int("port", 8001, "Puerto local")
	ps := flag.String("peers", "8002,8003", "Puertos de los pares")
	clock := flag.Int("clock", 0, "Valor inicial del reloj de Lamport (iguales = empate forzado)")
	sc := flag.Int("sc_ms", 2000, "Duración de la sección crítica (ms)")
	flag.Parse()
	miPuerto, reloj, scMs = *port, *clock, *sc
	for _, p := range strings.Split(*ps, ",") {
		n, _ := strconv.Atoi(strings.TrimSpace(p))
		peers = append(peers, n)
	}

	canStart = make(chan bool)
	chMyInfo = make(chan MyInfo)
	go func() { chMyInfo <- MyInfo{} }()

	// El ticket se fija ANTES de escuchar (como myNum en 132agrawala1): si se fijara al
	// presionar ENTER, un SENDNUM que llegue antes se compararía contra un ticket vacío.
	reloj++ // evento local: decidir pedir la SC
	miTicket = Ticket{reloj, miPuerto}
	fmt.Printf("[%d] Mi ticket (Timestamp, Puerto) = (%d, %d)\n", miPuerto, miTicket.Timestamp, miPuerto)

	go func() {
		fmt.Printf("[%d] ENTER para solicitar la SC...\n", miPuerto)
		bufio.NewReader(os.Stdin).ReadString('\n')
		for _, p := range peers {
			go send(p, Info{"SENDNUM", miTicket.Timestamp, miPuerto})
		}
	}()
	server()
}

// tieneMayorPrioridad: true si (t1,p1) va antes que (t2,p2). Orden total sin empates.
func tieneMayorPrioridad(t1, p1, t2, p2 int) bool {
	if t1 != t2 {
		return t1 < t2
	}
	return p1 < p2 // desempate determinista por puerto
}

func server() {
	ln, err := net.Listen("tcp", fmt.Sprintf("localhost:%d", miPuerto))
	if err != nil {
		fmt.Println(err)
		os.Exit(1)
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
	var info Info
	if err := json.NewDecoder(conn).Decode(&info); err != nil {
		return
	}
	switch info.Tipo {
	case "SENDNUM":
		muReloj.Lock()
		if info.Timestamp > reloj { // regla de Lamport: max(local, recibido) + 1
			reloj = info.Timestamp
		}
		reloj++
		muReloj.Unlock()

		myInfo := <-chMyInfo
		myInfo.tickets = append(myInfo.tickets, Ticket{info.Timestamp, info.Puerto})
		myInfo.contMsg++
		completo := myInfo.contMsg == len(peers)
		yoPrimero := true
		if completo {
			for _, t := range myInfo.tickets {
				if tieneMayorPrioridad(t.Timestamp, t.Puerto, miTicket.Timestamp, miTicket.Puerto) {
					yoPrimero = false
				}
			}
		}
		go func() { chMyInfo <- myInfo }()

		if completo {
			if yoPrimero {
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

// sucesores: los pares con menor prioridad que yo, ordenados (el 1.º es nextAddr)
func sucesores(ts []Ticket) []Ticket {
	var res []Ticket
	for _, t := range ts {
		if tieneMayorPrioridad(miTicket.Timestamp, miTicket.Puerto, t.Timestamp, t.Puerto) {
			res = append(res, t)
		}
	}
	sort.Slice(res, func(i, j int) bool {
		return tieneMayorPrioridad(res[i].Timestamp, res[i].Puerto, res[j].Timestamp, res[j].Puerto)
	})
	return res
}

func criticalSection() {
	fmt.Printf(">>> [%d] ENTRA A SC con (%d,%d)\n", miPuerto, miTicket.Timestamp, miTicket.Puerto)
	time.Sleep(time.Duration(scMs) * time.Millisecond)
	fmt.Printf("<<< [%d] SALE DE SC\n", miPuerto)

	myInfo := <-chMyInfo
	sig := sucesores(myInfo.tickets)
	go func() { chMyInfo <- myInfo }()

	for _, t := range sig {
		if send(t.Puerto, Info{Tipo: "START", Puerto: miPuerto}) {
			fmt.Printf("[%d] START entregado a %d\n", miPuerto, t.Puerto)
			return
		}
		fmt.Printf("[%d] %d no responde (timeout). Bypass al siguiente sucesor...\n", miPuerto, t.Puerto)
	}
	fmt.Printf("[%d] Soy el último (o no quedan sucesores vivos)\n", miPuerto)
}

func send(puerto int, msg Info) bool {
	conn, err := net.DialTimeout("tcp", fmt.Sprintf("localhost:%d", puerto), 2*time.Second)
	if err != nil {
		return false
	}
	defer conn.Close()
	return json.NewEncoder(conn).Encode(msg) == nil
}

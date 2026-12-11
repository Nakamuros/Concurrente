// Semana 12 - Problema 3: Alerta sísmica IoT (gossip con fanout 3 + deduplicación por UUID)
// Base: codehpp2p.go (registro + notificación) con mutex.
// Comando en consola:  SISMO <magnitud>   (si magnitud >= 6.0 se dispara la alerta)
// Uso: go run nodo.go
package main

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	mrand "math/rand"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

const fanout = 3

type Alerta struct {
	UUID      string  `json:"uuid"`
	Origen    string  `json:"origen"`
	Magnitud  float64 `json:"magnitud"`
	Saltos    int     `json:"saltos"`
	Timestamp string  `json:"timestamp"`
}

type Mensaje struct {
	Tipo   string   `json:"tipo"` // REGISTRO, NUEVO, ALERTA
	Addr   string   `json:"addr"`
	Addrs  []string `json:"addrs,omitempty"`
	Alerta *Alerta  `json:"alerta,omitempty"`
}

var (
	miAddr string

	muAddrs sync.Mutex
	addrs   []string

	muVistos sync.Mutex
	vistos   = map[string]bool{} // UUIDs ya procesados (deduplicación)
)

func main() {
	in := bufio.NewReader(os.Stdin)
	fmt.Print("Mi dirección (ej. localhost:8001): ")
	miAddr = leer(in)
	fmt.Print("Dirección de un nodo de la red (Enter si soy el primero): ")
	remoto := leer(in)

	ln, err := net.Listen("tcp", miAddr)
	if err != nil {
		fmt.Println("No se pudo escuchar:", err)
		return
	}
	go servidor(ln)
	if remoto != "" {
		registrarCliente(remoto)
	}

	fmt.Println("Comando: SISMO <magnitud>")
	for {
		linea, err := in.ReadString('\n')
		if err != nil {
			select {} // sin consola: sigue atendiendo la red
		}
		p := strings.Fields(linea)
		if len(p) == 2 && strings.ToUpper(p[0]) == "SISMO" {
			mag, _ := strconv.ParseFloat(p[1], 64)
			if mag < 6.0 {
				fmt.Println("Evento menor, no se alerta")
				continue
			}
			a := &Alerta{UUID: nuevoUUID(), Origen: miAddr, Magnitud: mag,
				Timestamp: time.Now().Format("15:04:05.000")}
			procesarAlerta(a, "")
		}
	}
}

func leer(r *bufio.Reader) string {
	s, _ := r.ReadString('\n')
	return strings.TrimSpace(s)
}

func nuevoUUID() string {
	b := make([]byte, 16)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func servidor(ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			continue
		}
		go manejar(conn)
	}
}

func manejar(conn net.Conn) {
	defer conn.Close()
	var msg Mensaje
	if err := json.NewDecoder(conn).Decode(&msg); err != nil {
		return
	}
	switch msg.Tipo {
	case "REGISTRO":
		muAddrs.Lock()
		copia := append([]string{}, addrs...)
		addrs = append(addrs, msg.Addr)
		muAddrs.Unlock()
		json.NewEncoder(conn).Encode(Mensaje{Tipo: "BITACORA", Addrs: copia})
		for _, a := range copia {
			go enviar(a, Mensaje{Tipo: "NUEVO", Addr: msg.Addr})
		}
	case "NUEVO":
		muAddrs.Lock()
		addrs = append(addrs, msg.Addr)
		muAddrs.Unlock()
	case "ALERTA":
		procesarAlerta(msg.Alerta, msg.Addr)
	}
}

// procesarAlerta: si el UUID es nuevo lo marca, lo muestra y lo reenvía a 3 pares al azar.
func procesarAlerta(a *Alerta, desde string) {
	muVistos.Lock()
	if vistos[a.UUID] {
		muVistos.Unlock()
		return // duplicado: se descarta, así el gossip termina
	}
	vistos[a.UUID] = true
	muVistos.Unlock()

	fmt.Printf("[ALERTA SISMICA] %.1f Mw desde %s | uuid=%s.. | saltos=%d\n",
		a.Magnitud, a.Origen, a.UUID[:8], a.Saltos)

	// elegir hasta 3 pares aleatorios distintos, sin devolverla a quien me la envió
	muAddrs.Lock()
	candidatos := []string{}
	for _, x := range addrs {
		if x != desde {
			candidatos = append(candidatos, x)
		}
	}
	muAddrs.Unlock()
	mrand.Shuffle(len(candidatos), func(i, j int) { candidatos[i], candidatos[j] = candidatos[j], candidatos[i] })
	if len(candidatos) > fanout {
		candidatos = candidatos[:fanout]
	}
	sig := *a
	sig.Saltos++
	for _, c := range candidatos {
		go enviar(c, Mensaje{Tipo: "ALERTA", Addr: miAddr, Alerta: &sig})
	}
}

func registrarCliente(remoto string) {
	conn, err := net.Dial("tcp", remoto)
	if err != nil {
		fmt.Println("No se pudo registrar en", remoto, err)
		return
	}
	defer conn.Close()
	json.NewEncoder(conn).Encode(Mensaje{Tipo: "REGISTRO", Addr: miAddr})
	var resp Mensaje
	json.NewDecoder(conn).Decode(&resp)
	muAddrs.Lock()
	addrs = append(resp.Addrs, remoto)
	muAddrs.Unlock()
}

func enviar(addr string, msg Mensaje) {
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		return
	}
	defer conn.Close()
	json.NewEncoder(conn).Encode(msg)
}

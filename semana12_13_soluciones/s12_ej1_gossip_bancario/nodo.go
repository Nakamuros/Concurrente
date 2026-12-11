// Semana 12 - Problema 1: Monitoreo de transacciones bancarias (Gossip en malla)
// Base: codehpp2p.go (registro + notificación) pero con mutex y un solo puerto por nodo.
// Uso: go run nodo.go   (pide su dirección y la de un nodo de la red)
// Comandos en consola:  RETIRO <tarjeta> <monto>   |   VER
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

const limiteDiario = 2000.0

type Transaccion struct {
	TarjetaID string  `json:"tarjetaId"`
	Monto     float64 `json:"monto"`
	Timestamp string  `json:"timestamp"`
}

type Mensaje struct {
	Tipo  string       `json:"tipo"` // REGISTRO, NUEVO, RETIRO
	Addr  string       `json:"addr"`
	Addrs []string     `json:"addrs,omitempty"`
	Tx    *Transaccion `json:"tx,omitempty"`
}

var (
	miAddr string

	muAddrs sync.Mutex // protege addrs (en codehpp2p no estaba protegida)
	addrs   []string

	muSaldos sync.RWMutex // protege el acumulado por tarjeta
	gastado  = map[string]float64{}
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

	fmt.Println("Comandos: RETIRO <tarjeta> <monto> | VER")
	for {
		linea, err := in.ReadString('\n')
		if err != nil {
			select {} // sin consola: el nodo sigue atendiendo la red
		}
		partes := strings.Fields(linea)
		if len(partes) == 0 {
			continue
		}
		switch strings.ToUpper(partes[0]) {
		case "RETIRO":
			if len(partes) != 3 {
				fmt.Println("Uso: RETIRO <tarjeta> <monto>")
				continue
			}
			monto, err := strconv.ParseFloat(partes[2], 64)
			if err != nil {
				fmt.Println("Monto inválido")
				continue
			}
			procesarRetiro(partes[1], monto)
		case "VER":
			muSaldos.RLock()
			fmt.Println("Acumulado del día por tarjeta:", gastado)
			muSaldos.RUnlock()
		}
	}
}

func leer(r *bufio.Reader) string {
	s, _ := r.ReadString('\n')
	return strings.TrimSpace(s)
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
	case "REGISTRO": // (puerto 9000 en codehpp2p) un nodo nuevo pide unirse
		muAddrs.Lock()
		copia := append([]string{}, addrs...)
		addrs = append(addrs, msg.Addr)
		muAddrs.Unlock()
		// 1. le devuelvo la bitácora
		json.NewEncoder(conn).Encode(Mensaje{Tipo: "BITACORA", Addrs: copia})
		// 2. aviso a todos los demás que llegó alguien
		for _, a := range copia {
			go enviar(a, Mensaje{Tipo: "NUEVO", Addr: msg.Addr})
		}
		fmt.Println("Bitácora actualizada:", copia, "+", msg.Addr)
	case "NUEVO": // (puerto 9001 en codehpp2p) me avisan de un nodo nuevo
		muAddrs.Lock()
		addrs = append(addrs, msg.Addr)
		fmt.Println("Bitácora notificada:", addrs)
		muAddrs.Unlock()
	case "RETIRO": // gossip: otro nodo procesó un retiro
		muSaldos.Lock()
		gastado[msg.Tx.TarjetaID] += msg.Tx.Monto
		total := gastado[msg.Tx.TarjetaID]
		muSaldos.Unlock()
		fmt.Printf("[GOSSIP de %s] %s retiró %.2f a las %s (acumulado %.2f)\n",
			msg.Addr, msg.Tx.TarjetaID, msg.Tx.Monto, msg.Tx.Timestamp, total)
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
	fmt.Println("Bitácora inicial recibida:", addrs)
	muAddrs.Unlock()
}

func procesarRetiro(tarjeta string, monto float64) {
	muSaldos.Lock()
	if gastado[tarjeta]+monto > limiteDiario {
		fmt.Printf("RECHAZADO: %s superaría el límite diario (%.2f + %.2f > %.2f)\n",
			tarjeta, gastado[tarjeta], monto, limiteDiario)
		muSaldos.Unlock()
		return
	}
	gastado[tarjeta] += monto
	muSaldos.Unlock()

	tx := &Transaccion{TarjetaID: tarjeta, Monto: monto, Timestamp: time.Now().Format("15:04:05")}
	fmt.Printf("APROBADO: %s retira %.2f. Propagando a la malla...\n", tarjeta, monto)

	muAddrs.Lock()
	copia := append([]string{}, addrs...)
	muAddrs.Unlock()
	for _, a := range copia {
		go enviar(a, Mensaje{Tipo: "RETIRO", Addr: miAddr, Tx: tx})
	}
}

func enviar(addr string, msg Mensaje) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		fmt.Println("No se pudo contactar", addr)
		return
	}
	defer conn.Close()
	json.NewEncoder(conn).Encode(msg)
}

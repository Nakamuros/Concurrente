// participante.go - Nodo participante del 2PC (Pago o Inventario)
// Uso:
//
//	go run participante.go -rol PAGO       -puerto 9002
//	go run participante.go -rol INVENTARIO -puerto 9003
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"sync"
)

type Mensaje struct {
	Tipo     string  `json:"tipo"`
	Origen   string  `json:"origen"`
	TxID     string  `json:"tx_id"`
	Monto    float64 `json:"monto"`
	Producto string  `json:"producto"`
	Cantidad int     `json:"cantidad"`
}

var (
	rol        string
	saldo      = 500.0                        // recurso del nodo PAGO
	stock      = map[string]int{"laptop": 10} // recurso del nodo INVENTARIO
	pendientes = map[string]Mensaje{}         // reservas hechas en PREPARE, por TxID
	mu         sync.Mutex
)

func main() {
	r := flag.String("rol", "PAGO", "PAGO o INVENTARIO")
	puerto := flag.String("puerto", "9002", "Puerto local")
	flag.Parse()
	rol = *r

	ln, err := net.Listen("tcp", "localhost:"+*puerto)
	if err != nil {
		panic(err)
	}
	defer ln.Close()
	fmt.Printf("[%s] Participante 2PC en %s | saldo=%.2f stock=%v\n", rol, *puerto, saldo, stock)

	for {
		conn, err := ln.Accept()
		if err == nil {
			go atender(conn)
		}
	}
}

func atender(conn net.Conn) {
	defer conn.Close()
	var msg Mensaje
	if err := json.NewDecoder(conn).Decode(&msg); err != nil {
		return
	}
	resp := Mensaje{Origen: rol, TxID: msg.TxID}

	mu.Lock()
	switch msg.Tipo {
	case "PREPARE":
		// Verifica si PUEDE hacer su parte y, si puede, RESERVA el recurso
		if puedeReservar(msg) {
			reservar(msg)
			pendientes[msg.TxID] = msg
			resp.Tipo = "READY"
		} else {
			resp.Tipo = "ABORT"
		}
		fmt.Printf("[%s] PREPARE %s -> voto %s\n", rol, msg.TxID, resp.Tipo)

	case "COMMIT":
		delete(pendientes, msg.TxID) // la reserva se vuelve definitiva
		resp.Tipo = "ACK"
		fmt.Printf("[%s] COMMIT %s aplicado | saldo=%.2f stock=%v\n", rol, msg.TxID, saldo, stock)

	case "ROLLBACK":
		if p, ok := pendientes[msg.TxID]; ok {
			liberar(p) // deshacer la reserva
			delete(pendientes, msg.TxID)
		}
		resp.Tipo = "ACK"
		fmt.Printf("[%s] ROLLBACK %s | saldo=%.2f stock=%v\n", rol, msg.TxID, saldo, stock)
	}
	mu.Unlock()

	json.NewEncoder(conn).Encode(resp) // respuesta por la misma conexion
}

// Las tres funciones siguientes se llaman con mu tomado
func puedeReservar(m Mensaje) bool {
	if rol == "PAGO" {
		return saldo >= m.Monto
	}
	return stock[m.Producto] >= m.Cantidad
}

func reservar(m Mensaje) {
	if rol == "PAGO" {
		saldo -= m.Monto
	} else {
		stock[m.Producto] -= m.Cantidad
	}
}

func liberar(m Mensaje) {
	if rol == "PAGO" {
		saldo += m.Monto
	} else {
		stock[m.Producto] += m.Cantidad
	}
}

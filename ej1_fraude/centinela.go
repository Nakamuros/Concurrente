// centinela.go - Inyecta transacciones de prueba en la entrada del pipeline (9001)
// Orden de arranque: nodo3_alerta -> nodo2_pais -> nodo1_monto -> centinela
package main

import (
	"encoding/json"
	"fmt"
	"net"
	"time"
)

type Transaccion struct {
	ID     string  `json:"id"`
	Cuenta string  `json:"cuenta"`
	Monto  float64 `json:"monto"`
	Pais   string  `json:"pais"`
}

type Mensaje struct {
	Tipo        string      `json:"tipo"`
	Origen      string      `json:"origen"`
	Transaccion Transaccion `json:"transaccion"`
	Motivos     []string    `json:"motivos"`
}

func main() {
	txs := []Transaccion{
		{"TX1", "C-100", 120.50, "PE"},   // monto bajo -> muere en nodo 1
		{"TX2", "C-200", 9800.00, "PE"},  // monto alto, pais normal -> muere en nodo 2
		{"TX3", "C-300", 15000.00, "KY"}, // monto alto + Islas Caiman -> ALERTA
		{"TX4", "C-400", 300.00, "PA"},   // pais raro pero monto bajo -> muere en nodo 1
		{"TX5", "C-500", 7200.00, "RU"},  // -> ALERTA
	}
	for _, tx := range txs {
		enviarJSON("localhost:9001", Mensaje{Tipo: "TX", Origen: "CENTINELA", Transaccion: tx})
		time.Sleep(100 * time.Millisecond)
	}
}

func enviarJSON(dir string, msg Mensaje) {
	conn, err := net.Dial("tcp", dir)
	if err != nil {
		fmt.Println("[CENTINELA ERROR]", err)
		return
	}
	defer conn.Close()
	json.NewEncoder(conn).Encode(msg)
	fmt.Printf("[CENTINELA] %s enviada\n", msg.Transaccion.ID)
}

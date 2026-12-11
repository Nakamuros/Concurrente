// centinela.go - Envia transacciones de compra al coordinador (9001)
// Orden: participante PAGO -> participante INVENTARIO -> coordinador -> centinela
package main

import (
	"encoding/json"
	"fmt"
	"net"
	"time"
)

type Mensaje struct {
	Tipo     string  `json:"tipo"`
	Origen   string  `json:"origen"`
	TxID     string  `json:"tx_id"`
	Monto    float64 `json:"monto"`
	Producto string  `json:"producto"`
	Cantidad int     `json:"cantidad"`
}

func main() {
	txs := []Mensaje{
		{TxID: "T1", Monto: 200, Producto: "laptop", Cantidad: 3},  // ambos READY -> COMMIT
		{TxID: "T2", Monto: 1000, Producto: "laptop", Cantidad: 1}, // saldo insuficiente -> ROLLBACK
		{TxID: "T3", Monto: 100, Producto: "laptop", Cantidad: 50}, // sin stock -> ROLLBACK
	}
	for _, tx := range txs {
		tx.Tipo, tx.Origen = "TX", "CENTINELA"
		conn, err := net.Dial("tcp", "localhost:9001")
		if err != nil {
			fmt.Println("[CENTINELA ERROR]", err)
			return
		}
		json.NewEncoder(conn).Encode(tx)
		conn.Close()
		fmt.Println("[CENTINELA] Transaccion enviada:", tx.TxID)
		time.Sleep(500 * time.Millisecond)
	}
}

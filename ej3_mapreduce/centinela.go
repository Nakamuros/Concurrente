// centinela.go - Envia un lote de logs de firewall/sshd al master (9001)
// Orden: agregador -> 3 workers -> master -> centinela
package main

import (
	"encoding/json"
	"fmt"
	"net"
)

type Mensaje struct {
	Tipo     string   `json:"tipo"`
	Origen   string   `json:"origen"`
	Lineas   []string `json:"lineas"`
	Conteo   int      `json:"conteo"`
	Segmento int      `json:"segmento"`
}

func main() {
	logs := []string{
		"sshd[101]: Failed password for root from 10.0.0.5 port 22",
		"sshd[102]: Accepted password for angel from 10.0.0.8 port 22",
		"kernel: UFW BLOCK IN=eth0 SRC=8.8.8.8",
		"sshd[103]: Invalid user admin from 45.33.1.2",
		"sshd[104]: Failed password for invalid user test from 45.33.1.2",
		"nginx: GET /index.html 200",
		"sshd[105]: Failed password for root from 10.0.0.5 port 22",
		"cron[200]: job started",
		"sshd[106]: Accepted publickey for deploy",
		"sshd[107]: Failed password for ubuntu from 77.1.1.1",
	} // fallos esperados: 101,103,104,105,107 = 5
	conn, err := net.Dial("tcp", "localhost:9001")
	if err != nil {
		fmt.Println("[CENTINELA ERROR]", err)
		return
	}
	defer conn.Close()
	json.NewEncoder(conn).Encode(Mensaje{Tipo: "LOGS", Origen: "CENTINELA", Lineas: logs})
	fmt.Printf("[CENTINELA] %d lineas de log enviadas al master\n", len(logs))
}

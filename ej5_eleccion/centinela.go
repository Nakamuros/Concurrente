// centinela.go - Simula que un nodo detecta la caida del lider y le ordena
// iniciar la eleccion.  Uso: go run centinela.go -a 9003
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net"
)

type Mensaje struct {
	Tipo      string `json:"tipo"`
	Origen    string `json:"origen"`
	Candidato int    `json:"candidato"`
}

func main() {
	destino := flag.String("a", "9003", "Puerto del nodo que inicia la eleccion")
	flag.Parse()
	conn, err := net.Dial("tcp", "localhost:"+*destino)
	if err != nil {
		fmt.Println("[CENTINELA ERROR]", err)
		return
	}
	defer conn.Close()
	json.NewEncoder(conn).Encode(Mensaje{Tipo: "INICIAR", Origen: "CENTINELA"})
	fmt.Println("[CENTINELA] INICIAR enviado a", *destino)
}

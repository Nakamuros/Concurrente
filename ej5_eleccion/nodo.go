// nodo.go - Eleccion de lider en anillo (Chang y Roberts)
// Anillo: 9001 -> 9002 -> 9003 -> 9004 -> 9001
// Uso (4 terminales, cada nodo con un ID unico):
//
//	go run nodo.go -id 3 -puerto 9001
//	go run nodo.go -id 7 -puerto 9002
//	go run nodo.go -id 2 -puerto 9003
//	go run nodo.go -id 9 -puerto 9004   <- lider inicial (mayor ID)
//
// Luego "matar" al lider (Ctrl+C en 9004) y ejecutar el centinela.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"strings"
	"sync"
)

type Mensaje struct {
	Tipo      string `json:"tipo"`      // "INICIAR", "ELECCION", "COORDINADOR"
	Origen    string `json:"origen"`    // puerto del emisor
	Candidato int    `json:"candidato"` // mayor ID visto (ELECCION) o ID del lider (COORDINADOR)
}

var (
	miID         int
	miPuerto     string
	anillo       []string
	participante bool // ya estoy participando en una eleccion
	lider        int  // ID del coordinador conocido
	mu           sync.Mutex
)

func main() {
	id := flag.Int("id", 1, "ID unico del proceso")
	puerto := flag.String("puerto", "9001", "Puerto local")
	lista := flag.String("anillo", "9001,9002,9003,9004", "Puertos del anillo en orden")
	flag.Parse()
	miID, miPuerto, anillo = *id, *puerto, strings.Split(*lista, ",")

	ln, err := net.Listen("tcp", "localhost:"+miPuerto)
	if err != nil {
		panic(err)
	}
	defer ln.Close()
	fmt.Printf("[NODO %s | ID %d] Listo en el anillo %v\n", miPuerto, miID, anillo)

	for {
		conn, err := ln.Accept()
		if err == nil {
			go manejar(conn)
		}
	}
}

func manejar(conn net.Conn) {
	defer conn.Close()
	var msg Mensaje
	if err := json.NewDecoder(conn).Decode(&msg); err != nil {
		return
	}

	mu.Lock()
	var reenviar *Mensaje // decidimos con el lock tomado, enviamos despues de soltarlo
	switch msg.Tipo {

	case "INICIAR": // este nodo detecto la caida del lider
		fmt.Printf("[NODO %s] Lider caido detectado. Inicio eleccion con mi ID %d\n", miPuerto, miID)
		participante = true
		reenviar = &Mensaje{Tipo: "ELECCION", Candidato: miID}

	case "ELECCION":
		switch {
		case msg.Candidato > miID:
			fmt.Printf("[NODO %s] ELECCION(%d) > mi ID %d -> reenvio igual\n", miPuerto, msg.Candidato, miID)
			participante = true
			reenviar = &Mensaje{Tipo: "ELECCION", Candidato: msg.Candidato}
		case msg.Candidato < miID && !participante:
			fmt.Printf("[NODO %s] ELECCION(%d) < mi ID %d -> me propongo yo\n", miPuerto, msg.Candidato, miID)
			participante = true
			reenviar = &Mensaje{Tipo: "ELECCION", Candidato: miID}
		case msg.Candidato < miID && participante:
			fmt.Printf("[NODO %s] ELECCION(%d) < mi ID %d y ya participo -> DESCARTO\n", miPuerto, msg.Candidato, miID)
		case msg.Candidato == miID:
			// Mi propio ID dio la vuelta completa: soy el mayor
			fmt.Printf("[NODO %s] Mi ID %d dio la vuelta. ¡SOY EL NUEVO LIDER!\n", miPuerto, miID)
			lider = miID
			participante = false
			reenviar = &Mensaje{Tipo: "COORDINADOR", Candidato: miID}
		}

	case "COORDINADOR":
		if msg.Candidato == miID {
			fmt.Printf("[NODO %s] El anuncio dio la vuelta. Eleccion terminada.\n", miPuerto)
		} else {
			lider = msg.Candidato
			participante = false
			fmt.Printf("[NODO %s] Nuevo coordinador: ID %d\n", miPuerto, lider)
			reenviar = &Mensaje{Tipo: "COORDINADOR", Candidato: msg.Candidato}
		}
	}
	mu.Unlock()

	if reenviar != nil {
		reenviar.Origen = miPuerto
		enviarSucesor(*reenviar)
	}
}

// enviarSucesor manda al siguiente nodo vivo del anillo (salta los caidos)
func enviarSucesor(msg Mensaje) {
	pos := 0
	for i, p := range anillo {
		if p == miPuerto {
			pos = i
		}
	}
	for salto := 1; salto < len(anillo); salto++ {
		sig := anillo[(pos+salto)%len(anillo)]
		conn, err := net.Dial("tcp", "localhost:"+sig)
		if err != nil {
			fmt.Printf("[NODO %s] Sucesor %s no responde (caido), salto al siguiente\n", miPuerto, sig)
			continue
		}
		json.NewEncoder(conn).Encode(msg)
		conn.Close()
		return
	}
}

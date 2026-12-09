// agente.go - Red P2P de agentes que validan claves de historias clínicas (HC)
// Basado en codehpp2p.go: registro (bitácora) + notificación a todos (malla)
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"math/rand"
	"net"
	"os"
	"strings"
	"sync"
	"time"
)

// ---------- Mensajes JSON (punto 2) ----------
const (
	tipoRegistro     = "REGISTRO"     // nuevo agente -> agente de la red
	tipoBitacora     = "BITACORA"     // respuesta al registro con la lista de pares
	tipoNotificacion = "NOTIFICACION" // aviso de un nuevo miembro
	tipoOperacion    = "OPERACION"    // solicitud de operación con una clave
	tipoConsulta     = "CONSULTA"     // agente -> otros agentes: ¿conoces esta clave?
	tipoRespuesta    = "RESPUESTA"    // respuesta a OPERACION o CONSULTA
)

type Mensaje struct {
	Tipo     string   `json:"tipo"`
	Addr     string   `json:"addr"`               // dirección del remitente / nuevo miembro
	Clave    string   `json:"clave,omitempty"`    // clave de la HC
	Bitacora []string `json:"bitacora,omitempty"` // lista de pares
	Conocida bool     `json:"conocida"`           // true si algún agente conoce la clave
	Texto    string   `json:"texto,omitempty"`
}

// ---------- Estado compartido protegido (punto 10) ----------
var (
	hostAddr string // dirección de este agente (ej. localhost:8000)

	muAddrs sync.Mutex
	addrs   []string // bitácora de pares (como en codehpp2p)

	muClaves sync.RWMutex
	claves   []string // claves que conoce este agente
)

const vocales = "AEIOU"
const timeout = 3 * time.Second

// ---------- Punto 1: generar 1..10 claves con formato vocal+2 dígitos(1-9)+vocal ----------
func generarClave() string {
	return fmt.Sprintf("%c%d%d%c",
		vocales[rand.Intn(5)], rand.Intn(9)+1, rand.Intn(9)+1, vocales[rand.Intn(5)])
}

func generarClaves() []string {
	n := rand.Intn(10) + 1
	lista := make([]string, 0, n)
	for len(lista) < n {
		c := generarClave()
		if !contiene(lista, c) { // sin repetidas
			lista = append(lista, c)
		}
	}
	return lista
}

func claveValida(c string) bool {
	return len(c) == 4 &&
		strings.ContainsRune(vocales, rune(c[0])) &&
		c[1] >= '1' && c[1] <= '9' &&
		c[2] >= '1' && c[2] <= '9' &&
		strings.ContainsRune(vocales, rune(c[3]))
}

func contiene(lista []string, x string) bool {
	for _, v := range lista {
		if v == x {
			return true
		}
	}
	return false
}

// Acceso seguro a las listas (copias para no usar el slice fuera del lock)
func conoceClave(c string) bool {
	muClaves.RLock()
	defer muClaves.RUnlock()
	return contiene(claves, c)
}

func copiaAddrs() []string {
	muAddrs.Lock()
	defer muAddrs.Unlock()
	return append([]string(nil), addrs...)
}

func agregarAddr(a string) {
	muAddrs.Lock()
	defer muAddrs.Unlock()
	if a != hostAddr && !contiene(addrs, a) {
		addrs = append(addrs, a)
	}
}

// ---------- Utilidades de red con JSON ----------
// enviarRecibir: abre conexión, envía un mensaje JSON y espera la respuesta JSON
func enviarRecibir(remoto string, msg Mensaje) (Mensaje, error) {
	var resp Mensaje
	con, err := net.DialTimeout("tcp", remoto, timeout)
	if err != nil {
		return resp, err
	}
	defer con.Close()
	con.SetDeadline(time.Now().Add(timeout)) // evita bloqueos infinitos (deadlock entre nodos)
	if err = json.NewEncoder(con).Encode(msg); err != nil {
		return resp, err
	}
	err = json.NewDecoder(con).Decode(&resp)
	return resp, err
}

// enviar: solo envía (notificación, no espera respuesta)
func enviar(remoto string, msg Mensaje) {
	con, err := net.DialTimeout("tcp", remoto, timeout)
	if err != nil {
		fmt.Println("No se pudo notificar a", remoto)
		return
	}
	defer con.Close()
	json.NewEncoder(con).Encode(msg)
}

// ---------- Servidor: un solo puerto, despacha según el tipo de mensaje ----------
func registrarService() {
	ln, err := net.Listen("tcp", hostAddr)
	if err != nil {
		fmt.Println("Error al escuchar en", hostAddr, ":", err)
		os.Exit(1)
	}
	defer ln.Close()
	for {
		con, err := ln.Accept()
		if err != nil {
			continue
		}
		go manejador(con) // una goroutine por conexión
	}
}

func manejador(con net.Conn) {
	defer con.Close()
	con.SetDeadline(time.Now().Add(2 * timeout))
	var msg Mensaje
	if err := json.NewDecoder(con).Decode(&msg); err != nil {
		return
	}
	switch msg.Tipo {
	case tipoRegistro:
		handlerRegistro(con, msg)
	case tipoNotificacion:
		handlerNotificador(msg)
	case tipoOperacion:
		handlerOperacion(con, msg)
	case tipoConsulta:
		handlerConsulta(con, msg)
	}
}

// ---------- Punto 4: el nuevo agente solicita su registro (cliente) ----------
func registrarCliente(remoto string) {
	resp, err := enviarRecibir(remoto, Mensaje{Tipo: tipoRegistro, Addr: hostAddr})
	if err != nil {
		fmt.Println("No se pudo registrar con", remoto, ":", err)
		return
	}
	// recibe la bitácora y agrega también al agente que lo registró
	for _, a := range resp.Bitacora {
		agregarAddr(a)
	}
	agregarAddr(remoto)
	fmt.Println("Bitácora inicial recibida:", copiaAddrs())
}

// ---------- Punto 5: un agente de la red acepta el registro (servidor) ----------
func handlerRegistro(con net.Conn, msg Mensaje) {
	// 1. Devolver la bitácora actual en JSON
	bitacora := copiaAddrs()
	json.NewEncoder(con).Encode(Mensaje{Tipo: tipoBitacora, Addr: hostAddr, Bitacora: bitacora})
	// 2. Comunicar a todos los pares la incorporación del nuevo agente
	comunicarTodos(msg.Addr, bitacora)
	// 3. Actualizar la bitácora local
	agregarAddr(msg.Addr)
	fmt.Println("\n[REGISTRO] Nuevo agente", msg.Addr, "- Bitácora:", copiaAddrs())
}

// ---------- Punto 6: notificar a todos de un nuevo miembro ----------
func comunicarTodos(nuevo string, pares []string) {
	var wg sync.WaitGroup
	for _, p := range pares {
		if p == nuevo {
			continue
		}
		wg.Add(1)
		go func(destino string) {
			defer wg.Done()
			enviar(destino, Mensaje{Tipo: tipoNotificacion, Addr: nuevo})
		}(p)
	}
	wg.Wait()
}

// el agente notificado agrega al nuevo miembro a su lista
func handlerNotificador(msg Mensaje) {
	agregarAddr(msg.Addr)
	fmt.Println("\n[NOTIFICACION] Nuevo miembro", msg.Addr, "- Bitácora:", copiaAddrs())
}

// ---------- Punto 7: solicitud de operación (cliente) ----------
func solicitarOperacion(clave string) {
	// se envía a un agente cualquiera de la red (o a sí mismo si está solo)
	destinos := append(copiaAddrs(), hostAddr)
	destino := destinos[rand.Intn(len(destinos))]
	fmt.Printf("Enviando clave %s al agente %s...\n", clave, destino)

	resp, err := enviarRecibir(destino, Mensaje{Tipo: tipoOperacion, Addr: hostAddr, Clave: clave})
	if err != nil {
		fmt.Println("Error en la operación:", err)
		return
	}
	if resp.Conocida {
		fmt.Printf(">>> RECHAZADA: la clave %s es conocida en la red. %s\n", clave, resp.Texto)
	} else {
		fmt.Printf(">>> BIENVENIDO: operación con clave %s APROBADA. %s\n", clave, resp.Texto)
	}
}

// ---------- Punto 8: el agente recibe la solicitud y verifica en su lista ----------
func handlerOperacion(con net.Conn, msg Mensaje) {
	resp := Mensaje{Tipo: tipoRespuesta, Addr: hostAddr, Clave: msg.Clave}
	if conoceClave(msg.Clave) {
		resp.Conocida = true
		resp.Texto = "La conoce el agente " + hostAddr
	} else {
		// Punto 9: no la conoce -> consulta a todos los demás
		quien := consultarTodos(msg.Clave)
		resp.Conocida = quien != ""
		if resp.Conocida {
			resp.Texto = "La conoce el agente " + quien
		} else {
			resp.Texto = "Ningún agente la conoce"
		}
	}
	fmt.Printf("\n[OPERACION] clave %s de %s -> conocida=%v (%s)\n", msg.Clave, msg.Addr, resp.Conocida, resp.Texto)
	json.NewEncoder(con).Encode(resp)
}

// ---------- Punto 9: consultar a todos los demás agentes (fan-out / fan-in) ----------
func consultarTodos(clave string) string {
	pares := copiaAddrs()                       // copia: no se mantiene el lock durante la red
	resultados := make(chan string, len(pares)) // buffer: ninguna goroutine queda bloqueada
	var wg sync.WaitGroup
	for _, p := range pares {
		wg.Add(1)
		go func(destino string) {
			defer wg.Done()
			resp, err := enviarRecibir(destino, Mensaje{Tipo: tipoConsulta, Addr: hostAddr, Clave: clave})
			if err == nil && resp.Conocida {
				resultados <- destino
			}
		}(p)
	}
	wg.Wait()
	close(resultados)
	for quien := range resultados {
		return quien // basta con que uno la conozca
	}
	return ""
}

// el agente consultado solo revisa su propia lista (no reenvía: evita ciclos)
func handlerConsulta(con net.Conn, msg Mensaje) {
	conocida := conoceClave(msg.Clave)
	fmt.Printf("\n[CONSULTA] %s pregunta por %s -> %v\n", msg.Addr, msg.Clave, conocida)
	json.NewEncoder(con).Encode(Mensaje{Tipo: tipoRespuesta, Addr: hostAddr, Clave: msg.Clave, Conocida: conocida})
}

// ---------- Punto 3: main pide su dirección y la de un agente de la red ----------
func main() {
	rand.Seed(time.Now().UnixNano())
	in := bufio.NewReader(os.Stdin) // un único lector de consola

	fmt.Print("Ingrese su dirección (ej. localhost:8000): ")
	hostAddr, _ = in.ReadString('\n')
	hostAddr = strings.TrimSpace(hostAddr)

	muClaves.Lock()
	claves = generarClaves()
	fmt.Println("Mis claves:", claves)
	muClaves.Unlock()

	go registrarService() // servidor en segundo plano
	time.Sleep(100 * time.Millisecond)

	fmt.Print("Ingrese la dirección de un agente de la red (Enter si es el primero): ")
	remoto, _ := in.ReadString('\n')
	remoto = strings.TrimSpace(remoto)
	if remoto != "" {
		registrarCliente(remoto)
	}

	// Bucle de operaciones por consola
	for {
		fmt.Print("\nClave de HC a validar (o 'pares' / 'claves'): ")
		linea, err := in.ReadString('\n')
		if err != nil {
			select {} // sin consola (stdin cerrado): el agente sigue atendiendo la red
		}
		linea = strings.ToUpper(strings.TrimSpace(linea))
		switch {
		case linea == "":
		case linea == "PARES":
			fmt.Println("Pares:", copiaAddrs())
		case linea == "CLAVES":
			muClaves.RLock()
			fmt.Println("Mis claves:", claves)
			muClaves.RUnlock()
		case !claveValida(linea):
			fmt.Println("Formato inválido. Use vocal + 2 dígitos (1-9) + vocal, ej. A23O")
		default:
			solicitarOperacion(linea)
		}
	}
}

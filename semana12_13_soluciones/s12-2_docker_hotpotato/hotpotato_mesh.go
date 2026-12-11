// Semana 12-2 - Reto 3: Hot Potato en malla tolerante a caída de un contenedor
// Cambios respecto al código de la guía:
//  1. addrs protegido con sync.Mutex (varias goroutines lo leen y ahora también lo modifican)
//  2. enviarHP: si un par falla tras 3 reintentos se elimina de addrs y el token se reenvía a otro vivo
//  3. (opcional, para probar en local) -port y pares con forma host:puerto
package main

import (
	"bufio"
	"flag"
	"fmt"
	"math/rand"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	nodeName string
	hostIP   string
	port     int
	mu       sync.Mutex // protege addrs
	addrs    []string
)

func main() {
	nameFlag := flag.String("name", getEnv("NODE_NAME", "nodo-p2p"), "Nombre del nodo")
	peersFlag := flag.String("peers", getEnv("PEERS", ""), "Pares separados por coma")
	portFlag := flag.Int("port", 9002, "Puerto de escucha")
	flag.Parse()
	nodeName = *nameFlag
	port = *portFlag
	hostIP = devolverIP()

	for _, p := range strings.Split(*peersFlag, ",") {
		p = strings.TrimSpace(p)
		if p != "" && p != nodeName && p != hostIP {
			addrs = append(addrs, p)
		}
	}
	fmt.Printf("[%s] NODO INICIADO | IP: %s | Puerto: %d | Pares: %v\n", nodeName, hostIP, port, addrs)
	hotpotatoService()
}

func getEnv(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return fallback
}

func devolverIP() string {
	ifaces, err := net.Interfaces()
	if err != nil {
		return "127.0.0.1"
	}
	for _, iface := range ifaces {
		if iface.Flags&net.FlagLoopback != 0 || iface.Flags&net.FlagUp == 0 {
			continue
		}
		dirs, _ := iface.Addrs()
		for _, d := range dirs {
			if ipNet, ok := d.(*net.IPNet); ok && ipNet.IP.To4() != nil {
				return ipNet.IP.To4().String()
			}
		}
	}
	return "127.0.0.1"
}

func hotpotatoService() {
	ln, err := net.Listen("tcp", fmt.Sprintf("0.0.0.0:%d", port))
	if err != nil {
		fmt.Printf("[%s] No se pudo abrir puerto %d: %v\n", nodeName, port, err)
		os.Exit(1)
	}
	defer ln.Close()
	for {
		conn, err := ln.Accept()
		if err != nil {
			continue
		}
		go handleHotPotato(conn)
	}
}

func handleHotPotato(conn net.Conn) {
	defer conn.Close()
	s, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		return
	}
	num, err := strconv.Atoi(strings.TrimSpace(s))
	if err != nil {
		return
	}
	fmt.Printf("[%s | %s] Papa Caliente recibida -> Valor = %d\n",
		time.Now().Format("15:04:05.000"), nodeName, num)
	if num <= 0 {
		fmt.Printf("[%s] ¡¡¡ BOOOOMMMMMM !!! El contador llegó a 0 en este nodo.\n", nodeName)
		return
	}
	time.Sleep(400 * time.Millisecond)
	enviarHP(num - 1)
}

// destino arma host:puerto (si el par ya trae puerto, se respeta)
func destino(par string) string {
	if strings.Contains(par, ":") {
		return par
	}
	return fmt.Sprintf("%s:%d", par, 9002)
}

func quitarPar(par string) {
	mu.Lock()
	defer mu.Unlock()
	for i, a := range addrs {
		if a == par {
			addrs = append(addrs[:i], addrs[i+1:]...)
			return
		}
	}
}

func enviarHP(num int) {
	for {
		mu.Lock()
		if len(addrs) == 0 {
			mu.Unlock()
			fmt.Printf("[%s] No quedan pares vivos. El token (%d) muere aquí.\n", nodeName, num)
			return
		}
		par := addrs[rand.Intn(len(addrs))]
		mu.Unlock()

		var conn net.Conn
		var err error
		for intento := 1; intento <= 3; intento++ {
			conn, err = net.DialTimeout("tcp", destino(par), 2*time.Second)
			if err == nil {
				break
			}
			fmt.Printf("[%s RETRY %d/3] %s no responde...\n", nodeName, intento, par)
			time.Sleep(500 * time.Millisecond)
		}
		if err != nil {
			quitarPar(par)
			mu.Lock()
			fmt.Printf("[%s] %s eliminado de la malla. Pares vivos: %v. Reintentando con otro...\n", nodeName, par, addrs)
			mu.Unlock()
			continue // elegir otro par vivo
		}
		fmt.Printf("   --> [%s] Reenviando token (%d) hacia [%s]\n", nodeName, num, par)
		fmt.Fprintln(conn, num)
		conn.Close()
		return
	}
}

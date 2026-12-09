// Graceful shutdown

// Idea: signal.Notify manda SIGINT/SIGTERM a un canal.
// El bucle del servidor hace select entre la señal y el
// tráfico. Al llegar la señal deja de aceptar, cierra la
// cola y los workers terminan lo pendiente con range. wg.Wait()
// corre dentro de un select con un plazo máximo. Para la demo, la
// señal se simula a los 300 ms. Si cambias ese tiempo a uno largo,
// puedes probarlo con Ctrl+C. En Windows solo llega Ctrl+C (os.Interrupt),
// no SIGTERM.

package main

import (
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

type Solicitud struct{ ID int }

func worker(id int, cola <-chan Solicitud, wg *sync.WaitGroup) {
	defer wg.Done()
	for r := range cola { // sale cuando la cola está cerrada Y vacía
		time.Sleep(100 * time.Millisecond)
		fmt.Printf("worker %d completó solicitud %d\n", id, r.ID)
	}
	fmt.Printf("worker %d apagado\n", id)
}

func main() {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go func() { // demo: simula Ctrl+C
		time.Sleep(300 * time.Millisecond)
		sigCh <- os.Interrupt
	}()

	cola := make(chan Solicitud, 20)
	var wg sync.WaitGroup
	for i := 1; i <= 3; i++ {
		wg.Add(1)
		go worker(i, cola, &wg)
	}

	id := 0
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
aceptando:
	for {
		select {
		case s := <-sigCh:
			fmt.Printf("\nSeñal %v: dejo de aceptar; pendientes: %d\n", s, len(cola))
			break aceptando
		case <-ticker.C:
			id++
			cola <- Solicitud{id}
		}
	}

	close(cola) // no entra nada más; los workers drenan lo pendiente
	terminado := make(chan struct{})
	go func() { wg.Wait(); close(terminado) }()
	select {
	case <-terminado:
		fmt.Printf("Apagado limpio: %d solicitudes atendidas\n", id)
	case <-time.After(5 * time.Second):
		fmt.Println("Timeout de apagado: forzando salida")
	}
}

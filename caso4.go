// Chat con hub y broadcast sin bloqueo

//Idea: M clientes escriben al hub. El hub reenvía cada mensaje a
// las N salas con select { case s <- m: default: }. Si el buffer
// de una sala está lleno, ese mensaje se descarta solo para esa
// sala y el hub nunca se bloquea. El orden de cierre es: clientes
// terminan, se cierra hub, el hub cierra las salas y las salas
// terminan su range.

package main

import (
	"fmt"
	"sync"
	"time"
)

type Mensaje struct {
	Cliente int
	Texto   string
}

func cliente(id int, hub chan<- Mensaje, wg *sync.WaitGroup) {
	defer wg.Done()
	for i := 1; i <= 3; i++ {
		hub <- Mensaje{id, fmt.Sprintf("msg %d", i)}
	}
}

func sala(id int, in <-chan Mensaje, lenta bool, wg *sync.WaitGroup) {
	defer wg.Done()
	recibidos := 0
	for range in {
		recibidos++
		if lenta {
			time.Sleep(20 * time.Millisecond) // no lee a tiempo
		}
	}
	fmt.Printf("Sala %d recibió %d mensajes\n", id, recibidos)
}

func hubLoop(hub <-chan Mensaje, salas []chan Mensaje) {
	descartes := make([]int, len(salas))
	for m := range hub {
		for i, s := range salas {
			select {
			case s <- m:
			default:
				descartes[i]++ // sala llena: no me bloqueo
			}
		}
	}
	for i, s := range salas {
		close(s)
		fmt.Printf("Hub: sala %d perdió %d mensajes\n", i, descartes[i])
	}
}

func main() {
	const M, N = 5, 3
	hub := make(chan Mensaje)
	salas := make([]chan Mensaje, N)
	var wgSalas sync.WaitGroup
	for i := range salas {
		salas[i] = make(chan Mensaje, 4)
		wgSalas.Add(1)
		go sala(i, salas[i], i == N-1, &wgSalas) // la última es lenta
	}
	hubTermino := make(chan struct{})
	go func() { hubLoop(hub, salas); close(hubTermino) }()

	var wgCli sync.WaitGroup
	for c := 1; c <= M; c++ {
		wgCli.Add(1)
		go cliente(c, hub, &wgCli)
	}
	wgCli.Wait()
	close(hub)
	<-hubTermino
	wgSalas.Wait()
}

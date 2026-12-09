// Balanceador round-robin dinámico

// Idea: cada servidor tiene una cola con buffer,
// y si la cola está llena el servidor está saturado.
// El balanceador prueba el servidor de turno con un
// envío no bloqueante. Si está caído o lleno, redirige
// al siguiente, y si los K fallan descarta la solicitud.

package main

import (
	"fmt"
	"sync"
	"time"
)

type Solicitud struct{ ID int }

type Servidor struct {
	ID    int
	Cola  chan Solicitud // buffer lleno = saturado
	Caido bool           // solo lo lee el balanceador
	Lento time.Duration
}

func (s *Servidor) atender(wg *sync.WaitGroup, atendidas []int) {
	defer wg.Done()
	for range s.Cola {
		time.Sleep(s.Lento)
		atendidas[s.ID]++
	}
}

func balancear(entrada <-chan Solicitud, servs []*Servidor) (redirigidas, descartadas int) {
	k, turno := len(servs), 0
	for req := range entrada {
		enviado := false
		for intento := 0; intento < k && !enviado; intento++ {
			s := servs[(turno+intento)%k]
			if s.Caido {
				continue
			}
			select {
			case s.Cola <- req:
				enviado = true
				if intento > 0 {
					redirigidas++
				}
			default: // saturado: pruebo el siguiente
			}
		}
		if !enviado {
			descartadas++
		}
		turno = (turno + 1) % k
	}
	for _, s := range servs {
		close(s.Cola)
	}
	return
}

func main() {
	const K = 4
	servs := make([]*Servidor, K)
	atendidas := make([]int, K)
	var wg sync.WaitGroup
	for i := range servs {
		servs[i] = &Servidor{ID: i, Cola: make(chan Solicitud, 3), Lento: 2 * time.Millisecond}
	}
	servs[1].Caido = true                  // falló
	servs[2].Lento = 30 * time.Millisecond // se satura
	for _, s := range servs {
		wg.Add(1)
		go s.atender(&wg, atendidas)
	}
	entrada := make(chan Solicitud)
	go func() {
		for i := 1; i <= 40; i++ {
			entrada <- Solicitud{i}
			time.Sleep(time.Millisecond)
		}
		close(entrada)
	}()
	red, desc := balancear(entrada, servs)
	wg.Wait()
	for i, n := range atendidas {
		fmt.Printf("Servidor %d (caído=%v) atendió %d\n", i, servs[i].Caido, n)
	}
	fmt.Printf("Redirigidas: %d, descartadas: %d\n", red, desc)
}

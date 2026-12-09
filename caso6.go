// Monitor de métricas con buffer circular

//Idea: el envío nunca bloquea. Si el canal está lleno,
// se saca la métrica más antigua (<-ch) y se reintenta
// el envío. El default interno cubre el caso en que el
// recolector vació el canal justo en ese instante.

package main

import (
	"fmt"
	"time"
)

type Metrica struct {
	Seq   int
	Valor float64
}

func publicar(ch chan Metrica, m Metrica) (descartada bool) {
	for {
		select {
		case ch <- m:
			return descartada
		default:
			select {
			case <-ch: // tira la más antigua
				descartada = true
			default:
			}
		}
	}
}

func main() {
	ch := make(chan Metrica, 5)
	fin := make(chan struct{})
	go func() { // recolector lento
		for m := range ch {
			fmt.Printf("  recolector leyó seq=%d\n", m.Seq)
			time.Sleep(10 * time.Millisecond)
		}
		close(fin)
	}()
	inicio, perdidas := time.Now(), 0
	for i := 1; i <= 30; i++ {
		if publicar(ch, Metrica{i, float64(i) * 1.5}) {
			perdidas++
		}
		time.Sleep(time.Millisecond)
	}
	fmt.Printf("Productor terminó en %v sin bloquearse; %d sobrescritas\n",
		time.Since(inicio).Round(time.Millisecond), perdidas)
	close(ch)
	<-fin
}

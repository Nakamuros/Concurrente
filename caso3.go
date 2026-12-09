// Merge justo de 2 secuencias (Ben-Ari 8.3)

// Idea: el enunciado pide dos cosas, así que hay dos funciones. mergeJusto
// alterna la prioridad: primero intenta sin bloquear el canal al que le toca el turno,
// y si ese no tiene dato acepta el que llegue. Así ninguna entrada sufre starvation. Un canal
// cerrado se pone en nil, y un canal nil nunca está listo en un select. mergeOrdenado compara
// las cabezas de las dos entradas para que la salida quede ordenada.

package main

import (
	"fmt"
	"time"
)

func productor(datos []int, retardo time.Duration) <-chan int {
	out := make(chan int)
	go func() {
		defer close(out)
		for _, d := range datos {
			time.Sleep(retardo)
			out <- d
		}
	}()
	return out
}

func mergeJusto(a, b <-chan int, out chan<- int) {
	defer close(out)
	turnoA := true
	for a != nil || b != nil {
		primero, segundo := a, b
		if !turnoA {
			primero, segundo = b, a
		}
		var v int
		var ok bool
		var desde <-chan int
		select { // 1) intento no bloqueante con el de turno
		case v, ok = <-primero:
			desde = primero
		default:
			select { // 2) si no tiene dato, espero al que llegue
			case v, ok = <-primero:
				desde = primero
			case v, ok = <-segundo:
				desde = segundo
			}
		}
		if !ok { // cerrado: lo anulo
			if desde == a {
				a = nil
			} else {
				b = nil
			}
			continue
		}
		out <- v
		turnoA = desde != a // el próximo turno es del otro
	}
}

func mergeOrdenado(a, b <-chan int, out chan<- int) {
	defer close(out)
	va, okA := <-a
	vb, okB := <-b
	for okA || okB {
		if okA && (!okB || va <= vb) {
			out <- va
			va, okA = <-a
		} else {
			out <- vb
			vb, okB = <-b
		}
	}
}

func main() {
	out := make(chan int)
	go mergeJusto(productor([]int{1, 3, 5, 7, 9}, time.Millisecond),
		productor([]int{100, 200, 300, 400, 500}, time.Millisecond), out)
	fmt.Print("Justo:    ")
	for v := range out {
		fmt.Print(v, " ")
	}
	fmt.Println()

	out2 := make(chan int)
	go mergeOrdenado(productor([]int{1, 4, 6, 9, 12}, 0),
		productor([]int{2, 3, 7, 10, 11, 15}, 0), out2)
	fmt.Print("Ordenado: ")
	for v := range out2 {
		fmt.Print(v, " ")
	}
	fmt.Println()
}

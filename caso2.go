//Pipeline sort

//Idea: hay N procesos en cadena. Cada uno se queda con el menor valor que ha visto y
// pasa el mayor al siguiente. Cuando termina la entrada, el proceso i guarda el i-ésimo menor.

package main

import (
	"fmt"
	"sync"
)

func sorter(id int, in <-chan int, out chan<- int, guardado []int, wg *sync.WaitGroup) {
	defer wg.Done()
	defer close(out)
	mio, ok := <-in
	if !ok {
		return
	}
	for v := range in {
		if v < mio {
			out <- mio // el que tenía era mayor: lo empujo a la derecha
			mio = v
		} else {
			out <- v
		}
	}
	guardado[id] = mio // cada goroutine escribe solo su índice: sin race
}

func main() {
	datos := []int{42, 7, 19, 3, 88, 25, 61, 10}
	n := len(datos)
	canales := make([]chan int, n+1)
	for i := range canales {
		canales[i] = make(chan int)
	}
	guardado := make([]int, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go sorter(i, canales[i], canales[i+1], guardado, &wg)
	}
	go func() { // drena el último canal (debe quedar vacío)
		for v := range canales[n] {
			fmt.Println("sobró:", v)
		}
	}()
	for _, d := range datos {
		canales[0] <- d
	}
	close(canales[0])
	wg.Wait()
	fmt.Println("Entrada:", datos)
	for i, v := range guardado {
		fmt.Printf("Proceso %d guarda %d\n", i, v)
	}
}

# Semana 11: soluciones de 5 ejercicios propuestos (Go, JSON sobre TCP)

Elegí los 5 que más se parecen a los códigos de ejemplo del docente y al CASO REPASO EF:

| # | Ejercicio | Patrón base del curso | Carpeta |
|---|-----------|----------------------|---------|
| 1 | Auditoría de transacciones fraudulentas | Pipeline (como Conway) | `ej1_fraude/` |
| 3 | MapReduce de logs SSH | Fan-Out + Fan-In | `ej3_mapreduce/` |
| 5 | Elección de líder (Chang y Roberts) | Anillo (como Hot Potato) | `ej5_eleccion/` |
| 7 | Barrera distribuida | Fan-In + Fan-Out | `ej7_barrera/` |
| 9 | Two-Phase Commit | Fan-Out/Fan-In con petición-respuesta | `ej9_2pc/` |

Todos siguen el mismo esqueleto de la guía: `net.Listen` + `for { Accept(); go manejar(conn) }`, un `Mensaje` JSON por conexión con `json.NewEncoder(conn).Encode` / `json.NewDecoder(conn).Decode`, estado compartido protegido con `sync.Mutex`, y un `centinela.go` que inyecta los datos de prueba. Cada archivo se corre con `go run archivo.go` en su propia terminal. **Siempre se levanta primero el nodo del final de la cadena** (el receptor), igual que en Conway.

Las 5 soluciones se compilaron y se ejecutaron; la salida que aparece abajo es la real.

---

## Ejercicio 1: Auditoría de transacciones fraudulentas (Pipeline)

**Idea:** 3 etapas encadenadas. Cada nodo es un filtro: si la transacción no pasa su regla, **se descarta (return)**; si pasa, se le agrega un motivo de riesgo y se reenvía al siguiente nodo.

```
Centinela -> [9001 Filtro Monto > 5000] -> [9002 País sospechoso KY/PA/VG/RU] -> [9003 Alerta JSON]
```

**Claves para el examen:**
- El `Mensaje` lleva una `Transaccion` anidada y una lista `Motivos` que cada etapa va llenando: así el último nodo sabe por qué se alertó.
- El nodo 3 lleva un contador de alertas compartido entre goroutines, por eso usa `mu.Lock()`.
- Los nodos 1 y 2 solo leen constantes/mapas fijos, así que no necesitan mutex.

**Ejecutar:**
```
go run nodo3_alerta.go
go run nodo2_pais.go
go run nodo1_monto.go
go run centinela.go
```
**Resultado:** de 5 transacciones solo TX3 (15000, KY) y TX5 (7200, RU) generan alerta. TX1 y TX4 mueren en el nodo 1 (monto bajo), TX2 muere en el nodo 2 (Perú no es sospechoso).

---

## Ejercicio 3: MapReduce de logs de seguridad (Fan-Out / Fan-In)

**Idea:**
```
Centinela --(10 líneas)--> Master 9001 --seg1--> Worker 9002 --\
                                      --seg2--> Worker 9003 ----> Agregador 9010 (suma)
                                      --seg3--> Worker 9004 --/
```
- **Master (Fan-Out):** parte las líneas en 3 bloques contiguos de tamaño `ceil(n/3)` y los envía en paralelo con goroutines + `WaitGroup`.
- **Worker (Map):** cuenta líneas que contienen `sshd` y (`Failed password` o `Invalid user`). Envía `{tipo:"CONTEO", conteo:c}` a 9010.
- **Agregador (Reduce / Fan-In):** con `sync.Mutex` suma `total += conteo` y `recibidos++`; cuando `recibidos == 3` imprime el total y reinicia para el siguiente lote.

**Ejecutar:**
```
go run agregador.go
go run worker.go -puerto 9002 -nombre W1
go run worker.go -puerto 9003 -nombre W2
go run worker.go -puerto 9004 -nombre W3
go run master.go
go run centinela.go
```
**Resultado:** W1=2, W2=2, W3=1, `TOTAL INTENTOS FALLIDOS SSH: 5`. Los conteos llegan en cualquier orden (W2 llegó primero en la prueba) y el total sale igual gracias al mutex.

---

## Ejercicio 5: Elección de líder en anillo (Chang y Roberts)

**Anillo:** 9001(ID 3) → 9002(ID 7) → 9003(ID 2) → 9004(ID 9, líder inicial) → 9001

**Reglas del algoritmo (lo que más preguntan):**
Cada nodo tiene `participante bool`. Al recibir `ELECCION(c)`:
1. `c > miID` → reenvía `ELECCION(c)` y marca participante.
2. `c < miID` y **no** participante → reenvía `ELECCION(miID)` y marca participante.
3. `c < miID` y **ya** participante → **descarta** (evita mensajes duplicados).
4. `c == miID` → mi ID dio la vuelta completa: **soy el líder**, envío `COORDINADOR(miID)`.

Al recibir `COORDINADOR(l)`: guarda `lider = l`, `participante = false` y lo reenvía; cuando vuelve al líder, se detiene.

**Detalles de la solución:**
- `enviarSucesor` intenta el siguiente puerto; si `net.Dial` falla (nodo caído) **salta al siguiente**. Así el anillo se "repara" solo cuando muere el líder.
- Se decide con el mutex tomado pero se envía **después** de `mu.Unlock()`, para no bloquear el nodo mientras se espera la red.
- El centinela simula que un nodo detectó la caída: le manda `INICIAR`.

**Ejecutar:**
```
go run nodo.go -id 3 -puerto 9001
go run nodo.go -id 7 -puerto 9002
go run nodo.go -id 2 -puerto 9003
go run nodo.go -id 9 -puerto 9004
(Ctrl+C en la terminal de 9004 para "matar" al líder)
go run centinela.go -a 9003
```
**Resultado:** 9003 inicia con ID 2, salta a 9004 caído, 9001 se propone con 3, 9002 se propone con 7, el 7 da la vuelta y 9002 anuncia `¡SOY EL NUEVO LIDER!`. Todos imprimen `Nuevo coordinador: ID 7`.

---

## Ejercicio 7: Barrera distribuida

**Idea:**
```
Nodo N1 (9101) --FASE_COMPLETADA-->            --CONTINUAR--> N1
Nodo N2 (9102) --FASE_COMPLETADA--> Coord 9000 --CONTINUAR--> N2
Nodo N3 (9103) --FASE_COMPLETADA-->            --CONTINUAR--> N3
```
- **Coordinador:** guarda `llegados[fase] = []direcciones` protegido con mutex. El nodo que completa el número N es el que "abre" la barrera: copia la lista, la borra y, **ya sin el lock**, envía `CONTINUAR` a todos en paralelo.
- **Nodo:** hace 3 fases. En cada una duerme un tiempo aleatorio (cálculo), envía `FASE_COMPLETADA` con **su propia dirección** (para que el coordinador sepa a quién responder) y se **bloquea** leyendo un canal `continuar`. Un listener en otra goroutine recibe el `CONTINUAR` por TCP y lo pasa a ese canal. Esto combina canales (Semana 9) con sockets (Semana 11).

**Ejecutar:**
```
go run coordinador.go -n 3
go run nodo.go -puerto 9101 -nombre N1
go run nodo.go -puerto 9102 -nombre N2
go run nodo.go -puerto 9103 -nombre N3
```
**Resultado:** aunque un nodo termine su fase en 345 ms y otro en 873 ms, nadie empieza la fase siguiente hasta que el coordinador imprime `Fase X completa por todos -> CONTINUAR`.

---

## Ejercicio 9: Two-Phase Commit (2PC)

**Idea:**
```
Centinela --TX--> Coordinador 9001 --PREPARE--> Pago 9002        (responde READY/ABORT)
                                   --PREPARE--> Inventario 9003  (responde READY/ABORT)
                  si ambos READY  --COMMIT-->   ambos  (responden ACK)
                  si algún ABORT  --ROLLBACK--> ambos  (responden ACK)
```
**Lo nuevo respecto a los ejemplos:** aquí el coordinador necesita **respuesta**, así que usa el patrón petición-respuesta **en la misma conexión** (función `solicitar`): `Encode(msg)` y luego `Decode(&resp)` sobre el mismo `conn`, con `SetDeadline` de 3 s. **Si un participante no responde, cuenta como ABORT.**

- **Fase 1:** goroutines por participante envían `PREPARE`; los votos se recogen en un canal con buffer (fan-in). Basta un voto distinto de `READY` para decidir `ROLLBACK`.
- **Participante:** en `PREPARE` verifica (Pago: `saldo >= monto`; Inventario: `stock >= cantidad`) y, si puede, **reserva** el recurso y lo guarda en `pendientes[TxID]`. En `COMMIT` la reserva queda definitiva; en `ROLLBACK` se **devuelve** lo reservado. Todo con mutex.

**Ejecutar:**
```
go run participante.go -rol PAGO -puerto 9002
go run participante.go -rol INVENTARIO -puerto 9003
go run coordinador.go
go run centinela.go
```
**Resultado:**
- T1 (200, 3 laptops): READY + READY → COMMIT. Saldo 500→300, stock 10→7.
- T2 (1000, 1 laptop): Pago vota ABORT → ROLLBACK. Inventario había reservado 1 y lo devuelve (stock sigue en 7).
- T3 (100, 50 laptops): Inventario vota ABORT → ROLLBACK. Pago devuelve los 100 (saldo sigue en 300).

---

## Resumen para memorizar

- **Pipeline:** cada nodo filtra o transforma y reenvía al siguiente (`return` = descartar).
- **Anillo:** el siguiente es `anillo[(pos+1) % n]`; si está caído, salta.
- **Fan-Out:** `for ... { go enviar(worker[i % k], ...) }` + `WaitGroup`.
- **Fan-In:** `mu.Lock(); total += x; recibidos++; if recibidos == N {...}; mu.Unlock()`.
- **Petición-respuesta:** `Encode` y `Decode` en la misma conexión, con timeout.
- **Regla de oro anti-deadlock:** decide con el mutex tomado, **envía por red después de soltarlo**.

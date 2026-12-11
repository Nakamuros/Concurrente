# Semanas 12 y 13: soluciones de los ejercicios más probables (Go, JSON sobre TCP)

Elegí los que más se parecen al **CASO REPASO EF** (registro en la red + notificación + consulta a todos los agentes, sin carreras ni deadlocks) y a los labs con Docker:

| Carpeta | Ejercicio | Por qué es probable |
|---|---|---|
| `s12_ej1_gossip_bancario/` | S12 P1: transacciones bancarias por gossip | Es el codehpp2p completo (registro + notificación) con `sync.Mutex`/`RWMutex`, igual que el caso del EF |
| `s12_ej2_heartbeat/` | S12 P2: heartbeat con `time.Ticker` | Agrega detección de caída y la difusión de la baja |
| `s12_ej3_alerta_sismica/` | S12 P3: alerta sísmica con fanout 3 y deduplicación por UUID | Gossip con mapa `vistos` protegido |
| `s12-2_docker_hotpotato/` | S12-2 Retos 1, 2 y 3 | Compose de 6 nodos, centinela interno y `enviarHP` tolerante a caídas |
| `s13_caso9_cajeros/` | S13 Caso 9: cajeros + Bóveda (y sirve igual para el Caso 1 de la aerolínea) | Sección crítica real sobre un recurso remoto |
| `s13_caso3y7_lamport_tolerante/` | S13 Casos 3 y 7: Lamport `(Timestamp, Puerto)` + bypass del sucesor caído | Desempate y tolerancia a fallas |
| `s13_caso8_autodescubrimiento/` | S13 Caso 8: nodo semilla en `localhost:8000` | Une el registro de S12 con Ricart-Agrawala |
| `lab_agrawala_docker/` | Lab RA, actividades 2 (desempate) y 3 (multi-ronda) | Cambios cortos al código de la guía |
| `lab_consenso_quorum/` | Lab Consenso, ejercicio 2 (quórum `N/2+1` + timeout) | Típica pregunta: "¿por qué se cuelga y cómo lo arreglas?" |

Todo se compiló con `go vet` y se ejecutó en local. Los de Ricart-Agrawala y consenso también pasaron con `-race` sin avisos de carrera. Los `docker-compose.yml` se validaron con `docker compose config`; no se levantaron contenedores porque aquí no hay daemon de Docker.

**Convención:** en S12 cada nodo usa **una sola dirección** (`localhost:800X`) y el campo `Tipo` del JSON reemplaza a los puertos 9000/9001 de codehpp2p (`REGISTRO` = puerto 9000, `NUEVO` = puerto 9001). Así se pueden correr varios nodos en la misma PC, que es lo que pide el caso del EF ("localhost:puerto simulando nodos").

---

## S12 P1: Gossip bancario
- `REGISTRO`: el nodo que recibe devuelve una **copia** de `addrs`, avisa `NUEVO` a todos y se agrega el nuevo. Se trabaja con la copia para **no hacer Dial con el mutex tomado** (así se evita el deadlock).
- `RETIRO <tarjeta> <monto>`: verifica el límite diario (2000) con `muSaldos.Lock()`, y si pasa, difunde `{TarjetaID, Monto, Timestamp}` a todos. Al recibirlo, cada par suma en `map[string]float64`.
- Salida real con 3 nodos: T1 retira 1500 en 8002; 8003 intenta 800, se rechaza (1500+800 > 2000), luego 400 se aprueba; los 3 nodos terminan con `map[T1:1900]`.

## S12 P2: Heartbeat
- `time.NewTicker(3s)`: hace `PING` (DialTimeout 1 s) a cada par. Cuenta las fallas por nodo en `fallas[addr]`; al llegar a 3 lo elimina y envía `BAJA{Caido}` a los vivos.
- Salida real: al matar 8003, 8001 registra 1/3, 2/3, 3/3, lo elimina y avisa; 8002 recibe la `BAJA` y lo quita aunque solo llevaba 2 fallas.

## S12 P3: Alerta sísmica
- `SISMO 7.2` (≥ 6.0) crea una alerta con UUID (`crypto/rand`) y la manda a 3 pares al azar (sin incluir al que me la envió). Cada receptor revisa `vistos[uuid]` con el mutex: si ya la vio, **descarta**, y así el gossip termina solo.
- Salida real con 9 nodos: cada nodo imprimió la alerta **exactamente 1 vez** y el máximo fue 3 saltos (≈ log₃ 9 = 2).

## S12-2: Docker Hot Potato
- **Reto 1:** se agregan `nodo5` y `nodo6` y se actualiza `-peers` en todos. El Go no se toca.
- **Reto 2:** servicio `centinela` con `profiles: ["test"]` y `-target=nodo1:9002` (DNS interno). Se ejecuta con `docker compose --profile test run --rm centinela`.
- **Reto 3:** `enviarHP` hace un bucle: elige un par al azar y prueba 3 veces; si las 3 fallan, `quitarPar(par)` (con mutex) y **vuelve a elegir** entre los vivos. Si no queda ninguno, el token muere ahí. Salida real (con nodo3 apagado): `RETRY 1/3..3/3`, `localhost:9103 eliminado`, y el token llega a 0 en los vivos.
- Ojo: si apagas el nodo **justo cuando tiene el token**, ese token se pierde (nadie lo tiene). La tolerancia cubre el caso de enviar a un nodo caído.

## S13 Caso 9: Cajeros + Bóveda
- `boveda.go` (9100) atiende `LEER` y `ACTUALIZAR`. Su mutex protege cada operación por separado, pero **LEER → restar → ACTUALIZAR no es atómico**: por eso hace falta Ricart-Agrawala entre cajeros.
- Salida real (tickets 450/120/890): 8002 deja el saldo en 6000, 8001 lo deja en 2000 y 8003 recibe **RECHAZADO, fondos insuficientes**. El Caso 1 (aerolínea) es el mismo código con stock = 1 y el mensaje "Asiento Agotado".

## S13 Casos 3 y 7: Lamport + tolerancia
- `tieneMayorPrioridad(t1,p1,t2,p2)`: `t1<t2`, o si empatan, `p1<p2`. Recibir un mensaje aplica `reloj = max(reloj, t) + 1`.
- Cada nodo guarda **todos** los tickets recibidos. Al salir de la SC ordena a los que le siguen y envía `START` con `DialTimeout(2s)`; si uno no responde, salta al siguiente.
- Salida real con `-clock 5` en los 4 (empate forzado, todos con ticket 6): el orden fue 8001, 8002 (lo maté), 8003 y 8004. Se vio `8002 no responde (timeout). Bypass al siguiente sucesor...`.
- Detalle importante: el ticket se fija **antes** de escuchar (como `myNum` en la guía). Si se fijara al presionar Enter, un SENDNUM que llegue antes se compararía contra un ticket vacío.

## S13 Caso 8: Autodescubrimiento
- `semilla.go` (8000): `REGISTRAR` y `PEERS`. Cada nodo se registra al arrancar; al presionar Enter pide `addrs` y recién entonces envía `SENDNUM`. `handle` espera `<-listo` para no comparar con `len(addrs)` vacío.

## Lab Ricart-Agrawala (Docker)
- **Actividad 2. Qué falla:** con 500 y 500, la condición `info.NodeNum < myNum` es falsa en ambos lados, así que **los dos se quedan con `first = true` y entran juntos a la SC** (se rompe la seguridad). Además los dos pueden quedar como `nextAddr` del otro. **Arreglo:** `antesQue(n1,a1,n2,a2) = n1<n2 || (n1==n2 && a1<a2)`, aplicado en **las dos** comparaciones (first y nextNum).
- **Actividad 3:** al final de `criticalSection()` se llama `resetState()`, que **deposita un MyInfo limpio en el mismo canal**. Recrear los canales con `make` (como la guía) reasigna variables globales que leen otras goroutines, y eso es una carrera.
- Salida real: ronda 1 = 310, 500 (9001), 500 (9002), 890; ronda 2 con el mismo orden, sin reiniciar.

## Lab Consenso: Ejercicio 2 (quórum)
- **Por qué se cuelga:** `consensus()` solo decide cuando `len(info) == len(addrs)+1 = 5`. Con nodo5 apagado el mapa llega a 4 y se queda ahí para siempre; además `send` a nodo5 falla en cada intento.
- **Arreglo:** el primer voto de la ronda lanza `time.AfterFunc(timeout)`. Si llegan los 5 votos, se decide al instante; si vence el timeout con `≥ N/2+1 = 3` votos, se decide con esos; si hay menos, "SIN QUÓRUM". El `id` de ronda evita que un timeout viejo cierre una ronda nueva.
- Salida real (nodo5 apagado, votos 1,2,1,1): los 4 imprimen `(timeout con quórum 4/5) A=3 B=1 -> ¡GO A!`.

## Lab Consenso: Ejercicio 3 (bizantino, solo teoría)
- El traidor manda A a nodo1/nodo2 y B a nodo3/nodo4. Con votos honestos A, B, A, A: nodo1/2 cuentan A=4, B=1 y nodo3/4 cuentan A=3, B=2. Aquí coinciden, pero si los honestos están 2-2, unos ven 3-2 a favor de A y otros 3-2 a favor de B: **se rompe el acuerdo**.
- **Propuesta (Lamport-Shostak-Pease, OM(1)):** segunda ronda donde cada nodo reenvía a todos el **vector** de votos que recibió. Para el voto de cada nodo X se toma la **mayoría** de lo que los demás dicen haber recibido de X. Así todos los honestos tienen el mismo vector y deciden igual. Se necesita **N ≥ 3f+1** (con 1 traidor, al menos 4 nodos).

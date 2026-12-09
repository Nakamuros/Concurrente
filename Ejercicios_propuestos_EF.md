# Repaso Examen Final: Programación Concurrente y Distribuida

Guía armada a partir de los 9 documentos del zip. Para cada documento hay un resumen corto de los códigos de ejemplo y luego cada ejercicio propuesto con lo que se pide hacer. No incluye soluciones.

---

## 0. CASO REPASO EF (el más parecido al examen)

**Escenario:** una clínica necesita una red de agentes digitales que validen operaciones sobre historias clínicas (HC). Cada agente guarda entre 1 y 10 claves con formato *vocal + 2 dígitos (1 a 9) + vocal* (ej. `A23O`). Si una transacción trae una clave que algún agente conoce, la operación se **rechaza**; si **ningún** agente la conoce, se **aprueba**.

**Qué se pide implementar en Go:**
1. Generar para cada agente una lista aleatoria de 1 a 10 claves con el formato `A23O`.
2. Toda comunicación en **mensajes JSON**.
3. Al iniciar, cada agente pide por consola **su dirección** y la de **un agente de la red** para registrarse (el primero no se registra con nadie).
4. Componente para que un **nuevo agente solicite su registro** (cliente, como `registrarCliente` de codehpp2p).
5. Componente para que un agente de la red **acepte el registro** (servidor, como `registrarService`/`handlerRegistro`: devuelve la bitácora).
6. Componente para que un agente sea **notificado de un nuevo miembro** y lo agregue a su lista (como `notificarService`/`comunicarTodos`).
7. Componente de **solicitud de operación**: envía la clave y espera respuesta; muestra mensaje de **bienvenida** si se autoriza o de **rechazo** si no.
8. Componente para que un agente **reciba la solicitud** y verifique la clave contra su lista.
9. Componente para que, si el agente **no encuentra la clave**, **consulte a todos los demás agentes** y responda según lo que digan.
10. Todo **libre de condiciones de carrera y deadlocks** (proteger la lista de pares y de claves con `sync.Mutex`/`RWMutex` o un canal monitor).
11. Capturar **pantallazos** de ejecución y pruebas.

Se puede trabajar con `localhost:puerto` simulando nodos.

**Base que más se reutiliza:** codehpp2p.go (registro + notificación en malla) + mensajes JSON de la Semana 11 + consulta a todos los pares (fan-out/fan-in) como en el consenso.

---

## 1. Semana 9: Canales en Golang

**Conceptos:** canales sin buffer (rendezvous, bloquean emisor y receptor), con buffer (bloquean solo si lleno/vacío), direcciones `chan<-` / `<-chan`, `close` + `range` (enviar a canal cerrado o cerrar dos veces = panic), `select` para multiplexar, timeouts y `context`.

**Códigos de ejemplo resueltos (10):**
1. Productor-Consumidor con canal sin buffer y `WaitGroup`.
2. Pipeline Generador → Cuadrado → Impresor.
3. `select` + `time.After` para timeout de una "llamada de red".
4. Worker Pool (fan-out) con canales `jobs` y `results`.
5. Secuencia de Hamming (múltiplos de 2, 3 y 5).
6. Problema de Conway: compresión RLE en 2 procesos conectados por canales.
7. Cancelación con `context.WithTimeout` y canal `Done`.
8. Filósofos comensales: tenedores como goroutines servidoras; el último filósofo invierte el orden para evitar deadlock.
9. Rate limiter con token bucket (canal con buffer + `Ticker`).
10. Multiplicación de matrices 3x3 en malla de celdas (Norte/Este/Sur/Oeste) con entrada selectiva.

**Ejercicios propuestos:**
1. **Servidor de chat con broadcast y fan-out:** M clientes envían a un canal `hub` que reenvía a N salas por canales dedicados, **sin bloquearse** si una sala no lee a tiempo (pista: `select` con `default` o buffers).
2. **Merge paralelo de 2 secuencias (Ben-Ari 8.3):** una goroutine lee dos canales de entrada ordenados y los intercala en un canal de salida de forma justa, sin starvation.
3. **Balanceador round-robin dinámico:** repartir solicitudes entre K servidores por canales; si uno se satura o falla, descartar o redirigir la carga.
4. **Pipeline sort (Ben-Ari 8.1):** N procesos ordenadores encadenados; tras ingresar N números desordenados, cada proceso queda con un valor y la cadena queda ordenada ascendentemente.
5. **Circuitos lógicos (Ben-Ari 8.4):** compuertas AND, OR, NOT como goroutines y cables como canales; manejar el fan-out de una señal a varias compuertas.
6. **Graceful shutdown:** servidor con goroutines escuchando canales de tráfico; al recibir SIGINT/SIGTERM por un canal de señales, terminar las solicitudes pendientes antes de cerrar.
7. **Malla 4x4 para la ecuación de Laplace:** celdas conectadas por canales que intercambian valores de frontera iterativamente (diferencias finitas).
8. **Monitor de métricas con buffer circular:** si el canal con buffer está lleno, el dato nuevo reemplaza al más antiguo sin bloquear al hilo principal.
9. **Tablero con casillas bloqueadas (Ben-Ari 8.7):** mover una ficha de la esquina inferior izquierda a la superior derecha evaluando caminos de forma concurrente con una red de canales.
10. **Bus Pub-Sub genérico:** broker con generics `[T any]` y canales, suscripciones dinámicas, cancelación por `context` y métricas de throughput por canal.

---

## 2. Semana 10: Sockets TCP y servidor HTTP

**Conceptos:** `net.Listen` / `Accept` / `net.Dial`, una goroutine por conexión, `bufio` para leer líneas; `net/http` con `ServeMux`, handlers, JSON, middleware y cliente con timeout.

**Códigos de ejemplo TCP:** eco-servidor concurrente; cliente interactivo; contador global protegido con `sync.Mutex`; transferencia de archivo con `io.Copy`; chat broadcast con canales `entering`, `leaving`, `messages`.

**Códigos de ejemplo HTTP:** rutas con `HandleFunc`; API REST JSON GET/POST; middleware de logging con tiempo; cliente HTTP con timeout; archivos estáticos y query params.

**Ejercicios propuestos TCP:**
1. **Heartbeat monitor:** cada cliente envía ping cada N segundos; si el servidor no recibe señal de un nodo en más de 10 s, lo marca inactivo.
2. **Proxy round-robin TCP:** acepta clientes y reparte el tráfico alternando entre 3 backends.
3. **Autenticación custom:** el primer mensaje debe ser `AUTH token_secret`; si el token es inválido, cerrar la conexión de inmediato.
4. **Límite de conexiones simultáneas:** usar un canal como semáforo y rechazar clientes si hay más de 5 activos.
5. **Calculadora RPC con JSON-Lines:** el cliente envía `{"op":"sum","a":10,"b":20}\n` y el servidor responde con el resultado.

**Ejercicios propuestos HTTP:**
1. **Rate limiter por IP:** middleware que permita máximo 10 peticiones por minuto por IP; si se excede, responder 429.
2. **CRUD en memoria:** GET, POST, PUT, DELETE en `/api/users` con un `map` protegido por `sync.RWMutex`.
3. **Subida de archivos:** ruta `/upload` que recibe POST `multipart/form-data` y guarda el archivo en disco.
4. **Proxy inverso simple:** un endpoint reenvía la solicitud a otro servidor y devuelve su respuesta al cliente.
5. **Graceful shutdown HTTP:** capturar SIGINT/SIGTERM y apagar `http.Server` terminando las peticiones en curso.

---

## 3. Semana 11: Algoritmos distribuidos (paso de mensajes JSON sobre TCP)

**Conceptos:** cada nodo es un proceso con su propia memoria; solo se comunican con mensajes JSON por sockets (`json.NewEncoder(conn).Encode` / `NewDecoder(conn).Decode`). Un **centinela** inyecta los datos de prueba.

**Códigos de ejemplo:**
- **centinela.go:** struct `Mensaje {Tipo, Origen, Destino, Contenido, Valores, PasosRestantes}` y envío JSON a `localhost:9001`.
- **Conway distribuido:** nodo compresor (9001) aplica RLE (`AAAAABBBCCDAAAAA` → `5A3B2C1D5A`) y envía al nodo output (9002) que lo imprime.
- **Hot Potato en anillo:** 9001 → 9002 → 9003 → 9001; cada nodo resta 1 a `PasosRestantes` y pasa el token; quien recibe 0 pierde.
- **Pipeline sort distribuido:** cada nodo guarda el mínimo (`minVal`, protegido con mutex) y reenvía el mayor al siguiente.
- **Fan-Out:** master (9001) reparte valores round-robin a workers 9002 y 9003.
- **Fan-In:** agregador (9010) suma resultados de los workers con `sync.Mutex`.

**Ejercicios propuestos:**
1. **Auditoría de transacciones fraudulentas (pipeline):** 3 nodos Filtro Monto → País Sospechoso → Generar Alerta JSON; cada nodo solo reenvía las transacciones que superan el umbral de riesgo.
2. **Balanceador con token en anillo:** anillo de 4 nodos; el token lleva la carga CPU/memoria de cada servidor; al llegar una solicitud, el nodo la delega al de menor carga.
3. **MapReduce de logs de seguridad:** master reparte segmentos de logs a 3 workers que cuentan intentos fallidos de SSH; los conteos parciales van a un agregador.
4. **Rate limiting distribuido (token bucket):** un generador central envía tokens JSON periódicamente a 3 API gateways en estrella; sin tokens, el gateway rechaza peticiones hasta recibir más.
5. **Elección de líder en anillo (Chang y Roberts):** 4 nodos; ante la caída del líder, un mensaje de elección recorre el anillo acumulando el mayor ID y se proclama coordinador.
6. **Broker Pub-Sub con filtros:** productores envían eventos con `topic`; el broker los reenvía solo a los suscriptores registrados en ese tema.
7. **Barrera distribuida:** un coordinador recibe "Fase Completada" de N nodos (fan-in) y solo entonces envía "Continuar" a todos (fan-out).
8. **Sharding por hash:** router que recibe `{"user_id":1054,"data":"..."}`, calcula `user_id % num_shards` y reenvía por TCP al shard correspondiente.
9. **Two-Phase Commit (2PC):** coordinador envía `Prepare` a nodo Pago y nodo Inventario; si ambos responden `Ready` envía `Commit`, si alguno responde `Abort` envía `Rollback`.
10. **Deduplicación con ventana deslizante:** un nodo filtro guarda los últimos K UUIDs y descarta duplicados antes de reenviar al clúster de analítica.

---

## 4. Semana 12: Descubrimiento dinámico y topología malla P2P

**Conceptos:** malla completa (cada nodo conoce a todos, N(N-1)/2 enlaces) vs. malla parcial (gossip/flooding).

**Códigos de ejemplo:**
- **codeIP.go:** obtiene la IPv4 local recorriendo `net.Interfaces()` y haciendo type switch a `*net.IPNet`; si no encuentra, usa 127.0.0.1.
- **codehpp2p.go (clave para el EF):** puerto **9000** = registro (el nuevo nodo envía su IP, recibe la bitácora `addrs` en JSON y el que lo recibe notifica a todos); puerto **9001** = notificación (cada nodo agrega la IP nueva a `addrs`). Con esto los nodos A, B, C terminan conociéndose todos.
- **codehpp3.go:** agrega el puerto **9002** (hot potato): recibe un número, si es 0 "perdimos", si no envía `num-1` a un par aleatorio de `addrs`.
- **centinela.go:** inyecta el token inicial (1000) a un nodo.

**Ojo:** en codehpp2p `addrs` se modifica desde varias goroutines sin mutex. En el EF se exige evitar condiciones de carrera, así que hay que protegerlo.

**Ejercicios propuestos:**
1. **Monitoreo de transacciones bancarias (gossip):** al procesar un retiro, propagar JSON `(TarjetaID, Monto, Timestamp)` a toda la malla; cada par actualiza un `map[string]float64` protegido con `sync.RWMutex`.
2. **Detección de caída por heartbeat:** `time.Ticker` de 3 s que hace ping a cada IP de `addrs`; si un nodo falla 3 intentos de Dial, quitarlo de la bitácora y avisar a los demás.
3. **Alerta sísmica IoT:** al detectar un evento crítico, enviar la alerta a 3 nodos aleatorios; cada receptor la reenvía solo si no la procesó antes (deduplicación por UUID), cubriendo la red en O(log N) saltos.
4. **Chat descentralizado:** leer texto de consola, empaquetar JSON `(EmisorIP, Texto, Hash)` y difundirlo; cada nodo imprime emisor y timestamp.
5. **Caché distribuida con invalidación:** cada nodo tiene `map[string]string`; con `SET clave valor` actualiza localmente y envía `INVALIDATE clave` por el puerto 9001 a todos.
6. **Balanceo por random walk:** el token de codehpp3 lleva una lista `[]Task`; cada nodo saca 1 tarea, la procesa en un worker y reenvía el resto a un nodo aleatorio; al vaciarse, reportar tiempos.
7. **Difusión de bloques (blockchain simple):** struct `Bloque {Index, PreviousHash, Data, Nonce, Hash}`; validar que el hash cumpla la dificultad (empieza con "0000"), añadirlo a la cadena local y retransmitirlo.
8. **Rate limiting con fichas en la malla:** fichas que circulan por el puerto 9002; cada nodo descuenta las que consumen sus clientes y pasa el resto (límite global 500 req/min).
9. **CDN por fragmentos:** un origen divide un archivo en K fragmentos JSON; la malla registra qué nodo tiene qué fragmento (`map[string][]int`) y cada nodo pide concurrentemente los que le faltan.
10. **Elección de líder (Bully):** al detectar ausencia del líder, enviar `ELECTION(miIP)` a todos; responden `OK` los de IP mayor; el de IP más alta envía `COORDINATOR(miIP)` a la red.

---

## 5. Semana 12-2: Laboratorio Hot Potato en malla con Docker Compose

**Conceptos:** quitar IPs fijas usando el **DNS interno de Docker** (nombres de servicio `nodo1`…`nodo4`), parámetros `-name` y `-peers` (o variables de entorno), escuchar en `0.0.0.0:9002`, reintentos con `net.DialTimeout`. Dockerfile **multi-stage** (compila en `golang:1.26-alpine`, ejecuta en `alpine:3.21`). `docker-compose.yml` con 4 nodos en red bridge `red_malla_p2p`, `nodo1` expuesto al host para el centinela.

**Retos propuestos:**
1. **Escalar a 6 nodos:** agregar `nodo5` y `nodo6` en el compose **sin tocar el código Go**, solo actualizando `-peers`.
2. **Centinela interno:** agregar un servicio `centinela` en el compose con `profiles: ["test"]` que se conecte a `nodo1:9002` por la red interna, sin exponer puertos.
3. **Tolerancia a caída en vivo:** inyectar un token de 50, hacer `docker stop mesh_nodo3` durante la ejecución, y modificar `enviarHP` para que, si un par falla tras 3 reintentos, se elimine de `addrs` y el token se reenvíe a otro nodo vivo.

---

## 6. Semana 13: Exclusión mutua distribuida (Ricart-Agrawala en malla)

**Conceptos:** sin memoria compartida no hay mutex global; se usa orden por **tickets**. Cada nodo difunde su ticket (`SENDNUM`) a los N-1 pares; quien tiene el menor entra a la sección crítica (SC) y al salir envía `START` a su sucesor inmediato. Propiedades: seguridad (nunca 2 en SC), vivacidad (siempre hay un primero), orden total.

**Código 132agrawala1.go:** `chMyInfo` es un canal que actúa como **monitor** (protege `MyInfo {contMsg, first, nextNum, nextAddr}` sin mutex); `canStart` bloquea al nodo hasta recibir `START`. Traza: tickets 8001=450, 8002=120, 8003=890 → orden 8002 → 8001 → 8003.

**Casos propuestos:**
1. **Reserva del último asiento (aerolínea):** cada agencia es un nodo; la SC consulta y descuenta el stock en un nodo `BaseDatosVuelos` (puerto 9000). Solo una agencia compra; las demás reciben "Asiento Agotado".
2. **Puente ferroviario de vía única:** 4 estaciones; la SC simula 3 s de cruce imprimiendo `[ENTRADA TUNEL]`, `[CRUZANDO...]`, `[SALIDA TUNEL]` antes de pasar `START`.
3. **Desempate con relojes de Lamport:** reemplazar el ticket aleatorio por reloj de Lamport + puerto como desempate `(Timestamp, Puerto)`; implementar `tieneMayorPrioridad(t1,p1,t2,p2)` y probar forzando empates.
4. **Ricart-Agrawala clásico bajo demanda:** estados `RELEASED`, `WANTED`, `HELD`; si está en `RELEASED` y recibe `REQUEST`, responde `REPLY` de inmediato.
5. **Historias clínicas (HealthTech):** extender `Info` con `{PacienteID, Diagnostico, HospitalOrigen}`; en la SC escribir en una bitácora (puerto 9050) verificando que el orden coincida con el de los tickets.
6. **Impresora 3D compartida:** 5 nodos con trabajos de distinta duración (1 s, 2 s, 4 s); medir la espera desde Enter hasta entrar a la SC y calcular el promedio.
7. **Tolerancia a fallos:** usar `net.DialTimeout(..., 2s)`; si el `nextAddr` no responde, buscar el siguiente sucesor entre los tickets recibidos y enviarle `START`.
8. **Autodescubrimiento:** eliminar el ingreso manual de puertos; cada nodo se registra en un nodo semilla (ej. `localhost:8000`) para obtener `addrs` antes de `SENDNUM`.
9. **Cajeros sobre cuenta compartida:** nodo `Bóveda` (9100) con S/ 10,000; 3 cajeros coordinan con Ricart-Agrawala y en la SC leen el saldo, retiran (ej. S/ 4,000) si alcanza y actualizan.
10. **Semáforos inteligentes:** 4 nodos, 3 rondas seguidas; al terminar una ronda, el último nodo reinicia la negociación de tickets para el siguiente ciclo, sin intervención manual.

---

## 7. Laboratorio: Ricart-Agrawala con Docker Compose (Go 1.26)

**Conceptos:** mismo algoritmo parametrizado con `-name`, `-port`, `-peers`, `-ticket` (0 = aleatorio), `-sc_ms`. Mensajes `TRIGGER` (centinela → todos), `SENDNUM`, `START`. Tickets de prueba: nodo1=450, nodo2=120, nodo3=890, nodo4=310 → orden esperado **nodo2 → nodo4 → nodo1 → nodo3**. Centinela con `profiles: ["test"]` y `docker compose --profile test run --rm centinela`.

**Actividades propuestas:**
1. **Prueba aleatoria real:** poner `-ticket=0` en los 4 nodos, recrear el clúster, disparar el centinela y documentar con capturas cómo negocian el orden.
2. **Desempate:** poner `-ticket=500` en nodo1 y nodo2, analizar qué falla y modificar la comparación en `handle()` para desempatar con `info.NodeAddr < myAddr`.
3. **Múltiples rondas:** llamar a `resetState()` al terminar el turno en `criticalSection()` para poder disparar el centinela varias veces sin reiniciar contenedores.

---

## 8. Laboratorio: Consenso distribuido en malla con Docker Compose (Go 1.26)

**Conceptos:** N nodos deben acordar la misma decisión (Opción A u Opción B). Al recibir `TRIGGER`, cada nodo registra **su propio voto** y lo difunde; cuando tiene **N votos** (`len(addrs)+1`) cuenta y decide (empate → B). El mapa de votos se protege con el canal monitor `chInfo`. Prueba con 5 nodos: votos 1,2,1,1,2 → A=3, B=2 → **GO A** en los 5.

**Ejercicios propuestos:**
1. **Votación aleatoria multi-ronda:** `-vote=0` en los 5 nodos, disparar el centinela 3 veces y verificar que todos coinciden siempre en el veredicto.
2. **Quórum con falla de un nodo:** apagar `nodo5`, disparar sobre 4 nodos, explicar por qué se quedan esperando el 5.º voto y modificar `consensus()` para decidir con **mayoría simple `(N/2)+1`** y timeout.
3. **Nodo traidor (bizantino):** hacer que un nodo envíe A a nodo1 y nodo2 pero B a nodo3 y nodo4; analizar cómo rompe el consenso y proponer una segunda ronda de intercambio de vectores de votos (Lamport-Shostak-Pease).

---

## Detalles de los códigos que conviene tener presentes

- **Condiciones de carrera:** `addrs` en codehpp2p/codehpp3 se modifica desde varias goroutines sin protección. En Ricart-Agrawala y Consenso se resuelve con un **canal monitor** (`chMyInfo`, `chInfo`): se saca el estado del canal, se modifica y se devuelve. También vale `sync.Mutex`.
- **Errores en los ejemplos:** el filósofo (Ejercicio resuelto 8) usa `#` como comentario (no compila en Go) y el generador de Hamming (Ejercicio resuelto 5) no sigue el algoritmo correcto (lee un valor de cada canal por iteración y pierde los otros). Sirven como idea, no como código para copiar.
- **Patrón repetido en todos los nodos:** `net.Listen` → `for { Accept(); go handle(conn) }`, enviar con `net.Dial` + `json.NewEncoder(conn).Encode(msg)`, recibir con `json.NewDecoder(conn).Decode(&msg)`.

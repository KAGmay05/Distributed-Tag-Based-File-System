# 3. Fichas: gateway, store, meta, reparación, limpieza y cliente

La reparación y la limpieza corren dentro del proceso gateway, pero tienen
sus propias decisiones y sus propios fallos, así que van en fichas aparte.

---

## Gateway

**Responsabilidad.** Es la puerta del sistema: comprueba quién es el usuario,
atiende las 12 operaciones del contrato y coordina meta (las fichas) y los
stores (los bytes). No guarda nada.

**Ubicación.** Un proceso en cada nodo, puerto 8100. Código en
`native/internal/gateway` y `native/cmd/gateway`.

**Entradas y salidas.**

| Entra | Sale |
|---|---|
| Peticiones POST del cliente a `/files/*` y `/auth/check`, con usuario y contraseña en `Authorization: Basic` | `200` con la respuesta en JSON, o el error del contrato (`{"error": "FileNotFound", "message": ...}`) con su código HTTP |
| | Hacia meta: `/meta/intent`, `/meta/create`, `/meta/get` y las demás |
| | Hacia los stores: `/store/put` y `/store/get` |
| | Una línea de log JSON por petición |

**Estado.** Ninguno que haya que conservar. Tiene en memoria la lista de
usuarios (leída de `users.json` al arrancar) y un registro de contraseñas ya
comprobadas, para no repetir el cálculo de PBKDF2 en cada petición, y cuál fue
el último líder de meta que le contestó. Si se reinicia, no pierde nada.

**Dependencias.** Meta para todo; los stores para `put` y `get`; `users.json`.

**Protocolo.** HTTP + JSON. Cada operación es un `struct` de
`native/internal/api/gateway.go`.

**Cómo decide.**

- *Quién es el usuario:* lo saca solo de la cabecera `Authorization`, después
  de comprobar la contraseña. Nunca del cuerpo: aunque el cuerpo diga otro
  usuario, se ignora. Si el archivo es de otro usuario, meta contesta
  `FileNotFound`, igual que si no existiera, para no revelar que existe.
- *Cuántas peticiones atiende:* como máximo 32 a la vez. A la siguiente le
  contesta enseguida `ServiceUnavailable`, para que el cliente pruebe otro
  gateway. Ese límite se comprueba antes que la contraseña, porque comprobarla
  gasta CPU.
- *El ID del archivo:* lo crea el gateway, 16 bytes al azar en hexadecimal.
- *Cuánto espera:* 30 s por operación entera.
- *A qué meta pregunta:* al último líder conocido. Si la réplica no es el líder,
  contesta `NotLeader` con la dirección del que lo es. Si no responde en 3 s,
  prueba otra, hasta 10 s en total. Solo repite lo que es seguro repetir:
  lecturas, avisos y cambios con `request_id`.
- *Dónde guarda las copias de un put:* el anillo da, para el hash del
  contenido, el orden de preferencia de los cinco nodos. Envía las copias a la
  vez a los tres primeros, con 8 s para cada una. Por cada nodo que falla,
  envía al siguiente de la lista (un suplente). Contesta bien solo cuando hay
  **tres copias confirmadas**.
- *De dónde lee en un get:* pregunta al primer nodo del orden. Si falla, pasa
  al siguiente; si tarda más de 2 s, pregunta también al siguiente sin dejar de
  esperar al primero. Se queda con la primera copia cuyo hash coincide.
  Pregunta también a los suplentes, porque pudieron recibir una copia cuando
  algún nodo estaba caído.

**Por qué este diseño.**

- *Sin estado:* cualquier gateway sirve para cualquier petición, y perder uno
  no pierde nada. Por eso el cliente puede cambiar de gateway sin más.
- *Tres copias confirmadas antes de contestar:* si el gateway dijera "hecho"
  con una sola copia y ese nodo cayera, el archivo existiría en meta sin
  bytes. En la Fase 1 pasaba eso, porque se aceptaba con una réplica.
- *8 s por copia y 30 s en total:* si un nodo está congelado, a los 8 s
  todavía queda tiempo de mandar la copia a un suplente.
- *Leer pidiendo al siguiente a los 2 s:* un nodo lento no bloquea la lectura,
  pero si es el único que tiene la copia, se le sigue esperando.

**Fallo propio.** Si el gateway muere o se congela, el cliente no recibe
respuesta y prueba el siguiente gateway con el mismo `request_id`. Si la
operación sí se llegó a hacer, meta lo reconoce y devuelve el mismo resultado.
Un put cortado a la mitad puede dejar bytes en algún store sin ficha: la
limpieza los borra pasado el margen.

**Fallo de una dependencia.**

| Falla | Qué hace el gateway | Qué ve el cliente |
|---|---|---|
| Un store (o dos) | Usa suplentes al guardar; lee de otro nodo | Nada. El put puede tardar 8 s más |
| Tantos stores que no hay 3 vivos | No puede confirmar 3 copias | `StorageUnavailable`, y el cliente prueba otro gateway |
| El líder de meta | Busca al nuevo y repite la petición | Unos segundos más de espera |
| Meta no tiene mayoría | Corta a los 10 s | `ServiceUnavailable`: "quizá se hizo". El cliente reintenta con el mismo `request_id` |
| Este nodo está aislado de la red | No llega a los otros stores, y su meta no tiene mayoría | El cliente no puede conectar con él y pasa al siguiente gateway |

**Evidencia.** Pruebas de `native/internal/gateway` (`replicas_test.go`,
`limit_test.go`...), las 25 pruebas de contrato de
`tests/native/test_native_contract.py`, las de usuarios de
`test_native_users.py` y las 25 de Docker, por ejemplo
`test_with_a_frozen_node_new_files_still_get_three_copies`. En el log se ve
el efecto del suplente: con node2 congelado, un put tardó 8035 ms en vez de
unos 20 ms.

---

## Store

**Responsabilidad.** Guarda bytes en el disco de su nodo y nunca entrega
bytes dañados. No sabe de archivos, usuarios ni etiquetas: solo de
contenidos identificados por su SHA-256.

**Ubicación.** Un proceso en cada nodo, puerto 8101. Guarda en `/data/store`,
que es un volumen de Docker (`nodeN-data`). Código en `native/internal/store`.

**Entradas y salidas.**

| Dirección | Entra | Sale |
|---|---|---|
| `/store/put` | hash y bytes | `{}` cuando los bytes ya están en el disco |
| `/store/get` | hash | los bytes, o `ContentNotFound` / `ContentCorrupted` |
| `/store/has` | hash | si hay una copia sana |
| `/store/list` | nada | los hashes que guarda (solo mira nombres) |
| `/store/delete` | hash | si había algo que borrar |

**Estado.** Los archivos de `/data/store`, uno por contenido, con el hash
como nombre. Sobrevive a que el contenedor se pare o se borre, porque está en
el volumen.

**Dependencias.** Solo su disco.

**Protocolo.** HTTP + JSON, sin autenticación: solo se puede llegar a él desde
la red de Docker, no se publica fuera. Mensajes en
`native/internal/api/store.go`.

**Cómo decide.**

- *Si acepta un put:* calcula el SHA-256 de los bytes. Si no coincide con el
  hash que le dicen, lo rechaza con `ContentCorrupted`.
- *Si escribe:* si ya tiene una copia sana, no escribe nada y contesta que sí.
  Si la tiene dañada, la reescribe.
- *Cómo escribe:* en un archivo temporal (`.tmp-...`), `fsync`, lo renombra al
  nombre definitivo y hace `fsync` de la carpeta. Solo después contesta. Dos
  escrituras no se cruzan: hay un candado.
- *Al leer:* vuelve a calcular el hash. Si no coincide, contesta
  `ContentCorrupted`; nunca devuelve bytes dañados.
- *Al arrancar:* borra los temporales que quedaron de una caída.
- *Nombres:* solo acepta hashes de 64 caracteres hexadecimales, para que nadie
  pueda pedir `../otro` y salirse de la carpeta.

**Por qué este diseño.**

- *El hash como nombre (direccionamiento por contenido):* guardar lo mismo dos
  veces no cambia nada, así que el put del store se puede repetir sin miedo y
  dos archivos con los mismos bytes comparten el contenido. Además cualquiera
  puede comprobar si una copia está sana.
- *Temporal + fsync + rename:* `rename` es atómico, así que un contenido
  existe entero o no existe, aunque el nodo se caiga a mitad de una escritura.
  Y como contesta después del `fsync`, cuando el gateway cuenta una copia como
  confirmada, está de verdad en el disco.
- *No decide qué borrar:* `delete` borra lo que le piden. Decidir qué sobra es
  de la limpieza, que ve todo el sistema; el store solo ve su disco.

**Fallo propio.** Si el proceso o el nodo se cae, sus copias no se pueden
leer mientras tanto: el gateway lee de otro nodo y la reparación pone sus
copias en otros. Al volver, conserva su disco y los temporales a medias se
borran. Si su disco se borra o se estropea, la reparación vuelve a copiar lo
que le toca (`test_a_node_whose_disk_was_wiped_gets_its_copies_back`). Una
copia dañada se detecta al leerla, y el gateway usa otra.

**Fallo de una dependencia.** Si el disco falla (lleno, sin permiso), contesta
`StorageUnavailable` y escribe "fallo del disco" en el log.

---

## Meta (réplica de Raft)

**Responsabilidad.** Guarda las fichas de los archivos, contesta las consultas
por etiquetas y decide el orden de los cambios. Es la única parte del sistema
en la que ese orden importa, y por eso la única que necesita consenso.

**Ubicación.** Un proceso en cada nodo, puerto 8102. El log va en `/data/raft`,
en el mismo volumen que el store. Código en `native/internal/meta` (fichas,
servidor y el cliente que usa el gateway) y `native/internal/raft` (el
consenso, que no sabe nada de archivos).

**Entradas y salidas.**

| Entra | Sale |
|---|---|
| Del gateway: `/meta/intent`, `/meta/create`, `/meta/get`, cambios de etiquetas, nombre y borrado, consultas y `/meta/content-in-use` | El resultado, el error del contrato, o `NotLeader` con la dirección del líder |
| De las otras réplicas: `/raft/messages` | A las otras réplicas: `/raft/messages` |

**Estado.**

- *En disco:* el log de Raft (la lista de comandos) y `state.json`, con el
  mandato actual y a quién votó en él.
- *En memoria:* las fichas, el índice de etiquetas de cada usuario, los avisos
  de put y el resultado de cada `request_id`. Todo sale de aplicar el log en
  orden, así que al arrancar se reconstruye.

**Dependencias.** Su disco y otras dos réplicas: necesita ser parte de una
mayoría de 3.

**Protocolo.** HTTP + JSON. Raft usa dos preguntas, cada una con su respuesta:

| Mensaje | Para qué |
|---|---|
| `vote-request` / `vote-response` | pedir el voto, diciendo cómo de al día está el log propio |
| `append-request` / `append-response` | enviar entradas del log, decir hasta dónde está confirmado y, vacío, servir de señal de que el líder vive |

**Cómo decide.** Cada cambio es un comando ("crea esta ficha", "añade esta
etiqueta"), y Raft consigue que las cinco réplicas tengan los mismos comandos en
el mismo orden. Un comando da siempre el mismo resultado, así que las cinco
acaban con el mismo estado. Para eso no puede depender del nodo que lo aplica:
la hora, por ejemplo, la pone el líder y viaja dentro del comando.

- *Quién es el líder:* el líder da señales cada 100 ms. Si una réplica no las
  recibe durante un tiempo al azar de entre 0,5 y 1 s, sube el mandato y pide el
  voto. Gana con 3 votos, y cada réplica vota una sola vez por mandato: no puede
  haber dos líderes en el mismo. El azar evita que se presenten todas a la vez.
- *A quién vota:* solo a quien tenga el log al menos tan al día como el suyo. Un
  cambio confirmado está en 3 réplicas y ganar exige 3 votos; dos grupos de 3
  entre 5 siempre comparten una, y esa no vota a quien no lo tenga. Así el líder
  nuevo siempre tiene todo lo confirmado.
- *Cuándo un cambio está hecho:* el líder lo escribe en su disco y lo envía.
  Cuando 3 de 5 lo tienen en disco está confirmado; entonces lo aplica y
  contesta. Las demás lo aplican al saberlo.
- *Si los logs no coinciden:* manda el del líder. La réplica que tiene otra cosa
  la sustituye. Solo puede perderse así algo que nunca se confirmó.
- *Cómo lee:* también por el log, con una marca que no cambia nada. Un líder que
  se quedó aislado y aún no lo sabe no puede confirmarla, así que no contesta
  con datos viejos.
- *Si le llega un `request_id` repetido:* devuelve el resultado guardado sin
  volver a hacer el cambio.

**Por qué este diseño.**

- *Raft y no primario con respaldo:* con un respaldo, si la red se parte puede
  haber dos primarios. Con mayoría, solo un lado puede tenerla.
- *Guardar en disco antes de votar o de contestar:* si no, una réplica podría
  reiniciarse y votar dos veces, u olvidar un cambio que ya contó para la
  mayoría.
- *El índice dentro de meta:* en la Fase 1 el índice estaba en otros actores y
  podía quedarse atrás. Aquí la ficha y su índice cambian con el mismo comando.
- *Suma de comprobación en cada entrada:* si el nodo cae a mitad de una
  escritura, el trozo incompleto del final se detecta y se descarta. Esa entrada
  aún no se había confirmado a nadie. Si el daño está en otro sitio, la réplica
  no arranca, en vez de inventarse un log.

**Fallo propio.** Si cae una réplica que no es el líder, no se nota. Si cae el
líder, las demás eligen otro y el gateway repite la petición con él. Al volver,
la réplica lee su log y el líder le envía lo que se perdió. Si queda un cambio
sin respuesta, la petición se puede repetir: el `request_id` evita hacerlo dos
veces.

**Fallo de una dependencia.**

| Falla | Qué hace meta |
|---|---|
| Una o dos réplicas | Sigue: quedan 3 |
| Tres réplicas, o este nodo queda en el lado pequeño de una partición | No confirma ni contesta lecturas: `ServiceUnavailable` hasta que vuelva la mayoría |
| Su disco no deja escribir | Se detiene, y con ella el nodo. No puede prometer lo que no ha guardado |

**Límites.** El log no se compacta: crece siempre, también con las lecturas, y al
arrancar se aplica entero. Y Raft cuenta con que el disco no se pierde: una
réplica que vuelve vacía recibe todo del líder, pero si justo entonces hay otras
dos caídas podría faltar un cambio confirmado.

**Evidencia.** Simulaciones en `native/internal/raft` con mensajes perdidos,
repetidos, retrasados y nodos que caen a mitad de una escritura, que comprueban
que nunca hay dos líderes en un mandato y que todas las réplicas aplican lo
mismo; `TestAnIsolatedLeaderNeverAnswersWithOldData` en `meta`; y en Docker,
`test_with_two_dead_nodes_and_one_the_meta_leader_everything_still_works` y
`test_files_survive_when_every_node_is_killed_and_restarted`.

---

## Reparación

**Responsabilidad.** Que cada contenido vuelva a tener 3 copias en nodos vivos
cuando un nodo se cae o pierde su disco. Nunca borra.

**Ubicación.** Dentro del proceso gateway de cada nodo, en segundo plano
(`-repair-every 10s`). Código en `native/internal/repair`.

**Entradas y salidas.** Entra la lista de cada store (`/store/list`). Sale un
`/store/get` de una copia sana y un `/store/put` en el nodo al que le falta.
Escribe en el log cada "copia reparada".

**Estado.** Ninguno: cada ronda empieza de cero con lo que contestan los stores.

**Dependencias.** Los cinco stores. No necesita meta.

**Protocolo.** HTTP + JSON, los mismos mensajes del store que usa el gateway.
Las reparaciones de los distintos nodos no se hablan entre ellas.

**Cómo decide.** En cada ronda:

1. Pide la lista a los cinco stores a la vez. El que no contesta en 5 s cuenta
   como muerto en esta ronda.
2. Para cada contenido, saca del anillo el orden de los nodos vivos. Los tres
   primeros son los que deben tenerlo: los mismos que elegiría un put ahora.
3. Por cada uno de esos tres que no lo tiene, falta una copia.
4. Cada copia la hace un solo nodo, el **responsable**: el primer nodo vivo
   del anillo para ese hash. Como todos los nodos calculan lo mismo con los
   mismos datos, solo uno se pone a copiar.
5. Lee el contenido de un nodo que lo tiene (si su copia está dañada, prueba el
   siguiente) y lo guarda donde falta.

**Por qué este diseño.** No depende de que el nodo caído vuelva, ni de que
alguien llame a `reconcile()` como en la Fase 1. Usar el mismo orden que el put
hace que la reparación y el put estén de acuerdo en dónde va cada cosa. La
regla del responsable evita que cinco nodos hagan cinco veces la misma copia
sin tener que coordinarse. Si dos nodos no ven lo mismo (por ejemplo, en una
partición) y copian los dos, no pasa nada: guardar algo que ya está no cambia
nada.

**Fallo propio y de las dependencias.** Lo que falla en una ronda se intenta
en la siguiente. Si el responsable está muerto, otro nodo pasa a ser el primero
vivo y lo hace él. La primera ronda no es al arrancar sino pasado el intervalo,
para no copiar todo a otro sitio mientras los demás nodos todavía arrancan.

---

## Limpieza

**Responsabilidad.** Borrar lo que sobra: los contenidos que ya no usa ningún
archivo (huérfanos) y las copias de más que deja la reparación cuando vuelve un
nodo. Es la única parte del sistema que borra bytes, así que ante la duda no
borra: que sobre algo un rato no hace daño, perder un archivo sí.

**Ubicación.** Dentro del proceso gateway de cada nodo (`-cleanup-every 15s`,
`-orphan-grace`). Código en `native/internal/cleanup`.

**Entradas y salidas.** Entra la lista de cada store y `/meta/content-in-use`
(los hashes de las fichas vivas y de los avisos de put sin caducar). Sale
`/store/delete`, y `/store/has` o `/store/get` para comprobar antes de borrar.
Escribe en el log cada "copia sobrante borrada".

**Estado.** Desde cuándo parece huérfano cada contenido, en memoria. Si el
gateway se reinicia, se pierde y el margen vuelve a empezar: borra más tarde,
nunca antes.

**Dependencias.** Los cinco stores y meta.

**Protocolo.** HTTP + JSON, con los mensajes del store y de meta. Las limpiezas
de los distintos nodos tampoco se hablan entre ellas.

**Cómo decide.** Las protecciones, en el orden en que se aplican:

1. Si meta no contesta, no se borra nada en esta ronda.
2. Primero pregunta a los stores y después a meta. Como un put deja el aviso en
   meta **antes** de guardar los bytes, todo contenido que aparece en un store
   ya está en uso cuando se pregunta a meta. Así no se puede borrar un put a
   medias.
3. Si parecen huérfanos más de la mitad de los contenidos (y al menos 10), no
   se borra ninguno: lo más probable es que meta haya perdido sus datos.
4. Una copia de más solo se borra si los tres nodos que deben tenerla la tienen
   **sana** (se comprueba con `has`, que lee los bytes).
5. Un huérfano solo se borra cuando lleva sin usarse todo el margen.
6. Justo antes de borrarlo se vuelve a preguntar a meta.
7. Se leen sus bytes, se borra, y se pregunta a meta otra vez. Si alguien
   empezó a usarlo mientras tanto (subió un archivo con los mismos bytes), se
   devuelve.

Cada borrado lo hace solo el responsable, con la misma regla que la reparación.

**Por qué este diseño.** En la Fase 1 la recolección no podía cruzarse con un
put de ningún cliente, y nada lo impedía. Un candado global entre todos los
puts y la limpieza sería otro punto que falla. Con el aviso de put, el orden
de las preguntas y el margen, la limpieza no necesita parar a nadie.

**Fallo propio y de las dependencias.** Si falla un borrado, se reintenta en la
siguiente ronda (`test_a_removal_that_fails_is_retried`). Si meta no
tiene mayoría, no borra nada
(`test_without_a_majority_of_metas_nothing_is_removed`). Un nodo aislado solo se
ve a sí mismo y su meta no puede contestar, así que tampoco borra
(`test_an_isolated_node_that_comes_back_ends_with_three_copies`).

**Lo que vimos al probarlo.** La reparación no pregunta a meta, así que no
distingue un huérfano de un contenido en uso. Si en una ronda de limpieza un
nodo con un huérfano no contesta a tiempo, su copia no se borra y la reparación
puede volver a copiarla a otros nodos. No se pierde nada, y en la siguiente
ronda la limpieza lo borra de todos. Al probar a mano el borrado de un archivo,
sus bytes reaparecieron un momento y desaparecieron del todo a los 2 minutos.
Es un coste aceptable: la regla es que sobre algo un rato antes que perderlo.

---

## Cliente (`tagfs`)

**Responsabilidad.** Que una persona use el sistema desde la terminal, y que
una operación sobreviva a la caída de los gateways que tenga delante. Son dos
piezas: la biblioteca `native/internal/client`, que habla con los gateways, y
el programa `tagfs` (`native/cmd/tagfs`), la interfaz de comandos.

**Ubicación.** Donde esté el usuario: en Windows (`tagfs.exe`) o en un
contenedor de la red (`tagfs-client`).

**Entradas y salidas.** Entra un comando (`put nota.txt -tags clase`, `list`,
`query "a AND NOT b"`...), o una sesión interactiva con `login` y `logout`. Sale
el resultado en la terminal y un código de salida distinto según el error. Hacia
los gateways, las peticiones del contrato.

**Estado.** El índice del último gateway que contestó, en memoria. La
contraseña nunca se guarda en disco ni se pasa como opción (quedaría en el
historial de la terminal): se lee de `TAGFS_PASSWORD` o se pide sin mostrarla.

**Dependencias.** Al menos un gateway que conteste (`TAGFS_GATEWAYS`).

**Protocolo.** HTTP + JSON con Basic Auth. 40 s por intento, 5 s para abrir la
conexión.

**Cómo decide.**

- *A qué gateway pregunta:* empieza por el último que contestó y prueba los
  demás de uno en uno, cada uno una sola vez.
- *Cuándo prueba otro:* si el error es `ServiceUnavailable` o
  `StorageUnavailable` (o no hay respuesta). Cualquier otro error, como
  `FileNotFound` o `Unauthorized`, es la respuesta del sistema y sería igual en
  todos: se devuelve sin probar más.
- *El `request_id`:* cada operación que cambia algo recibe uno nuevo (128 bits
  al azar) **antes** de probar el primer gateway, y todos los intentos llevan el
  mismo.
- *Si ningún gateway confirma un cambio:* no dice "falló", dice "quizá se hizo"
  y muestra el `request_id`, para repetir la operación con
  `-request-id` y saber qué pasó.

**Por qué este diseño.** El failover está en el cliente porque así no hace
falta un balanceador, que sería otro componente que puede caerse. El
`request_id` es lo que hace seguro probar otro gateway: si el primero sí hizo
el cambio y solo se perdió la respuesta, meta lo reconoce y no lo hace dos
veces. Los 40 s son más que los 30 s del gateway, para que sea el gateway quien
corte primero y conteste un error claro en vez de dejar al cliente sin
respuesta. Los 5 s para conectar son para una máquina que no contesta ni para
abrir la conexión (apagada o fuera de la red). En nuestro despliegue no llega a
pasar: el puerto de un nodo aislado lo publica Docker, que corta la conexión en
el acto, y el cliente pasa al siguiente en 0,1 s.

**Fallo propio.** Si el cliente se cae a mitad de un put, el sistema queda
como si el put no hubiera terminado: puede haber bytes sin ficha, que borra la
limpieza. Si se cae después de que meta creó la ficha, el archivo existe; el
usuario lo verá con `list`.

**Fallo de una dependencia.**

| Falla | Qué pasa |
|---|---|
| Un gateway muerto o aislado | La conexión falla enseguida y pasa al siguiente |
| Un gateway congelado | Acepta la conexión y no contesta: espera 40 s y pasa al siguiente. En una sesión interactiva empieza después por el que contestó y ya no vuelve a esperar; con órdenes sueltas espera en cada una, porque cada orden es un programa nuevo |
| Todos los gateways | `ServiceUnavailable`, con el `request_id` si era un cambio |

**Evidencia.** `test_the_client_skips_a_frozen_gateway` (entre 30 y 70 s),
`test_an_isolated_gateway_is_skipped_at_once` (menos de 15 s), y las pruebas de
`tests/native/test_native_cli.py` y `test_native_client.py`.

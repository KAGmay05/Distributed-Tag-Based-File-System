# Sistema de archivos distribuido basado en etiquetas

Informe de arquitectura de la versión sin Ray. Sistemas Distribuidos.

| Integrante | Grupo |
|---|---|
| **Kelen Alfaro García** | **C411** |
| **Adriana Boué García** | **C411** |

El código está en [`native/`](native/), y cómo levantar los cinco nodos, en
[`native/deploy/README.md`](native/deploy/README.md).

## Índice

- [1. El servicio y sus garantías](#1-el-servicio-y-sus-garantías)
- [2. Arquitectura sin Ray](#2-arquitectura-sin-ray)
  - [2.1 Nodos y procesos](#21-nodos-y-procesos)
  - [2.2 Qué hacía Ray y quién lo hace ahora](#22-qué-hacía-ray-y-quién-lo-hace-ahora)
  - [2.3 Registro de decisiones](#23-registro-de-decisiones)
  - [2.4 Por qué aguanta dos fallos a la vez](#24-por-qué-aguanta-dos-fallos-a-la-vez)
  - [2.5 Las preguntas del diseño, una por una](#25-las-preguntas-del-diseño-una-por-una)
  - [2.6 Qué usamos que no hemos escrito](#26-qué-usamos-que-no-hemos-escrito)
- [3. Fichas: gateway, store, meta, reparación, limpieza y cliente](#3-fichas-gateway-store-meta-reparación-limpieza-y-cliente)
  - [Gateway](#gateway)
  - [Store](#store)
  - [Meta (réplica de Raft)](#meta-réplica-de-raft)
  - [Reparación](#reparación)
  - [Limpieza](#limpieza)
  - [Cliente (`tagfs`)](#cliente-tagfs)
- [4. Operación de extremo a extremo: subir un archivo](#4-operación-de-extremo-a-extremo-subir-un-archivo)
- [5. Dos fallos a la vez y recuperación](#5-dos-fallos-a-la-vez-y-recuperación)

---

## 1. El servicio y sus garantías

### Qué hace

Es un sistema para guardar archivos y encontrarlos por etiquetas, no por
carpetas. Un usuario sube un archivo con las etiquetas que quiera y después lo
busca con expresiones como `clase AND NOT borrador`.

La Fase 1 era un prototipo en Python sobre Ray, con todo en memoria. Esta
versión está escrita en Go sin Ray: los mecanismos distribuidos que daba Ray, y
los que faltaban, los construimos nosotros.

**Clientes.** Personas que usan el programa `tagfs` desde la terminal, o
programas que usan la misma API HTTP. Cada petición lleva usuario y contraseña,
y cada usuario solo ve sus archivos.

| Operación | Qué observa el cliente cuando sale bien |
|---|---|
| `put` | recibe el ID del archivo. Desde ese momento aparece en `list` y `query` por cualquier gateway |
| `get` | recibe el nombre, las etiquetas, la versión y exactamente los bytes que se subieron |
| `add-tags`, `remove-tags`, `rename`, `delete` | recibe la versión nueva. Las consultas siguientes ya ven el cambio |
| `query`, `list` | recibe los archivos que cumplen la expresión, o todos |
| `delete`, `add-tags` y `remove-tags` por consulta | recibe qué archivos cumplían la expresión y su versión. Se cambian todos a la vez: nadie ve la mitad hecha |

Cuando sale mal recibe un error con nombre. Unos son respuestas definitivas
(`FileNotFound`, `InvalidTag`, `InvalidQuery`, `InvalidRequest`,
`Unauthorized`). Otros dicen que ahora no se puede (`ServiceUnavailable`,
`StorageUnavailable`), y el cliente prueba otro gateway.

### Las dos clases de datos

Todo el diseño parte de separar dos cosas que se comportan distinto:

- **Los bytes (contenidos).** Ocupan mucho y nunca cambian: su nombre es su
  SHA-256, así que bytes distintos son otro contenido. Basta con tener varias
  copias. Los guarda `store`.
- **Las fichas (metadatos).** Ocupan poco y cambian: dueño, nombre, etiquetas,
  versión y hash del contenido. Todos los nodos tienen que estar de acuerdo en
  el orden de los cambios. Las guarda `meta`, replicadas con Raft.

### Qué garantiza

| Garantía | Cómo se consigue |
|---|---|
| Sigue funcionando, para leer y escribir, con **dos nodos caídos** de cinco | 3 copias de cada contenido, 5 réplicas de meta, 5 gateways |
| Un cambio confirmado no se pierde | antes de contestar, los bytes están en 3 discos y la ficha en el log de 3 réplicas |
| Una lectura ve todos los cambios confirmados antes | las lecturas también pasan por el líder y la mayoría |
| Reintentar no repite el cambio | cada cambio lleva un `request_id`, y meta recuerda su resultado |
| Nunca se entregan bytes dañados | el hash se comprueba en cada lectura |

### Qué no garantiza

- **Con tres nodos caídos se para.** No contesta, en vez de contestar con datos
  viejos. Al volver uno de los tres, sigue.
- **"No disponible" no significa "no se hizo".** Si se pierde la respuesta de un
  cambio, pudo hacerse. El cliente lo dice y da el `request_id` para repetirlo.
- **Las contraseñas y los datos viajan sin cifrar** (no hay TLS), y los procesos
  se fían entre ellos. Suponemos que la red interna es de confianza.

---

## 2. Arquitectura sin Ray

### 2.1 Nodos y procesos

El sistema son cinco nodos iguales. Cada nodo es un contenedor de Docker con
tres procesos, cada uno con su puerto:

| Proceso | Puerto | Qué hace |
|---|---|---|
| gateway | 8100 | Recibe las peticiones de los clientes, comprueba el usuario y coordina meta y los stores. En segundo plano repara las copias que faltan y borra las que sobran |
| store | 8101 | Guarda en el disco del nodo los bytes de los contenidos, cada uno en un archivo con su SHA-256 como nombre |
| meta | 8102 | Guarda las fichas de los archivos (dueño, nombre, etiquetas, hash del contenido y versión), el índice de etiquetas, los avisos de put y los resultados de cada `request_id`. Es una réplica: las cinco se ponen de acuerdo con Raft |

Que los cinco nodos sean iguales es una decisión: no hay un nodo "maestro" que
haya que proteger aparte, y cualquier gateway puede atender cualquier petición.

```mermaid
flowchart LR
    C["cliente tagfs"]

    subgraph N1["node1"]
        G1[gateway :8100] --- S1[store :8101]
        G1 --- M1[meta :8102]
    end
    subgraph N2["node2"]
        G2[gateway] --- S2[store]
        G2 --- M2[meta]
    end
    subgraph N3["node3"]
        G3[gateway] --- S3[store]
        G3 --- M3[meta]
    end
    subgraph N4["node4"]
        G4[gateway] --- S4[store]
        G4 --- M4[meta]
    end
    subgraph N5["node5"]
        G5[gateway] --- S5[store]
        G5 --- M5[meta]
    end

    C -->|HTTP + Basic Auth| G1 & G2 & G3 & G4 & G5
    G2 -.->|copias| S1 & S3 & S4
    M1 <-.->|Raft| M2 & M3 & M4 & M5
```

(Para no llenar el dibujo, solo se ven las copias que manda el gateway de
node2. Cualquier gateway habla con los cinco stores.)

#### Canales de comunicación

Todos los mensajes son HTTP con cuerpo JSON y método POST, con la biblioteca
estándar de Go (`net/http`, `encoding/json`). Los bytes de un contenido viajan
dentro del JSON en base64. Cada mensaje está definido como un `struct` en
`native/internal/api`.

| De | A | Qué viaja | Plazo |
|---|---|---|---|
| cliente | cualquier gateway | las 12 operaciones del contrato (`/files/put`, `/files/get`, `/files/query`...), con usuario y contraseña en la cabecera `Authorization` | 40 s por intento, 5 s para conectar |
| gateway | los 5 stores | `/store/put`, `get`, `has`, `list` y `delete` | 8 s por copia al guardar; 30 s en total |
| gateway | el líder de meta | `/meta/intent`, `create`, `get`, las demás operaciones y `/meta/content-in-use` | 3 s por intento; 10 s en total, buscando al líder |
| meta | meta de los demás nodos | mensajes de Raft, en `/raft/messages` (ver la ficha de meta) | 300 ms |

Toda llamada entre procesos tiene un plazo. En la Fase 1 lo daba
`ray.get(timeout=...)`; ahora lo pone cada cliente HTTP, y además cada
operación del gateway tiene un límite total de 30 s.

#### Cómo se encuentran: configuración estática

No hay descubrimiento dinámico. Cada proceso recibe al arrancar, por variables
de entorno, dónde está todo lo demás:

- `STORES=node1=http://node1:8101,...,node5=http://node5:8101`: los cinco stores, con su nombre.
- `META_PEERS=node1=http://node1:8102,...,node5=http://node5:8102`: las cinco réplicas de meta. Quién es el líder no se configura: se descubre preguntando.
- `TAGFS_GATEWAYS` (en el cliente): la lista de gateways.

Los nombres (`node1`...) los resuelve el DNS de la red de Docker `tagfs`, así
que ningún proceso usa IPs. Elegimos una configuración estática porque el
conjunto de nodos no cambia durante una ejecución: el enunciado pide aguantar
fallos, no que entren y salgan nodos. Con un conjunto fijo, una membresía
dinámica (gossip, un registro) sería un mecanismo más que puede fallar, sin
nada que ganar.

**Qué nodos están vivos** no se guarda en ningún sitio. Se descubre al usar el
sistema: el gateway prueba los stores y, si uno no contesta a tiempo, usa el
siguiente; la reparación y la limpieza preguntan a los cinco stores en cada
ronda y dan por muerto, solo en esa ronda, al que no contesta en 5 s.

#### Dónde está cada estado

| Estado | Dónde | Cuántas copias | Quién decide |
|---|---|---|---|
| Bytes de los contenidos | store, en disco (`/data/store`, volumen de Docker) | 3, en nodos distintos | el anillo de hashing consistente, el mismo en todos los gateways |
| Fichas, índice de etiquetas, avisos de put, resultados por `request_id` | meta, en memoria; se reconstruye con el log de Raft, en disco (`/data/raft`) | una por nodo, replicada con Raft | el líder de Raft |
| Usuarios y contraseñas | `users.json`, montado de solo lectura en los cinco nodos | 5 iguales | nadie: no cambia en ejecución |
| Gateway, reparación, limpieza | no tienen estado propio que haya que conservar | — | — |

El gateway no guarda nada. Por eso se puede reiniciar o perder sin
consecuencias, y por eso cualquier gateway sirve para cualquier petición.

### 2.2 Qué hacía Ray y quién lo hace ahora

En el mapa de dependencias de la Fase 1 apuntamos qué nos daba Ray. Esta tabla
dice, fila por fila, quién lo asume ahora y cómo.

| Lo que daba Ray | Fase 1 | Ahora | Dónde está en el código |
|---|---|---|---|
| **Ejecución remota**: llamar a otro proceso, con plazo y con errores que se entiendan | `.remote()`, `ray.get(timeout)`. Ray envolvía las excepciones en `RayTaskError` | HTTP + JSON. Cada error del contrato viaja como `{"error": "FileNotFound", "message": ...}` con su código HTTP, y se reconstruye al otro lado. Si el otro proceso no contesta o contesta algo que no se entiende, el error es `ServiceUnavailable` o `StorageUnavailable` | `internal/httpjson/call.go`, `internal/api/errors.go` |
| **Varias llamadas a la vez y quedarse con la primera buena** | `ray.wait()` | Goroutines y un canal. Al guardar, las 3 copias salen a la vez. Al leer, se pregunta al primer nodo y, si en 2 s no contesta, también al siguiente, sin dejar de esperar al primero | `internal/gateway/replicas.go` |
| **Estado dentro de un worker, una llamada a la vez** | Actores: cada shard atendía de una en una | Los procesos con estado son store y meta, cada uno con su candado (`sync.Mutex`): en store, dos escrituras no se cruzan; en meta, cada cambio se aplica entero antes del siguiente | `internal/store/store.go`, `internal/meta/server.go` |
| **Durabilidad** | Nada: todo vivía en memoria | Store: archivo temporal, `fsync`, `rename` y `fsync` de la carpeta. Un contenido existe entero o no existe. Meta: cada cambio está en el log de Raft de 3 nodos, con `fsync`, antes de confirmarlo | `internal/store/store.go`, `internal/raft/disk_storage.go` |
| **Llevar los bytes a N réplicas** | `ray.put()` una vez y un `ObjectRef` para cada réplica | Se envían los bytes en cada petición: tres copias viajan por la red. Lo aceptamos porque los archivos son pequeños (el límite es 96 MiB por petición) | `internal/gateway/replicas.go` |
| **Scheduling / placement**: dónde vive cada cosa | El scheduler de Ray colocaba los actores; el anillo elegía el almacén | El despliegue fija un proceso de cada tipo por nodo. El anillo elige los nodos de cada contenido: 100 puntos por nodo, SHA-256 del nombre, y de ahí el orden de preferencia de los cinco nodos para cada hash | `internal/ring/ring.go`, `native/deploy/README.md` |
| **Membresía** | El `RayCluster` repartía los handles; el GCS guardaba los nombres | Configuración estática (`STORES`, `META_PEERS`, `TAGFS_GATEWAYS`) y el DNS de la red de Docker. Vivo o muerto se decide en cada petición o en cada ronda | `native/deploy/node.sh` |
| **Reintentos** | `max_retries=0` en los clientes porque un `put` repetido creaba otro archivo | Cada operación que cambia algo lleva un `request_id` que crea el cliente. Meta recuerda el resultado de cada `request_id` de cada usuario: si llega otra vez, devuelve el resultado del primer intento sin volver a hacerlo. Así el cliente puede reintentar siempre en otro gateway | `internal/client/requestid.go`, `internal/meta/state.go` |
| **Reinicio de un proceso caído** | `max_restarts=-1` en el `TagShard` | No reiniciamos automáticamente (`--restart no`): un nodo caído se queda caído hasta que alguien lo arranca. Mientras, el resto sigue funcionando y la reparación repone sus copias en otros nodos. Al volver, el store conserva su disco y meta recupera su log y recibe del líder lo que se perdió | `native/deploy/node.sh` |
| **Recursos / backpressure** | El raylet repartía las CPU | Cada gateway atiende como máximo 32 peticiones a la vez y a la 33 le contesta enseguida `ServiceUnavailable`, para que el cliente pruebe otro gateway. Tamaños máximos de cada petición (96 MiB con contenido, 1 MiB sin él) | `internal/gateway/limit.go`, `server.go` |
| **Monitoreo** | El PID de cada actor y los logs de Ray | Logs JSON (`log/slog`) con una línea por petición: ruta, código, duración, `request_id` y `file_id`. La reparación y la limpieza escriben cada copia que hacen o borran | `internal/gateway/log.go` |
| **Limpieza de bytes sin dueño** | `collect_garbage()` a mano, que no debía cruzarse con ningún `put` | Automática en cada gateway. Un put deja primero un aviso en meta, que dura 10 minutos. La limpieza no borra nada que tenga un aviso vivo ni un contenido que lleve sin usarse menos que un margen (`-orphan-grace`, 1 minuto por defecto), y antes de borrar vuelve a preguntar | `internal/cleanup` |
| **Reparación de copias** | `reconcile()` a mano | Automática en cada gateway, cada pocos segundos. Cada copia la hace un solo nodo, el responsable | `internal/repair` |

Lo que **no** construimos, porque el problema no lo necesita: un scheduler
general (los servicios no se mueven), un almacén de resultados como el de los
`ObjectRef` y la recomputación por linaje (el contenido no se calcula: lo trae
el cliente), y un sistema de membresía dinámica (los nodos son fijos).

### 2.3 Registro de decisiones

| Requisito | Fase 1 (Ray) | Alternativas | Elegido | Por qué / qué cuesta |
|---|---|---|---|---|
| Comunicación | llamadas a actores | gRPC, HTTP+JSON | HTTP+JSON con la biblioteca estándar | Se lee con cualquier herramienta (`curl`, los logs) y no hace falta generar código. Cuesta un tercio más de bytes por el base64 |
| Descubrimiento | runtime de Ray | estático, registro, gossip | estático por variables de entorno | Los nodos no cambian durante una ejecución. Añadir un nodo obliga a reiniciar todos con las listas nuevas |
| Dónde va cada contenido | anillo en cada cliente | tabla central, anillo | anillo de hashing consistente, igual en todos los gateways | Todos calculan lo mismo sin hablar entre ellos. No hay tabla que replicar |
| Copias de un contenido | se aceptaba con 1 | 1, mayoría, todas | 3 confirmadas antes de contestar | Con 3 copias, dos nodos caídos dejan al menos una. El put tarda lo que tarde la copia más lenta |
| Estado de meta | actor en memoria | disco local, primario/respaldo, log replicado | log replicado con Raft en los 5 nodos | Con mayoría de 3, aguanta dos fallos sin perder ni inventar cambios. Una partición minoritaria no puede escribir |
| Implementar Raft | — | biblioteca de Raft, etcd, implementación propia | propia (`internal/raft`) | Una biblioteca tomaría por nosotros las decisiones distribuidas, y el proyecto exige que las tome nuestro código. Cuesta más pruebas |
| Lecturas de meta | el actor contestaba | leer de cualquier réplica, leer del líder, pasar por el log | pasan por el log, como los cambios | Nunca devuelven datos viejos, aunque el líder esté aislado sin saberlo. Cada lectura espera a la mayoría |
| Reintentos | `max_retries=0` | no reintentar, idempotencia, deduplicación | `request_id` del cliente, deduplicado en meta | Reintentar es siempre seguro. Meta tiene que recordar los resultados |
| Failover del cliente | el handle del actor | balanceador, DNS, cliente | el cliente prueba los gateways uno tras otro y recuerda el último que contestó | Sin piezas nuevas. Un gateway congelado cuesta 40 s antes de pasar al siguiente |
| Nodo caído | reinicio por Ray | reinicio automático, reparación | reparación: los vivos reponen las copias que faltan | No depende de que el nodo vuelva. Si vuelve, la limpieza quita la copia que sobra |
| Bytes sin dueño | recolección manual | contador de referencias, aviso + margen | aviso en meta antes de subir bytes, margen de tiempo y varias comprobaciones | Nunca borra un put a medias. A cambio, los bytes de un archivo borrado tardan un rato en desaparecer |
| Seguridad | ninguna | tokens, Basic Auth | Basic Auth en el gateway; el usuario sale de la cabecera, nunca del cuerpo | Simple y estándar. La contraseña viaja sin cifrar dentro de la red de Docker (no hay TLS) |

### 2.4 Por qué aguanta dos fallos a la vez

El enunciado pide que el sistema siga funcionando con dos componentes caídos
a la vez, sean procesos o nodos completos. Cada parte cubre los dos fallos a su
manera (la sección 5 lo justifica par por par):

- **Bytes:** cada contenido está en 3 nodos distintos. Con dos caídos queda al
  menos una copia, y el gateway la encuentra porque al leer pregunta a todos los
  nodos en el orden del anillo. Los puts nuevos usan suplentes y también tienen
  3 copias.
- **Gateways:** hay cinco y no guardan estado. El cliente prueba el siguiente.
- **Meta:** Raft necesita mayoría, 3 de 5. Con dos caídos quedan 3. Por eso son
  cinco nodos: para aguantar 2 fallos con mayoría hacen falta 2 × 2 + 1.
- **Usuarios:** cada nodo tiene su copia del archivo.

### 2.5 Las preguntas del diseño, una por una

| Pregunta | Respuesta |
|---|---|
| **Comunicación** | HTTP + JSON entre todos los procesos, siempre con plazo (2.1) |
| **Identidad** | Usuario: su nombre, comprobado con la contraseña. Nodo: un nombre fijo (`node1`...). Archivo: 128 bits al azar que crea el gateway. Contenido: su SHA-256. Operación: el `request_id` que crea el cliente |
| **Descubrimiento** | Listas estáticas al arrancar. El cliente necesita la dirección de al menos un gateway vivo |
| **Membresía** | Fija: los cinco nodos de la configuración. La mayoría de Raft se cuenta siempre sobre cinco, estén vivos o no. Si se contara sobre los vivos, dos lados de una partición podrían creerse mayoría |
| **Propiedad del estado** | De las fichas manda el líder de Raft. De los bytes no manda nadie: no cambian, y cualquiera puede comprobar una copia con su hash. El anillo solo dice dónde deben estar |
| **Durabilidad** | Se contesta "hecho" cuando los bytes están en 3 discos y la ficha en el log, también en disco, de 3 réplicas |
| **Replicación** | Fichas: en los 5 nodos, con consenso, porque cambian. Bytes: en 3, sin consenso, porque no cambian |
| **Consistencia** | Las operaciones sobre fichas son linealizables: hay un único orden, y quien lee después de un cambio confirmado lo ve, sea cual sea el gateway. Dos cambios a la vez se aplican uno detrás de otro |
| **Reintentos** | Leer, avisar y guardar bytes se puede repetir sin efecto. Los cambios llevan `request_id`, y meta devuelve el primer resultado si le llega repetido |
| **Detección de fallos** | Por plazos. Un nodo que no contesta es *sospechoso*, no muerto: congelado y lento se ven igual. Por eso sospechar nunca borra ni quita nada: solo hace probar otro nodo, copiar de más o pedir votos, y equivocarse no hace daño |
| **Partición** | Sigue el lado con 3 nodos o más. El otro no cambia ni lee fichas, y no borra bytes |
| **Recuperación** | El nodo arranca con su disco, sigue al líder y recibe lo que se perdió (sección 5) |
| **Reconciliación** | Log: manda el del líder, y lo que la réplica tenga distinto se sustituye. Índice: cambia con la ficha en el mismo comando, así que no se separan. Bytes: la reparación copia los que faltan y la limpieza quita los que sobran |
| **Scheduling** | No hay trabajos que repartir. Lo único que se reparte es la reparación y la limpieza: de cada contenido se ocupa el primer nodo vivo del anillo |
| **Sobrecarga** | 32 peticiones a la vez por gateway; las demás se rechazan al momento, sin cola. Hay tamaños máximos, y la cola de mensajes de Raft hacia cada nodo también tiene límite: si se llena, se descartan y Raft los repite |
| **Observabilidad** | Logs JSON: una línea por petición con su `request_id`, copias hechas y borradas, rondas de limpieza paradas, cambios de líder y réplicas con las que se pierde el contacto |
| **Seguridad** | El gateway comprueba la contraseña (guardada con PBKDF2) y meta, que el archivo sea de ese usuario. Dentro de la red, los procesos se fían unos de otros. Stores y meta no se publican fuera de ella |

**Mecanismos que no usamos, y por qué**

- *Gossip o un registro de nodos:* los nodos son fijos.
- *2PC (confirmación en dos fases):* un `put` toca los stores y meta, pero no
  hace falta que cambien a la vez. Los bytes sin ficha no los ve nadie, así que
  basta el orden: aviso, bytes y ficha.
- *CRDT:* sirven para aceptar cambios en los dos lados de una partición y
  mezclarlos después. Preferimos que un solo lado siga, para que una consulta
  nunca devuelva algo que luego cambie al mezclar.
- *Mayorías para los bytes:* no cambian, así que cualquier copia sana es la
  buena.

### 2.6 Qué usamos que no hemos escrito

Todas las decisiones distribuidas las toma nuestro código: a qué nodo ir, cuándo
rendirse, quién es el líder, cuándo algo está confirmado y qué copiar o borrar.
De fuera usamos:

- la **biblioteca estándar de Go**, para HTTP, JSON, hashes y disco;
- **`golang.org/x/term`**, solo para leer la contraseña sin mostrarla;
- **Docker**, para ejecutar los nodos y darles nombre en la red. Cada nombre
  lleva siempre a un único nodo: Docker no elige réplicas, no redirige y no
  reinicia nada (`--restart no`).

---

## 3. Fichas: gateway, store, meta, reparación, limpieza y cliente

La reparación y la limpieza corren dentro del proceso gateway, pero tienen
sus propias decisiones y sus propios fallos, así que van en fichas aparte.

---

### Gateway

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

### Store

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

### Meta (réplica de Raft)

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

### Reparación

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

### Limpieza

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

### Cliente (`tagfs`)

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

---

## 4. Operación de extremo a extremo: subir un archivo

Seguimos un `put`: es la operación que toca todos los componentes (cliente,
gateway, meta y tres stores) y la que tiene que ser durable. Al final está el
`get` que lo lee y qué cambia si se pierde la respuesta.

Los datos son de una ejecución real con el cluster de `native/deploy/README.md`:

```powershell
$env:TAGFS_GATEWAYS = "localhost:8110,localhost:8120,localhost:8130,localhost:8140,localhost:8150"
$env:TAGFS_USER = "test01"; $env:TAGFS_PASSWORD = "test"
tagfs put nota.txt -tags clase,distribuidos
```

```
be3da0251acd267204163c4cadb41487
```

`nota.txt` tiene 22 bytes ("hola desde la prueba 1"), y su SHA-256 es
`08be0804...aac084`. El líder de meta en ese momento era node4.

```mermaid
sequenceDiagram
    participant C as cliente tagfs
    participant G as gateway node1
    participant M as meta líder (node4)
    participant R as otros 4 meta
    participant S3 as store node3
    participant S1 as store node1
    participant S5 as store node5

    C->>C: request_id = R1
    C->>G: POST /files/put (Basic Auth)
    G->>G: usuario, límite, file_id, hash
    G->>M: /meta/intent {file_id, hash}
    M->>R: Raft: append-request
    R-->>M: 3 de 5 en disco
    M-->>G: {}
    par las tres copias a la vez
        G->>S3: /store/put {hash, bytes}
        G->>S1: /store/put {hash, bytes}
        G->>S5: /store/put {hash, bytes}
    end
    S3-->>G: {} (ya en disco)
    S1-->>G: {}
    S5-->>G: {}
    G->>M: /meta/create {request_id, user, file_id, ...}
    M->>R: Raft: append-request
    R-->>M: 3 de 5 en disco
    M-->>G: {file_id, version: 1}
    G-->>C: 200 {file_id}
```

### Paso 1. El cliente prepara la petición

`tagfs` lee `nota.txt` y crea un `request_id`: 128 bits al azar escritos como
26 letras y números (`client.NewRequestID`). Se crea **una vez**, antes de
elegir gateway, y todos los intentos de este put llevarán el mismo. Aquí lo
llamamos `R1`; en esta ejecución fue `HAPEPVDF6ZG3SPHPULBJSVBNPB`.

Elige el gateway: el último que contestó; si es la primera operación, el
primero de la lista, `localhost:8110` (node1). Envía:

```
POST /files/put
Authorization: Basic dGVzdDAxOnRlc3Q=
{"request_id": "R1", "name": "nota.txt", "tags": ["clase", "distribuidos"], "content": "aG9sYSBkZXNkZS..."}
```

El contenido va en base64. El cliente esperará como mucho 40 s.

*Estado que cambia:* ninguno.

### Paso 2. El gateway deja pasar la petición

La petición atraviesa, en este orden:

1. **Límite de peticiones:** si el gateway ya atiende 32, contesta enseguida
   `ServiceUnavailable` y el cliente pasaría al gateway de node2.
2. **Usuario:** comprueba `test01` / `test` contra `users.json` con PBKDF2. Si
   no coincide, `Unauthorized`, que el cliente no reintenta en otro gateway
   porque todos dirían lo mismo. A partir de aquí el usuario es `test01`, y sale
   de la cabecera, no del cuerpo.
3. **Tamaño:** el cuerpo no puede pasar de 96 MiB.

Desde ese momento corre un reloj de 30 s para toda la operación.

*Decisiones:* normaliza las etiquetas (`clase`, `distribuidos`; una etiqueta
inválida termina aquí con `InvalidTag`), crea el ID del archivo, 16 bytes al
azar (`be3da025...`), y calcula el hash de los bytes (`08be0804...`).

*Estado que cambia:* ninguno todavía.

### Paso 3. El aviso a meta

```
gateway → meta   POST /meta/intent  {"file_id": "be3da025...", "content_hash": "08be0804..."}
meta → gateway   200 {}
```

*Estado que cambia:* meta guarda el aviso "el archivo `be3da025...` va a usar
el contenido `08be0804...`", que caduca en 10 minutos. Es un comando de Raft: el
líder contesta cuando está en el log de 3 de las 5 réplicas.

*Por qué va antes que los bytes:* desde este momento, `/meta/content-in-use`
incluye `08be0804...`. La limpieza pregunta primero a los stores y después a
meta, así que si ve estos bytes en un store, ya los verá en uso. Si el aviso
fuera después de los bytes, habría un momento en que estarían en disco sin que
nadie los reclame, y la limpieza podría borrarlos.

Si meta no contesta en 10 s: `ServiceUnavailable`, y no se ha guardado ningún
byte.

### Paso 4. Las tres copias

El anillo da, para `08be0804...`, este orden de los cinco nodos:

```
node3  node1  node5  |  node4  node2
  ── las 3 copias ──     suplentes
```

El gateway envía a la vez, cada uno con 8 s de plazo:

```
gateway → store node3   POST /store/put  {"hash": "08be0804...", "content": "aG9sYS..."}
gateway → store node1   POST /store/put  (lo mismo)
gateway → store node5   POST /store/put  (lo mismo)
```

En cada store:

1. Comprueba que el SHA-256 de los bytes es `08be0804...`. Si no,
   `ContentCorrupted`.
2. Toma el candado del store.
3. Si ya tiene una copia sana de ese hash, contesta que sí sin escribir. Así
   un reintento o dos archivos con los mismos bytes no escriben dos veces.
4. Escribe en `/data/store/.tmp-XXXX`, hace `fsync`, lo renombra a
   `/data/store/08be0804...` y hace `fsync` de la carpeta.
5. Contesta `200 {}`.

*Decisión:* el gateway cuenta las respuestas. Con tres buenas sigue. Si una
falla (o no llega en 8 s), envía esa copia a node4; si falla otra, a node2. Si
se acaban los suplentes sin llegar a tres: `StorageUnavailable`.

*Estado que cambia:* tres archivos nuevos, uno en el disco de node3, otro en
el de node1 y otro en el de node5. Lo comprobamos mirando el store de cada
nodo (`docker exec node1 ls /data/store`, y así hasta node5):

```
node1: 08be08049c2d3ddb63073223b545d96b2058bbd8e6b249ba639fa0a387aac084
node2: (vacío)
node3: 08be08049c2d3ddb63073223b545d96b2058bbd8e6b249ba639fa0a387aac084
node4: (vacío)
node5: 08be08049c2d3ddb63073223b545d96b2058bbd8e6b249ba639fa0a387aac084
```

### Paso 5. La ficha

```
gateway → meta   POST /meta/create  {"request_id": "R1", "user": "test01", "file_id": "be3da025...",
                                     "name": "nota.txt", "tags": ["clase", "distribuidos"],
                                     "content_hash": "08be0804..."}
meta → gateway   200 {"file_id": "be3da025...", "version": 1}
```

*Decisiones de meta:*

1. ¿Ya vio el `request_id` `R1` de `test01`? No: es la primera vez.
2. ¿Hay un aviso vigente para `be3da025...` con ese mismo hash? Sí. Si hubiera
   caducado, contestaría `IntentExpired`: no crea fichas de bytes que la
   limpieza quizá ya borró.

*Estado que cambia en meta:*

- nueva ficha: `be3da025...`, dueño `test01`, `nota.txt`, `clase` y
  `distribuidos`, contenido `08be0804...`, versión 1;
- el índice: `clase → be3da025...` y `distribuidos → be3da025...` (de `test01`);
- se borra el aviso: ahora es la ficha la que mantiene el contenido en uso;
- se apunta que el `request_id` `R1` de `test01` dio `{be3da025..., 1}`.

*Cómo se confirma:* el líder escribe el comando en su log y lo envía a las otras
cuatro réplicas (`append-request`). Cada una lo guarda en su disco y contesta.
Cuando lo tienen 3 de 5, contando al líder, está confirmado: el líder lo aplica,
con las decisiones de arriba, y contesta al gateway. **Desde ese momento el
archivo existe** y no se pierde aunque caigan dos nodos.

### Paso 6. La respuesta

```
gateway → cliente   200 {"file_id": "be3da0251acd267204163c4cadb41487"}
```

El gateway escribe su línea de log. Esta es la de este put:

```json
{"time":"2026-12-30T16:28:02.325Z","level":"INFO","msg":"petición","process":"gateway",
 "path":"/files/put","status":200,"duration_ms":19,
 "request_id":"HAPEPVDF6ZG3SPHPULBJSVBNPB","file_id":"be3da0251acd267204163c4cadb41487"}
```

Con el `request_id` se puede seguir la operación en los logs de todos los
nodos, incluidos los reintentos.

El cliente apunta que node1 contestó (la próxima operación empezará por él) e
imprime el ID.

*Lo que el sistema promete a partir de aquí:* el archivo aparece en `list` y en
`query "clase"` desde cualquier gateway, sus bytes están en el disco de tres
nodos distintos y su ficha, en el log de al menos tres. Todo esto tardó 19 ms.

### Después: leerlo

```
tagfs get be3da0251acd267204163c4cadb41487 -o copia.txt
```

1. Cliente → gateway: `POST /files/get {"file_id": "be3da025..."}`. Solo lee,
   así que no lleva `request_id`.
2. Gateway → meta: `/meta/get {"user": "test01", "file_id": "be3da025..."}`.
   El líder confirma con la mayoría que sigue siéndolo y devuelve la ficha, con
   el hash. Si fuera de otro usuario, diría
   `FileNotFound`.
3. Gateway → stores, en el orden del anillo: primero node3. Si no contesta en
   2 s, pregunta también a node1, y así. Se queda con la primera copia cuyo
   hash coincide (el cliente HTTP del store lo comprueba otra vez, por si los
   bytes se dañaron en el camino).
4. Gateway → cliente: nombre, bytes, etiquetas y versión.

En la prueba manual 3 lo hicimos con node3 muerto: el gateway no obtuvo nada
de node3 y leyó de node1, y el cliente recibió los 22 bytes sin enterarse.

### Si se pierde la respuesta

Supongamos que el gateway de node1 hace los pasos 2 a 5 y muere antes del
paso 6. El archivo existe, pero el cliente no lo sabe.

1. El cliente no recibe respuesta. `ServiceUnavailable` es motivo para probar
   otro, así que reenvía **la misma petición, con el mismo `request_id`
   `R1`**, al gateway de node2.
2. El gateway de node2 hace todo otra vez, con un `file_id` nuevo: deja un
   aviso nuevo y envía los bytes a node3, node1 y node5. Los stores ya tienen
   una copia sana y contestan que sí sin escribir nada.
3. En `/meta/create`, meta ve que el `request_id` `R1` de `test01` ya
   tiene resultado y devuelve el del primer intento: `{be3da025..., 1}`. No
   crea otra ficha.
4. El cliente recibe `be3da025...`, el mismo ID que si nada hubiera fallado.

Queda un aviso suelto del segundo intento, que caduca en 10 minutos y no hace
daño: solo retrasa la limpieza de esos bytes si el archivo se borra.

Lo mismo pasa si quien muere es el líder de meta: el gateway repite la petición
con el líder nuevo, y el `request_id` evita que se haga dos veces.

En la Fase 1 este caso creaba un segundo archivo. Por eso los clientes de Ray
tenían `max_retries=0`.

### Si un nodo está congelado durante el put

En las pruebas de Docker se ve con node2 congelado (`docker pause node2`) y
un contenido cuyo orden empieza por node2. El gateway envía las tres copias a
la vez; node2 acepta la conexión y no contesta. A los 8 s el gateway da esa
copia por fallida y la envía al primer suplente. La línea de log de ese put:

```json
{"path":"/files/put","status":200,"duration_ms":8035,"request_id":"QJ23RUESCOX66NBWO54YULRLFY",...}
```

8035 ms en vez de unos 20: los 8 s de espera más la copia en el suplente. El
cliente recibe su ID igual, y el archivo tiene tres copias confirmadas. Si
node2 vuelve, la reparación y la limpieza lo dejan en su sitio (secciones de
la reparación y la limpieza en las fichas).

---

## 5. Dos fallos a la vez y recuperación

### Qué fallos consideramos

| Fallo | Cómo lo provocamos | Qué ven los demás |
|---|---|---|
| Caída | `docker kill` | la conexión falla enseguida |
| Congelación | `docker pause` | acepta la conexión y no contesta: solo se nota por el plazo |
| Aislamiento | `docker network disconnect` | no se llega a él, pero él sigue funcionando por su lado |
| Disco perdido | borrar los archivos del store | el nodo contesta, pero le faltan datos |

Si un proceso se cae, el nodo entero se apaga (`node.sh`). Es a propósito: así
no hay nodos a medias, y dos procesos caídos son, como mucho, dos nodos caídos.

No consideramos nodos que mientan ni atacantes dentro de la red.

### Por qué cubre cualquier pareja

En cada nodo hay cinco componentes: gateway, reparación y limpieza (los tres en
el proceso gateway), store y meta. En vez de probar todas las parejas, las
reducimos a una:

1. **Un proceso caído no es peor que su nodo caído.** Si falla un proceso se
   pierde, como mucho, lo que se perdería con todo el nodo. De hecho `node.sh`
   apaga el nodo entero.
2. **Por eso, dos componentes caídos afectan como mucho a dos nodos,** sean dos
   procesos, dos nodos, o un proceso y otro nodo. Si están en el mismo nodo, es
   un solo nodo caído.
3. **Los nodos son iguales,** así que no importa cuáles sean. Quedan tres nodos
   completos, y con tres basta para todo:

| Hace falta | Con 3 nodos vivos de 5 |
|---|---|
| un gateway que conteste | quedan 3, y no guardan nada propio |
| mayoría de meta | 3 de 5. Si cayó el líder, el nuevo tiene todo lo confirmado |
| una copia de cada contenido | había 3 en nodos distintos: queda al menos 1 |
| 3 nodos donde guardar copias nuevas | justo los 3 que quedan |
| alguien que repare y limpie | cada nodo vivo lo hace, y el responsable se elige entre los vivos |

El único papel especial es el de líder, y cambia solo. Lo que varía de una pareja
a otra es lo que nota el cliente:

| Caen a la vez | Qué nota el cliente |
|---|---|
| Dos gateways | prueba otro |
| Dos stores | nada; un `put` puede tardar más mientras busca suplentes |
| Dos meta, sin el líder | nada |
| El líder y otro componente cualquiera | además de lo anterior, la espera de la elección |
| Un gateway y un store, o un gateway y un meta | prueba otro |
| Reparación o limpieza, con lo que sea | nada: lo hace otro nodo |

Si en vez de caer se **congelan** o quedan **aislados** vale lo mismo, porque
nadie espera a un nodo sin plazo: solo cambia cuánto se tarda en descubrirlo.

El cliente no entra en las parejas porque no forma parte del servicio: si cae,
los demás no lo notan, y lo que dejó a medias lo recoge la limpieza.

**Red partida.** Si dos nodos quedan separados de los otros tres, el lado de
tres sigue. El lado de dos no tiene mayoría: no acepta cambios ni contesta
lecturas, aunque allí estuviera el líder. Por eso nunca hay dos versiones
distintas de los datos. Al unirse la red, los dos aislados siguen al líder y
tiran lo que tuvieran a medias, que nunca se confirmó a nadie.

**Cuánto se espera al cambiar de líder.** Solo lo paga la primera petición. Con
el líder congelado tardó 3,1 s, los 3 s que el gateway da a cada intento, y la
siguiente, 7 ms. La elección se ve en el log de cada réplica. Este es el de node1
al matar a node4, que era el líder:

```
"level":"WARN","msg":"raft: sin líder","node":"node1","term":7,"previous":"node4"
"level":"INFO","msg":"raft: nuevo líder","node":"node1","leader":"node5","term":7
```

### Un caso completo: subir un archivo con dos nodos muertos

Es la misma petición de la sección 4, `tagfs put nota.txt`, pero justo después de
matar a la vez node1 y node2. Elegimos esa pareja porque lo junta todo: node1 y
node2 son los dos primeros gateways de la lista del cliente, a node1 le toca una
de las tres copias y node2 es el líder de meta. Los datos son de una ejecución
real.

**Durante los fallos**

| Paso | Qué pasa | Qué cambia |
|---|---|---|
| 1. Cliente | node1 y node2 rechazan la conexión. Prueba node3, con el mismo `request_id` | nada |
| 2. Líder | node3, node4 y node5 dejan de recibir señales y eligen a otro. El gateway de node3 lo busca hasta encontrarlo | nuevo líder, con todo lo confirmado antes |
| 3. Aviso | el líder nuevo lo confirma con las tres réplicas vivas | aviso en 3 logs |
| 4. Bytes | a node3 y node5 les llegan sus copias. La de node1 falla y va al suplente, node4 | 3 copias: node3, node4 y node5 |
| 5. Ficha | confirmada otra vez por las tres | el archivo existe |

El cliente recibió su ID como siempre, solo que en 6,7 s en vez de 19 ms: la
diferencia es esperar a los nodos muertos y a la elección. Después, `query` y
`get` funcionaron con los dos nodos todavía caídos.

**Durante la recuperación** (`docker start node1 node2`)

| Tiempo | Qué pasa |
|---|---|
| menos de 1 s | el gateway de node1 ya enseña el archivo: se lo pregunta al líder. Mientras, las réplicas de node1 y node2 reciben lo que se perdieron |
| 6 s | la reparación copia los bytes a node1, que es donde les toca. Hay 4 copias |
| 17 s | la limpieza borra la de node4, que ahora sobra. Quedan node1, node3 y node5, como si nada hubiera fallado |

Nadie hizo nada a mano salvo encender los nodos. Lo dicen los logs de node3:

```
"msg":"copia reparada","hash":"08be0804...","node":"node1"
"msg":"copia sobrante borrada","hash":"08be0804...","node":"node4"
```

**Cómo se comprueba.** Se piden `list` y `get` por el gateway de un nodo que
estuvo muerto y se mira qué guarda cada store (`docker exec node1 ls
/data/store`). La prueba automática del líder y otro nodo muertos hace lo primero
con los cinco gateways.

### Con tres fallos

No hay mayoría, y meta deja de contestar: preferimos parar a dar datos viejos o
aceptar cambios que se podrían perder. La limpieza tampoco borra nada. En cuanto
vuelve un nodo hay mayoría otra vez y el sistema sigue solo.

Si se apagan **los cinco**, al encenderlos siguen todos los archivos: los bytes
y el log de Raft están en disco.

### Cómo se recupera un nodo

Basta con arrancarlo (`docker start`):

1. **Store:** conserva sus contenidos y borra los temporales a medias.
2. **Meta:** recupera su log, sigue al líder y recibe lo que se perdió.
3. **Reparación:** si le falta algún contenido que le toca, se lo copia. Mientras
   estaba caído, ya había puesto sus copias en otros nodos.
4. **Limpieza:** quita esas copias, que ahora sobran.

### Pruebas

Son 25 pruebas automáticas contra cinco contenedores reales, y pasan todas. Las
principales, en `tests/native/docker_cluster.py`:

| Qué comprueba | Prueba |
|---|---|
| Dos nodos muertos, uno el líder | `test_with_two_dead_nodes_and_one_the_meta_leader_everything_still_works` |
| Apagón de los cinco | `test_files_survive_when_every_node_is_killed_and_restarted` |
| Sin mayoría no se borra nada | `test_without_a_majority_of_metas_nothing_is_removed` |
| Nodo congelado | `test_with_a_frozen_node_new_files_still_get_three_copies` |
| Nodo aislado que vuelve | `test_an_isolated_node_that_comes_back_ends_with_three_copies` |
| Disco borrado | `test_a_node_whose_disk_was_wiped_gets_its_copies_back` |

En `native/internal/raft` hay además simulaciones con fallos al azar, que
prueban combinaciones que en Docker no se pueden provocar a mano.

### Limitaciones

- Un gateway congelado cuesta 40 s: una vez por sesión, o en cada orden suelta de
  `tagfs`. Dos congelados cuestan 80 s. Se evita quitándolos de
  `TAGFS_GATEWAYS`.
- Con dos nodos caídos no queda margen: si un tercero falla o va muy lento, los
  cambios esperan o se rechazan.
- El log de Raft crece sin límite; haría falta compactarlo con *snapshots*.
- Los nodos son fijos: añadir uno obliga a reiniciar todos con las listas nuevas.
- No hay cifrado ni autenticación entre los nodos.
- Si los tres nodos que tienen un contenido pierden el **disco** antes de que la
  reparación lo copie a otros, ese contenido se pierde.

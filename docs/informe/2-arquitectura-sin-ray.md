# 2. Arquitectura sin Ray

## 2.1 Nodos y procesos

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

### Canales de comunicación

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

### Cómo se encuentran: configuración estática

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

### Dónde está cada estado

| Estado | Dónde | Cuántas copias | Quién decide |
|---|---|---|---|
| Bytes de los contenidos | store, en disco (`/data/store`, volumen de Docker) | 3, en nodos distintos | el anillo de hashing consistente, el mismo en todos los gateways |
| Fichas, índice de etiquetas, avisos de put, resultados por `request_id` | meta, en memoria; se reconstruye con el log de Raft, en disco (`/data/raft`) | una por nodo, replicada con Raft | el líder de Raft |
| Usuarios y contraseñas | `users.json`, montado de solo lectura en los cinco nodos | 5 iguales | nadie: no cambia en ejecución |
| Gateway, reparación, limpieza | no tienen estado propio que haya que conservar | — | — |

El gateway no guarda nada. Por eso se puede reiniciar o perder sin
consecuencias, y por eso cualquier gateway sirve para cualquier petición.

## 2.2 Qué hacía Ray y quién lo hace ahora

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

## 2.3 Registro de decisiones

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

## 2.4 Por qué aguanta dos fallos a la vez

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

## 2.5 Las preguntas del diseño, una por una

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

## 2.6 Qué usamos que no hemos escrito

Todas las decisiones distribuidas las toma nuestro código: a qué nodo ir, cuándo
rendirse, quién es el líder, cuándo algo está confirmado y qué copiar o borrar.
De fuera usamos:

- la **biblioteca estándar de Go**, para HTTP, JSON, hashes y disco;
- **`golang.org/x/term`**, solo para leer la contraseña sin mostrarla;
- **Docker**, para ejecutar los nodos y darles nombre en la red. Cada nombre
  lleva siempre a un único nodo: Docker no elige réplicas, no redirige y no
  reinicia nada (`--restart no`).

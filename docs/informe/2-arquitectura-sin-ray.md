# 2. Arquitectura sin Ray

## 2.1 Nodos y procesos

El sistema son cinco nodos iguales. Cada nodo es un contenedor de Docker con
tres procesos, cada uno con su puerto:

| Proceso | Puerto | Qué hace |
|---|---|---|
| gateway | 8100 | Recibe las peticiones de los clientes, comprueba el usuario y coordina meta y los stores. En segundo plano repara las copias que faltan y borra las que sobran |
| store | 8101 | Guarda en el disco del nodo los bytes de los contenidos, cada uno en un archivo con su SHA-256 como nombre |
| meta | 8102 | Guarda las fichas de los archivos (dueño, nombre, etiquetas, hash del contenido y versión), el índice de etiquetas, los avisos de put y los resultados de cada `request_id` |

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
| gateway | meta | `/meta/intent`, `create`, `get`, las demás operaciones y `/meta/content-in-use` | 10 s |
| meta | meta de los demás nodos | mensajes de Raft (ver la ficha de meta) | — |

Toda llamada entre procesos tiene un plazo. En la Fase 1 lo daba
`ray.get(timeout=...)`; ahora lo pone cada cliente HTTP, y además cada
operación del gateway tiene un límite total de 30 s.

### Cómo se encuentran: configuración estática

No hay descubrimiento dinámico. Cada proceso recibe al arrancar, por variables
de entorno, dónde está todo lo demás:

- `STORES=node1=http://node1:8101,...,node5=http://node5:8101`: los cinco stores, con su nombre.
- `META_URL`: dónde está meta.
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
| Fichas, índice de etiquetas, avisos de put, resultados por `request_id` | meta | una por nodo, replicada con Raft | el líder de Raft |
| Usuarios y contraseñas | `users.json`, montado de solo lectura en los cinco nodos | 5 iguales | nadie: no cambia en ejecución |
| Gateway, reparación, limpieza | no tienen estado propio que haya que conservar | — | — |

El gateway no guarda nada. Por eso se puede reiniciar o perder sin
consecuencias, y por eso cualquier gateway sirve para cualquier petición.

> **Estado actual del código.** El paquete de Raft (`native/internal/raft`)
> existe, pero meta todavía no lo usa: hoy meta corre solo en node1, guarda
> todo en memoria y los demás nodos le preguntan por la red. Lo que dice este
> informe de meta es el diseño, y se cumple cuando Raft esté conectado.
> *(Actualizar con Kelen antes de entregar.)*

## 2.2 Qué hacía Ray y quién lo hace ahora

En el mapa de dependencias de la Fase 1 apuntamos qué nos daba Ray. Esta tabla
dice, fila por fila, quién lo asume ahora y cómo.

| Lo que daba Ray | Fase 1 | Ahora | Dónde está en el código |
|---|---|---|---|
| **Ejecución remota**: llamar a otro proceso, con plazo y con errores que se entiendan | `.remote()`, `ray.get(timeout)`. Ray envolvía las excepciones en `RayTaskError` | HTTP + JSON. Cada error del contrato viaja como `{"error": "FileNotFound", "message": ...}` con su código HTTP, y se reconstruye al otro lado. Si el otro proceso no contesta o contesta algo que no se entiende, el error es `ServiceUnavailable` o `StorageUnavailable` | `internal/httpjson/call.go`, `internal/api/errors.go` |
| **Varias llamadas a la vez y quedarse con la primera buena** | `ray.wait()` | Goroutines y un canal. Al guardar, las 3 copias salen a la vez. Al leer, se pregunta al primer nodo y, si en 2 s no contesta, también al siguiente, sin dejar de esperar al primero | `internal/gateway/replicas.go` |
| **Estado dentro de un worker, una llamada a la vez** | Actores: cada shard atendía de una en una | Los procesos con estado son store y meta, cada uno con su candado (`sync.Mutex`): en store, dos escrituras no se cruzan; en meta, cada cambio se aplica entero antes del siguiente | `internal/store/store.go`, `internal/meta/server.go` |
| **Durabilidad** | Nada: todo vivía en memoria | Store: archivo temporal, `fsync`, `rename` y `fsync` de la carpeta. Un contenido existe entero o no existe. Meta: el log de Raft | `internal/store/store.go` |
| **Llevar los bytes a N réplicas** | `ray.put()` una vez y un `ObjectRef` para cada réplica | Se envían los bytes en cada petición: tres copias viajan por la red. Lo aceptamos porque los archivos son pequeños (el límite es 96 MiB por petición) | `internal/gateway/replicas.go` |
| **Scheduling / placement**: dónde vive cada cosa | El scheduler de Ray colocaba los actores; el anillo elegía el almacén | El despliegue fija un proceso de cada tipo por nodo. El anillo elige los nodos de cada contenido: 100 puntos por nodo, SHA-256 del nombre, y de ahí el orden de preferencia de los cinco nodos para cada hash | `internal/ring/ring.go`, `native/deploy/README.md` |
| **Membresía** | El `RayCluster` repartía los handles; el GCS guardaba los nombres | Configuración estática (`STORES`, `META_URL`, `TAGFS_GATEWAYS`) y el DNS de la red de Docker. Vivo o muerto se decide en cada petición o en cada ronda | `native/deploy/node.sh` |
| **Reintentos** | `max_retries=0` en los clientes porque un `put` repetido creaba otro archivo | Cada operación que cambia algo lleva un `request_id` que crea el cliente. Meta recuerda el resultado de cada `request_id` de cada usuario: si llega otra vez, devuelve el resultado del primer intento sin volver a hacerlo. Así el cliente puede reintentar siempre en otro gateway | `internal/client/requestid.go`, `internal/meta/state.go` |
| **Reinicio de un proceso caído** | `max_restarts=-1` en el `TagShard` | No reiniciamos automáticamente (`--restart no`): un nodo caído se queda caído hasta que alguien lo arranca. Mientras, el resto sigue funcionando y la reparación repone sus copias en otros nodos. Al volver, el store conserva su disco | `native/deploy/node.sh` |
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
| Descubrimiento | runtime de Ray | estático, registro, gossip | estático por variables de entorno | Los nodos no cambian durante una ejecución. Añadir un nodo obliga a reiniciar todos con la nueva `STORES` |
| Dónde va cada contenido | anillo en cada cliente | tabla central, anillo | anillo de hashing consistente, igual en todos los gateways | Todos calculan lo mismo sin hablar entre ellos. No hay tabla que replicar |
| Copias de un contenido | se aceptaba con 1 | 1, mayoría, todas | 3 confirmadas antes de contestar | Con 3 copias, dos nodos caídos dejan al menos una. El put tarda lo que tarde la copia más lenta |
| Estado de meta | actor en memoria | disco local, primario/respaldo, log replicado | log replicado con Raft en los 5 nodos | Con mayoría de 3, aguanta dos fallos sin perder ni inventar cambios. Una partición minoritaria no puede escribir |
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
- **Meta:** Raft necesita mayoría, 3 de 5. Con dos caídos quedan 3.
- **Usuarios:** cada nodo tiene su copia del archivo.

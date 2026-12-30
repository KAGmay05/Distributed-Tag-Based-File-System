# 4. Operación de extremo a extremo: subir un archivo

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

## Paso 1. El cliente prepara la petición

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

## Paso 2. El gateway deja pasar la petición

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

## Paso 3. El aviso a meta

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

## Paso 4. Las tres copias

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

## Paso 5. La ficha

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

## Paso 6. La respuesta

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

## Después: leerlo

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

## Si se pierde la respuesta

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

## Si un nodo está congelado durante el put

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

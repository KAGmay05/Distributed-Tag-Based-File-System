# Despliegue a mano del cluster con docker run

Esta guía levanta los 5 nodos del sistema sin docker compose, uno por uno, y
después prueba a mano lo que tiene que aguantar: nodos caídos, congelados y
aislados, la reparación de copias y la limpieza de lo que sobra.

Todos los comandos son de PowerShell y se ejecutan desde la raíz del repositorio,
en la misma terminal de principio a fin (algunos pasos definen variables que
usan los siguientes).

## Qué vamos a montar

Cada nodo es un contenedor con tres programas:

| Programa | Puerto dentro del contenedor | Qué hace |
|---|---|---|
| gateway | 8100 | recibe las peticiones de los clientes; repara y limpia cada cierto tiempo |
| store | 8101 | guarda los bytes de los archivos en `/data/store`, con su hash como nombre |
| meta | 8102 | guarda las fichas (nombre, etiquetas, versión). Hay una réplica en cada nodo y se ponen de acuerdo con Raft; el log va en `/data/raft` |

Una de las cinco réplicas de meta es el **líder**, que es quien atiende. Si cae,
las demás eligen otro en unos segundos. Hacen falta 3 réplicas encendidas (la
mayoría de 5), así que el sistema aguanta **dos nodos caídos**, sean los que
sean.

Los cinco contenedores van en una red propia, `tagfs`, donde se encuentran por
su nombre (`node1`, `node2`...). Desde Windows solo se publica el gateway de
cada uno:

| Nodo | Desde Windows | Dentro de la red |
|---|---|---|
| node1 | `localhost:8110` | `node1:8100` |
| node2 | `localhost:8120` | `node2:8100` |
| node3 | `localhost:8130` | `node3:8100` |
| node4 | `localhost:8140` | `node4:8100` |
| node5 | `localhost:8150` | `node5:8100` |

Hay dos imágenes, una por tipo de programa:

- `tagfs-node` (`native/Dockerfile`): gateway, store y meta, y el script
  `deploy/node.sh` que los arranca según las variables de entorno.
- `tagfs-client` (`native/Dockerfile.client`): solo el cliente `tagfs`.

## 1. Construir las imágenes

Con Docker Desktop abierto ("Engine running"):

```powershell
docker build -t tagfs-node native
docker build -t tagfs-client -f native/Dockerfile.client native
docker images
```

```
REPOSITORY     TAG       IMAGE ID       CREATED          SIZE
tagfs-client   latest    ...            ...              18MB
tagfs-node     latest    ...            ...              39.1MB
```

La primera vez tarda un par de minutos porque descarga la imagen de Go.

## 2. Crear la red

```powershell
docker network create tagfs
```

Sin compose nadie crea la red por nosotros. Si los contenedores no comparten
una red creada así, no pueden encontrarse por nombre.

## 3. Crear los volúmenes

Un volumen por nodo, para que lo guardado en `/data` sobreviva aunque el
contenedor se pare o se borre:

```powershell
docker volume create node1-data
docker volume create node2-data
docker volume create node3-data
docker volume create node4-data
docker volume create node5-data
```

## 4. Variables que usan los nodos

```powershell
$users  = "$PWD\tests\native\users.json"
$stores = "node1=http://node1:8101,node2=http://node2:8101,node3=http://node3:8101,node4=http://node4:8101,node5=http://node5:8101"
$metas  = "node1=http://node1:8102,node2=http://node2:8102,node3=http://node3:8102,node4=http://node4:8102,node5=http://node5:8102"
```

- `$users` es el archivo con los usuarios de prueba (`test01` a `test40`, todos
  con contraseña `test`). Se monta en cada nodo en `/etc/tagfs/users.json`.
- `$stores` es la lista de todos los stores: cada gateway la necesita para saber
  dónde puede guardar copias.
- `$metas` es la lista de todas las réplicas de meta. Cada réplica la necesita
  para hablar con las demás, y cada gateway, para encontrar al líder.

## 5. Encender node1

Los cinco nodos son iguales y se pueden encender en cualquier orden. Empezamos
por node1. Hasta que haya 3 encendidos no hay mayoría de réplicas de meta, y
todavía no se pueden crear ni buscar archivos.

```powershell
docker run -d --name node1 --hostname node1 --network tagfs `
  -p 8110:8100 `
  -v node1-data:/data `
  -v "${users}:/etc/tagfs/users.json:ro" `
  -e NODE_NAME=node1 `
  -e STORES=$stores -e RUN_META=1 -e META_PEERS=$metas `
  -e COPIES=3 -e REPAIR_EVERY=10s -e CLEANUP_EVERY=15s -e ORPHAN_GRACE=30s `
  --restart no --stop-timeout 10 `
  tagfs-node
```

Qué hace cada opción:

| Opción | Para qué |
|---|---|
| `--name node1` | el nombre con el que lo manejamos (`docker kill node1`...) y con el que lo encuentran los demás en la red |
| `--hostname node1` | el nombre que el nodo ve como propio |
| `--network tagfs` | lo conecta a la red del paso 2 |
| `-p 8110:8100` | el puerto 8110 de Windows lleva al gateway del contenedor |
| `-v node1-data:/data` | sus datos van al volumen del paso 3 |
| `-v "${users}:..."` | el archivo de usuarios, de solo lectura (`:ro`) |
| `NODE_NAME` | cómo se llama este nodo dentro de `STORES` |
| `RUN_META=1` | arranca también una réplica de meta |
| `META_PEERS` | las cinco réplicas de meta, esta incluida |
| `COPIES=3` | cuántas copias de cada contenido |
| `REPAIR_EVERY=10s` | cada cuánto busca copias que falten |
| `CLEANUP_EVERY=15s` | cada cuánto busca copias que sobren |
| `ORPHAN_GRACE=30s` | cuánto espera antes de borrar un contenido que nadie usa |
| `--restart no` | si lo matamos, que se quede muerto: queremos ver el fallo |
| `--stop-timeout 10` | `docker stop` le da 10 s para cerrar antes de matarlo |

Los tiempos son cortos a propósito, para no esperar minutos en cada prueba.

Comprobamos que arrancó:

```powershell
docker logs node1
```

```
nodo node1 arrancando (meta aquí: 1, meta en: http://node1:8102,http://node2:8102,...)
{"level":"INFO","msg":"meta escuchando","process":"meta","addr":":8102","id":"node1","replicas":5,"data":"/data/raft"}
{"level":"INFO","msg":"store escuchando","process":"store","addr":":8101","data":"/data/store"}
{"level":"INFO","msg":"limpieza activada","process":"gateway","node":"node1","every":"15s","orphan_grace":"30s"}
{"level":"INFO","msg":"reparación activada","process":"gateway","node":"node1","every":"10s"}
{"level":"INFO","msg":"gateway escuchando","process":"gateway","addr":":8100","meta":"http://node1:8102,http://node2:8102,...",...,"copies":3}
```

(Quitamos el campo `time` de cada línea para que se lea mejor.)

Mientras falten nodos por encender salen también avisos como `raft: los mensajes
no llegan a un compañero`. Es normal: node1 intenta hablar con réplicas que aún
no existen. Cuando arrancan sale `los mensajes vuelven a llegar`.

## 6. Encender node2 a node5

Igual que node1, cada uno con su nombre, su puerto y su volumen:

```powershell
docker run -d --name node2 --hostname node2 --network tagfs `
  -p 8120:8100 `
  -v node2-data:/data `
  -v "${users}:/etc/tagfs/users.json:ro" `
  -e NODE_NAME=node2 `
  -e STORES=$stores -e RUN_META=1 -e META_PEERS=$metas `
  -e COPIES=3 -e REPAIR_EVERY=10s -e CLEANUP_EVERY=15s -e ORPHAN_GRACE=30s `
  --restart no --stop-timeout 10 `
  tagfs-node
```

```powershell
docker run -d --name node3 --hostname node3 --network tagfs `
  -p 8130:8100 `
  -v node3-data:/data `
  -v "${users}:/etc/tagfs/users.json:ro" `
  -e NODE_NAME=node3 `
  -e STORES=$stores -e RUN_META=1 -e META_PEERS=$metas `
  -e COPIES=3 -e REPAIR_EVERY=10s -e CLEANUP_EVERY=15s -e ORPHAN_GRACE=30s `
  --restart no --stop-timeout 10 `
  tagfs-node
```

```powershell
docker run -d --name node4 --hostname node4 --network tagfs `
  -p 8140:8100 `
  -v node4-data:/data `
  -v "${users}:/etc/tagfs/users.json:ro" `
  -e NODE_NAME=node4 `
  -e STORES=$stores -e RUN_META=1 -e META_PEERS=$metas `
  -e COPIES=3 -e REPAIR_EVERY=10s -e CLEANUP_EVERY=15s -e ORPHAN_GRACE=30s `
  --restart no --stop-timeout 10 `
  tagfs-node
```

```powershell
docker run -d --name node5 --hostname node5 --network tagfs `
  -p 8150:8100 `
  -v node5-data:/data `
  -v "${users}:/etc/tagfs/users.json:ro" `
  -e NODE_NAME=node5 `
  -e STORES=$stores -e RUN_META=1 -e META_PEERS=$metas `
  -e COPIES=3 -e REPAIR_EVERY=10s -e CLEANUP_EVERY=15s -e ORPHAN_GRACE=30s `
  --restart no --stop-timeout 10 `
  tagfs-node
```

## 7. Comprobar que está todo arriba

```powershell
docker ps
```

Tienen que salir los cinco, con `Up` en la columna `STATUS`:

```
CONTAINER ID   IMAGE        ...   STATUS         PORTS                                   NAMES
091d08a3feb9   tagfs-node   ...   Up 3 seconds   8101-8102/tcp, 0.0.0.0:8150->8100/tcp   node5
f944c1f639e4   tagfs-node   ...   Up 4 seconds   8101-8102/tcp, 0.0.0.0:8140->8100/tcp   node4
180da8f873cf   tagfs-node   ...   Up 5 seconds   8101-8102/tcp, 0.0.0.0:8130->8100/tcp   node3
d8e3cf6e982e   tagfs-node   ...   Up 6 seconds   8101-8102/tcp, 0.0.0.0:8120->8100/tcp   node2
e5cda0bf3bfb   tagfs-node   ...   Up 8 seconds   8101-8102/tcp, 0.0.0.0:8110->8100/tcp   node1
```

Y que los cinco están en la red:

```powershell
docker network inspect tagfs | findstr Name
```

```
        "Name": "tagfs",
                "Name": "node5",
                "Name": "node2",
                "Name": "node1",
                "Name": "node4",
                "Name": "node3",
```

La primera línea es el nombre de la red; las demás, los contenedores que
están dentro.

## 8. Usar el sistema

### Desde Windows

Compilamos el cliente una vez (hace falta Go) y le ponemos un nombre corto,
`tagfs`, para no escribir la ruta entera cada vez:

```powershell
cd native; go build -o tagfs.exe ./cmd/tagfs; cd ..
Set-Alias tagfs "$PWD\native\tagfs.exe"
```

Por defecto `tagfs` busca un gateway en `localhost:8100`, que aquí no existe.
Le decimos cuáles son los nuestros, y con qué usuario entramos:

```powershell
$env:TAGFS_GATEWAYS = "localhost:8110,localhost:8120,localhost:8130,localhost:8140,localhost:8150"
$env:TAGFS_USER = "test01"
$env:TAGFS_PASSWORD = "test"
tagfs check
```

```
usuario y contraseña correctos: test01
```

Si un gateway no contesta, `tagfs` prueba el siguiente de la lista.

El alias y las variables duran lo que dure la terminal: si se abre otra, hay
que volver a escribirlos.

### Desde un contenedor dentro de la red

Aquí no se usan los puertos de Windows sino los nombres de la red:

```powershell
docker run --rm --network tagfs `
  -e TAGFS_GATEWAYS=node1:8100,node2:8100,node3:8100,node4:8100,node5:8100 `
  -e TAGFS_USER=test01 -e TAGFS_PASSWORD=test `
  tagfs-client check
```

```
usuario y contraseña correctos: test01
```

`--rm` borra el contenedor del cliente cuando termina.

## 9. Mirar por dentro

Qué guarda el store de un nodo:

```powershell
docker exec node1 ls /data/store
```

Sale un nombre largo por cada contenido guardado: es el SHA-256 de sus bytes.
No hace falta calcularlo: en las pruebas decimos qué nombre tiene que salir.
Para mirar los cinco nodos se escribe cinco veces, cambiando el número.

Buscar algo en los logs de un nodo:

```powershell
docker logs node1 2>&1 | Select-String reparada
```

Los programas escriben sus logs por la salida de error, por eso el `2>&1`.

## 10. Provocar fallos y deshacerlos

| Fallo | Comando | Cómo se deshace | Qué se ve en `docker ps -a` |
|---|---|---|---|
| Caída (como si se fuera la luz) | `docker kill node3` | `docker start node3` | `Exited (137)` |
| Apagado ordenado | `docker stop node3` | `docker start node3` | `Exited (0)` |
| Congelado (encendido, pero no contesta) | `docker pause node2` | `docker unpause node2` | `Up ... (Paused)` |
| Aislado (sin red) | `docker network disconnect tagfs node4` | `docker network connect tagfs node4` | `Up` (no se nota: hay que mirar la red, paso 7) |

Un nodo congelado no se arranca con `start`:

```
Error response from daemon: cannot start a paused container, try unpause instead
```

## 11. Pruebas a mano

Empiezan con el cluster recién levantado y el paso 8 hecho (alias y
variables). Cada prueba deja el cluster como estaba, salvo donde se dice.

Los **IDs de los archivos** salen distintos cada vez (son al azar). Para no
copiarlos a mano, los guardamos en una variable al subir el archivo:
`$nota = tagfs put ...`, y después usamos `$nota`.

Los **nombres de los contenidos** en los stores, en cambio, salen siempre
iguales, porque son el hash del texto: si escribimos el mismo texto, sale el
mismo nombre, y va a los mismos nodos.

### Prueba 1. Todos los gateways ven lo mismo

```powershell
Set-Content nota.txt "hola desde la prueba 1" -NoNewline
$nota = tagfs put nota.txt -tags clase,distribuidos
$nota
tagfs list
tagfs -gateways localhost:8150 list
tagfs query clase
```

```
ba367daac5a637704588ae65821d82b1
ID                                NOMBRE    ETIQUETAS           VERSIÓN
ba367daac5a637704588ae65821d82b1  nota.txt  clase,distribuidos  1
```

`$nota` muestra el ID que se guardó. Los tres `list` y `query` muestran el
mismo archivo: da igual a qué gateway preguntemos (`-gateways localhost:8150`
obliga a preguntar al de node5), porque todos los gateways buscan al líder de
meta y le preguntan a él.

### Prueba 2. Cada contenido tiene tres copias

```powershell
docker exec node1 ls /data/store
docker exec node2 ls /data/store
docker exec node3 ls /data/store
docker exec node4 ls /data/store
docker exec node5 ls /data/store
```

El contenido de `nota.txt` se llama
`08be08049c2d3ddb63073223b545d96b2058bbd8e6b249ba639fa0a387aac084` (lo
abreviamos `08be0804...`). Tiene que salir en **node1, node3 y node5**, y en
node2 y node4 nada:

```
08be08049c2d3ddb63073223b545d96b2058bbd8e6b249ba639fa0a387aac084     ← node1
                                                                     ← node2 (vacío)
08be08049c2d3ddb63073223b545d96b2058bbd8e6b249ba639fa0a387aac084     ← node3
                                                                     ← node4 (vacío)
08be08049c2d3ddb63073223b545d96b2058bbd8e6b249ba639fa0a387aac084     ← node5
```

### Prueba 3. Con un nodo muerto se sigue leyendo y la copia se repone

Matamos node3, uno de los que tienen la copia. (Vale cualquier nodo, también el
del líder de meta: la prueba 11 lo comprueba con dos a la vez.)

```powershell
docker kill node3
docker ps -a
tagfs get $nota -o copia.txt
Get-Content copia.txt
```

`docker ps -a` muestra node3 como `Exited (137)`, y el archivo se lee igual:

```
guardado en copia.txt (22 bytes, versión 1, etiquetas: clase,distribuidos)
hola desde la prueba 1
```

Esperamos unos 25 s y miramos node4, que antes estaba vacío:

```powershell
docker exec node4 ls /data/store
```

```
08be08049c2d3ddb63073223b545d96b2058bbd8e6b249ba639fa0a387aac084
```

Vuelve a haber tres copias vivas (node1, node4 y node5): la reparación puso
una en node4. Lo dice el log de node1, que es quien hizo la copia:

```powershell
docker logs node1 2>&1 | Select-String reparada
```

```
{"time":"...","level":"INFO","msg":"copia reparada","process":"gateway","hash":"08be0804...","node":"node4"}
```

No encendemos node3 todavía: lo usa la prueba 4.

### Prueba 4. El nodo que vuelve conserva sus datos y la copia extra se quita

```powershell
docker start node3
docker exec node3 ls /data/store
docker exec node4 ls /data/store
```

Justo al volver hay cuatro copias: node3 conserva la suya (está en su volumen)
y node4 tiene la que hizo la reparación. Los dos muestran `08be0804...`.

Esperamos un minuto y miramos node4 otra vez:

```powershell
docker exec node4 ls /data/store
```

Ya no sale nada: la limpieza quitó la que sobraba. node3 vuelve a ser uno de
los tres que le tocan, así que la de más era la de node4. Lo dice el log de
node3:

```powershell
docker logs node3 2>&1 | Select-String sobrante
```

```
{"time":"...","level":"INFO","msg":"copia sobrante borrada","process":"gateway","hash":"08be0804...","node":"node4"}
```

### Prueba 5. Un gateway congelado se salta, pero tarda

```powershell
docker pause node2
tagfs -gateways localhost:8120,localhost:8130 list
docker unpause node2
```

El `list` pregunta primero al gateway de node2 (`8120`), que está congelado, y
después al de node3 (`8130`). El archivo sale, pero **tarda unos 40
segundos** (a nosotros, 41): un nodo congelado acepta la conexión y no
contesta, así que `tagfs` espera su límite antes de pasar al siguiente.

### Prueba 6. Un gateway aislado se salta enseguida

```powershell
docker network disconnect tagfs node4
docker network inspect tagfs | findstr Name
tagfs -gateways localhost:8140,localhost:8150 list
tagfs -gateways localhost:8140 list
docker network connect tagfs node4
```

- En la red ya no sale node4.
- El primer `list` (node4 y luego node5) sale **al instante**: el puerto de
  node4 corta la conexión, y `tagfs` pasa enseguida al siguiente. A diferencia
  de la prueba 5, el fallo se nota en el momento.
- El segundo, solo con node4, falla:

```
El sistema no está disponible ahora: ningún gateway dio una respuesta definitiva; el último:
ServiceUnavailable: http://localhost:8140/files/list no respondió: Post "http://localhost:8140/files/list": EOF
```

### Prueba 7. Un disco borrado recupera sus copias

Vaciamos el store de node3, como si su disco se hubiera estropeado. El nodo
sigue encendido:

```powershell
docker exec node3 sh -c "rm /data/store/*"
docker exec node3 ls /data/store
```

Sale vacío. Esperamos unos 25 s y volvemos a mirar:

```powershell
docker exec node3 ls /data/store
```

```
08be08049c2d3ddb63073223b545d96b2058bbd8e6b249ba639fa0a387aac084
```

### Prueba 8. Un contenido compartido no se borra mientras alguien lo use

Si dos usuarios suben los mismos bytes, el store los guarda una sola vez.
Subimos el mismo archivo con test01 y con test02, y test01 borra el suyo:

```powershell
Set-Content apuntes.txt "apuntes compartidos" -NoNewline
$env:TAGFS_USER = "test01"
$apuntes1 = tagfs put apuntes.txt
$env:TAGFS_USER = "test02"
$apuntes2 = tagfs put apuntes.txt
$env:TAGFS_USER = "test01"
tagfs delete $apuntes1
```

```
dddc0d639f7733cc0be4a89771161416 eliminado (versión 2)
```

El contenido de `apuntes.txt` se llama `cd7daafc71ec672ffbfbc239fae871fb56335cf7a42d21c1d5d2a3cd3bdba57c`
(`cd7daafc...`) y va a **node1, node3 y node4**. Esperamos un minuto y medio
(más que el margen de la limpieza) y miramos:

```powershell
docker exec node1 ls /data/store
docker exec node3 ls /data/store
docker exec node4 ls /data/store
```

Los tres siguen teniendo `cd7daafc...` (node1 y node3 tienen también
`08be0804...`, el de `nota.txt`). Y test02 lo lee:

```powershell
$env:TAGFS_USER = "test02"
tagfs get $apuntes2 -o leido.txt
Get-Content leido.txt
```

```
guardado en leido.txt (19 bytes, versión 1, etiquetas: )
apuntes compartidos
```

### Prueba 9. Un archivo borrado pierde sus bytes en todos los nodos

Ahora borramos el de la prueba 1:

```powershell
$env:TAGFS_USER = "test01"
tagfs delete $nota
tagfs list
```

```
ba367daac5a637704588ae65821d82b1 eliminado (versión 2)
no tienes archivos
```

Los bytes no desaparecen en el momento: la limpieza espera 30 s
(`ORPHAN_GRACE`) por si fuera un put que aún no ha terminado. Esperamos unos
dos minutos y miramos los cinco:

```powershell
docker exec node1 ls /data/store
docker exec node2 ls /data/store
docker exec node3 ls /data/store
docker exec node4 ls /data/store
docker exec node5 ls /data/store
```

`08be0804...` ya no está en ninguno. Solo queda `cd7daafc...` en node1, node3
y node4: el contenido compartido de la prueba 8, que test02 todavía usa.

(Puede pasar que `08be0804...` desaparezca y vuelva a salir un momento: si en
una ronda algún nodo tarda en contestar, la reparación puede copiarlo otra vez
antes de que la limpieza termine. En la siguiente ronda se borra. A nosotros
nos pasó una vez y a los dos minutos ya no estaba.)

### Prueba 10. Sin mayoría de meta no se borra nada

test02 borra su archivo y congelamos tres nodos. Quedan node3 y node4, que
tienen el contenido, pero dos réplicas de meta de cinco no son mayoría:

```powershell
$env:TAGFS_USER = "test02"
tagfs delete $apuntes2
docker pause node1 node2 node5
tagfs -gateways localhost:8130,localhost:8140 list
```

El `list` tarda un poco y falla con `El sistema no está disponible ahora`. Es a
propósito: sin mayoría, el meta no puede saber si lo que tiene está al día, y
prefiere no contestar a dar datos viejos.

Esperamos algo más de un minuto. El contenido sigue ahí, porque los gateways no
pueden preguntar al meta qué está en uso y no se atreven a borrar:

```powershell
docker exec node3 ls /data/store
docker exec node4 ls /data/store
docker logs node3 2>&1 | Select-String "no se borra nada"
```

node3 y node4 siguen con `cd7daafc...`, y el log dice:

```
{"time":"...","level":"WARN","msg":"limpieza: no se borra nada en esta ronda","process":"gateway","error":"el meta no dijo qué contenidos están en uso: ..."}
```

Descongelamos los tres:

```powershell
docker unpause node1 node2 node5
```

Esperamos un minuto y medio y miramos los cinco stores (como en la prueba 9):
ya están todos vacíos.

### Prueba 11. Con dos nodos muertos todo sigue funcionando

```powershell
$env:TAGFS_USER = "test01"
Set-Content raft.txt "hola desde la prueba 11" -NoNewline
$raft = tagfs put raft.txt -tags antes
docker kill node1 node2
tagfs query antes
tagfs get $raft -o copia.txt
$raft2 = tagfs put raft.txt -tags despues
tagfs list
```

Todo contesta igual que con los cinco. Si uno de los dos era el líder de meta,
la primera orden puede tardar unos segundos más, mientras las otras tres
réplicas eligen otro. El `list` enseña los dos archivos.

Encendemos los dos y preguntamos al gateway de node1:

```powershell
docker start node1 node2
tagfs -gateways localhost:8110 list
```

Salen los dos archivos, también el que se subió mientras node1 estaba muerto.

### Prueba 12. Las fichas sobreviven a un apagón de los cinco nodos

```powershell
docker kill node1 node2 node3 node4 node5
docker start node1 node2 node3 node4 node5
tagfs list
```

Siguen los dos archivos de la prueba 11: las fichas están en el log de Raft de
cada nodo, dentro de su volumen. Si se escribe `list` demasiado pronto y dice
que el sistema no está disponible, se repite a los pocos segundos.

Limpiamos:

```powershell
tagfs delete $raft
tagfs delete $raft2
```

### Lo que solo cubren las pruebas automáticas

Hay casos que a mano son muy difíciles de provocar en el momento justo. Los
cubren `tests/native/test_docker_manual.py` y `test_docker_auto.py`:

- subir y borrar archivos sin parar durante más de un minuto, para ver que
  ningún archivo vivo pierde sus bytes;
- un put a medias (con aviso en el meta pero sin ficha) no se borra, y uno
  abandonado sí;
- una copia de más no se borra mientras una de las buenas esté dañada;
- un huérfano que no se puede leer no se borra;
- un borrado que falla se reintenta;
- si el meta pierde el disco en los cinco nodos y vuelve vacío, la limpieza no
  lo borra todo.

## 12. Apagar y borrar todo

```powershell
docker rm -f node1 node2 node3 node4 node5
docker volume rm node1-data node2-data node3-data node4-data node5-data
docker network rm tagfs
```

`rm -f` para y borra el contenedor de una vez. Los volúmenes se borran aparte
porque Docker no los toca al borrar el contenedor; si no los borramos, el
próximo cluster arranca con los datos de este.

Para comprobar que no queda nada:

```powershell
docker ps -a
docker volume ls
docker network ls
```

## Problemas típicos

| Lo que pasa | Por qué | Solución |
|---|---|---|
| `docker: error during connect ... dockerDesktopLinuxEngine` | Docker Desktop está cerrado | abrirlo y esperar a "Engine running" |
| `Conflict. The container name "/node1" is already in use` | quedó un cluster de antes | paso 12 |
| `network with name tagfs already exists` | quedó la red de antes | `docker network rm tagfs` |
| `Bind for 0.0.0.0:8110 failed: port is already allocated` | otro contenedor o programa usa ese puerto | `docker ps -a` y borrar el que lo tenga |
| `Ports are not available: ... listen tcp4 0.0.0.0:8120: bind: An attempt was made to access a socket in a way forbidden by its access permissions`, y los nodos se quedan en `Created` | Windows reservó un rango de puertos que incluye los nuestros. Lo cambia al reiniciar, así que un día funciona y otro no. Se ve con `netsh int ipv4 show excludedportrange protocol=tcp` (por ejemplo, `8081 8180`) | en una PowerShell **como administrador**: `net stop winnat; net start winnat`. Después, paso 12 y empezar de nuevo |
| `El sistema no está disponible ahora` con los gateways encendidos | no hay 3 réplicas de meta en marcha, o acaban de arrancar y aún eligen líder | `docker ps -a`, encender los que falten y repetir a los pocos segundos |
| un nodo se apaga al arrancar y su log dice `la opción -peers no es válida` o `no está en la lista de réplicas` | `$metas` está mal escrita | paso 4 y volver a crear el nodo |
| `tagfs` dice que no hay gateway en `localhost:8100` | falta `TAGFS_GATEWAYS` | paso 8 |
| `cannot start a paused container` | se usó `start` en un nodo congelado | `docker unpause` |
| `invalid spec: :/etc/tagfs/users.json:ro: empty section between colons` | `$users` no está definida en esta terminal (se abrió otra, o se saltó el paso 4) | paso 4, desde la raíz del repositorio |
| el cluster arranca con archivos de otra vez | no se borraron los volúmenes | paso 12 completo |

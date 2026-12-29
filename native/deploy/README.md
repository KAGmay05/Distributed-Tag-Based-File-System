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
| meta | 8102 | guarda las fichas (nombre, etiquetas, versión). **Solo en node1** |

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
```

- `$users` es el archivo con los usuarios de prueba (`test01` a `test40`, todos
  con contraseña `test`). Se monta en cada nodo en `/etc/tagfs/users.json`.
- `$stores` es la lista de todos los stores: cada gateway la necesita para saber
  dónde puede guardar copias.

## 5. Encender node1

node1 va primero porque es el único con meta (`RUN_META=1`). Los demás le
preguntan a él.

```powershell
docker run -d --name node1 --hostname node1 --network tagfs `
  -p 8110:8100 `
  -v node1-data:/data `
  -v "${users}:/etc/tagfs/users.json:ro" `
  -e NODE_NAME=node1 -e RUN_META=1 `
  -e STORES=$stores -e META_URL=http://node1:8102 `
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
| `RUN_META=1` | arranca también el meta |
| `META_URL` | dónde está el meta |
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
nodo node1 arrancando (meta aquí: 1, meta en: http://node1:8102)
{"level":"INFO","msg":"meta escuchando","process":"meta","addr":":8102"}
{"level":"INFO","msg":"store escuchando","process":"store","addr":":8101","data":"/data/store"}
{"level":"INFO","msg":"limpieza activada","process":"gateway","node":"node1","every":"15s","orphan_grace":"30s"}
{"level":"INFO","msg":"reparación activada","process":"gateway","node":"node1","every":"10s"}
{"level":"INFO","msg":"gateway escuchando","process":"gateway","addr":":8100","meta":"http://node1:8102",...,"copies":3}
```

(Quitamos el campo `time` de cada línea para que se lea mejor.)

## 6. Encender node2 a node5

Igual que node1, pero sin `RUN_META` y cada uno con su nombre, su puerto y su
volumen:

```powershell
docker run -d --name node2 --hostname node2 --network tagfs `
  -p 8120:8100 `
  -v node2-data:/data `
  -v "${users}:/etc/tagfs/users.json:ro" `
  -e NODE_NAME=node2 `
  -e STORES=$stores -e META_URL=http://node1:8102 `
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
  -e STORES=$stores -e META_URL=http://node1:8102 `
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
  -e STORES=$stores -e META_URL=http://node1:8102 `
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
  -e STORES=$stores -e META_URL=http://node1:8102 `
  -e COPIES=3 -e REPAIR_EVERY=10s -e CLEANUP_EVERY=15s -e ORPHAN_GRACE=30s `
  --restart no --stop-timeout 10 `
  tagfs-node
```

## 7. Comprobar que está todo arriba

```powershell
docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
```

```
NAMES     STATUS          PORTS
node5     Up 3 seconds    8101-8102/tcp, 0.0.0.0:8150->8100/tcp
node4     Up 4 seconds    8101-8102/tcp, 0.0.0.0:8140->8100/tcp
node3     Up 5 seconds    8101-8102/tcp, 0.0.0.0:8130->8100/tcp
node2     Up 5 seconds    8101-8102/tcp, 0.0.0.0:8120->8100/tcp
node1     Up 15 seconds   8101-8102/tcp, 0.0.0.0:8110->8100/tcp
```

Y que los cinco están en la red:

```powershell
docker network inspect tagfs -f "{{range .Containers}}{{.Name}} {{end}}"
```

```
node3 node1 node5 node4 node2
```

## 8. Usar el sistema

### Desde Windows

Compilamos el cliente una vez (hace falta Go):

```powershell
cd native; go build -o tagfs.exe ./cmd/tagfs; cd ..
```

Por defecto `tagfs` busca un gateway en `localhost:8100`, que aquí no existe.
Le decimos cuáles son los nuestros, y con qué usuario entramos:

```powershell
$env:TAGFS_GATEWAYS = "localhost:8110,localhost:8120,localhost:8130,localhost:8140,localhost:8150"
$env:TAGFS_USER     = "test01"
$env:TAGFS_PASSWORD = "test"
$tagfs = "$PWD\native\tagfs.exe"

& $tagfs check
```

```
usuario y contraseña correctos: test01
```

Si un gateway no contesta, `tagfs` prueba el siguiente de la lista.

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

Dónde está guardado un contenido. El store usa como nombre el SHA-256 de los
bytes, así que primero lo calculamos y luego miramos cada store:

```powershell
(Get-FileHash nota.txt -Algorithm SHA256).Hash.ToLower()
foreach ($n in 1..5) { "node${n}: " + (docker exec node$n ls /data/store) }
```

(`"node${n}:"` va con llaves: con `"node$n:"` PowerShell da error.)

Los logs de un nodo, filtrando lo que interesa:

```powershell
docker logs node1 2>&1 | Select-String "reparada"
```

Los programas escriben sus logs por la salida de error, por eso el `2>&1`.

## 10. Provocar fallos y deshacerlos

| Fallo | Comando | Cómo se deshace | Qué se ve en `docker ps -a` |
|---|---|---|---|
| Caída (como si se fuera la luz) | `docker kill node3` | `docker start node3` | `Exited (137)` |
| Apagado ordenado | `docker stop node3` | `docker start node3` | `Exited (0)` |
| Congelado (encendido, pero no contesta) | `docker pause node2` | `docker unpause node2` | `Up ... (Paused)` |
| Aislado (sin red) | `docker network disconnect tagfs node4` | `docker network connect tagfs node4` | `Up` (no se nota: hay que mirar la red) |

Un nodo congelado no se arranca con `start`:

```
Error response from daemon: cannot start a paused container, try unpause instead
```

Para saber si un nodo está aislado, miramos quién está en la red (paso 7).

## 11. Pruebas a mano

Empiezan con el cluster recién levantado y las variables del paso 8 puestas.
Cada prueba deja el cluster como estaba, salvo donde se dice.

Los IDs y los hashes que salen aquí son los nuestros: a cada uno le saldrán
otros.

### Prueba 1. Todos los gateways ven lo mismo

```powershell
"hola desde la prueba 1" | Out-File -Encoding ascii -NoNewline nota.txt
& $tagfs put nota.txt -tags clase,distribuidos
& $tagfs -gateways localhost:8110 list
& $tagfs -gateways localhost:8150 list
& $tagfs query "clase"
```

```
b09b26855cb8d34d9b76f6fa6d8c0455
ID                                NOMBRE    ETIQUETAS           VERSIÓN
b09b26855cb8d34d9b76f6fa6d8c0455  nota.txt  clase,distribuidos  1
```

Da igual a qué gateway preguntemos: la ficha está en el meta y todos lo usan.
Apuntamos el ID para las siguientes pruebas.

### Prueba 2. Cada contenido tiene tres copias

```powershell
(Get-FileHash nota.txt -Algorithm SHA256).Hash.ToLower()
foreach ($n in 1..5) { "node${n}: " + (docker exec node$n ls /data/store) }
```

```
08be08049c2d3ddb63073223b545d96b2058bbd8e6b249ba639fa0a387aac084
node1: 08be08049c2d3ddb63073223b545d96b2058bbd8e6b249ba639fa0a387aac084
node2:
node3: 08be08049c2d3ddb63073223b545d96b2058bbd8e6b249ba639fa0a387aac084
node4:
node5: 08be08049c2d3ddb63073223b545d96b2058bbd8e6b249ba639fa0a387aac084
```

Tiene que salir en exactamente tres nodos. Cuáles dependen del hash.

### Prueba 3. Con un nodo muerto se sigue leyendo y la copia se repone

Matamos uno de los que tienen la copia (que no sea node1):

```powershell
docker kill node3
docker ps -a --format "table {{.Names}}\t{{.Status}}"
& $tagfs list
& $tagfs get b09b26855cb8d34d9b76f6fa6d8c0455 -o copia.txt
Get-Content copia.txt
```

```
node3     Exited (137) Less than a second ago
...
guardado en copia.txt (22 bytes, versión 1, etiquetas: clase,distribuidos)
hola desde la prueba 1
```

Esperamos unos 25 s (dos rondas de reparación) y miramos los stores vivos:

```powershell
foreach ($n in 1,2,4,5) { "node${n}: " + (docker exec node$n ls /data/store) }
```

```
node1: 08be0804...
node2:
node4: 08be0804...
node5: 08be0804...
```

Vuelve a haber tres copias vivas: la reparación puso una en node4. En los logs
de algún nodo:

```powershell
foreach ($n in 1,2,4,5) { docker logs node$n 2>&1 | Select-String "copia reparada" }
```

```
{"level":"INFO","msg":"copia reparada","process":"gateway","hash":"08be0804...","node":"node4"}
```

No encendemos node3 todavía: lo usa la prueba 4.

### Prueba 4. El nodo que vuelve conserva sus datos y la copia extra se quita

```powershell
docker start node3
foreach ($n in 1..5) { "node${n}: " + (docker exec node$n ls /data/store) }
```

Justo al volver hay cuatro copias: node3 conserva la suya (está en su volumen)
y node4 tiene la que hizo la reparación:

```
node1: 08be0804...
node2:
node3: 08be0804...
node4: 08be0804...
node5: 08be0804...
```

En un minuto, más o menos, la limpieza quita la que sobra. node3 vuelve a ser
uno de los tres que le tocan, así que la que sobra es la de node4:

```
node1: 08be0804...
node2:
node3: 08be0804...
node4:
node5: 08be0804...
```

```powershell
foreach ($n in 1..5) { docker logs node$n 2>&1 | Select-String "sobrante" }
```

```
{"level":"INFO","msg":"copia sobrante borrada","process":"gateway","hash":"08be0804...","node":"node4"}
```

### Prueba 5. Un gateway congelado se salta, pero tarda

```powershell
docker pause node2
Measure-Command { & $tagfs -gateways localhost:8120,localhost:8130 list | Out-Host }
docker unpause node2
```

El archivo sale igual, pero `TotalSeconds` da unos 41 s. Un nodo congelado
acepta la conexión y no contesta, así que `tagfs` espera su límite (40 s) antes
de pasar al siguiente.

### Prueba 6. Un gateway aislado se salta enseguida

```powershell
docker network disconnect tagfs node4
docker network inspect tagfs -f "{{range .Containers}}{{.Name}} {{end}}"
Measure-Command { & $tagfs -gateways localhost:8140,localhost:8150 list | Out-Host }
& $tagfs -gateways localhost:8140 list
docker network connect tagfs node4
```

node4 ya no sale en la red, y el `list` contra node4 y node5 tarda 0,1 s:
al quedarse sin red, el puerto de node4 corta la conexión en el acto. Si solo le
damos node4, falla:

```
El sistema no está disponible ahora: ningún gateway dio una respuesta definitiva; el último:
ServiceUnavailable: http://localhost:8140/files/list no respondió: Post "http://localhost:8140/files/list": EOF
```

A diferencia de la prueba 5, aquí el fallo se nota en el momento.

### Prueba 7. Un disco borrado recupera sus copias

Vaciamos el store de un nodo que tenga la copia, como si su disco se hubiera
estropeado. El nodo sigue encendido:

```powershell
docker exec node3 sh -c "rm -f /data/store/*"
docker exec node3 ls /data/store
```

Sale vacío. Unos 25 s después vuelve a tener su copia:

```powershell
docker exec node3 ls /data/store
```

```
08be08049c2d3ddb63073223b545d96b2058bbd8e6b249ba639fa0a387aac084
```

### Prueba 8. Un contenido compartido no se borra mientras alguien lo use

Si dos usuarios suben los mismos bytes, el store los guarda una sola vez.
Subimos el mismo archivo con test01 y con test02, y test01 lo borra:

```powershell
"apuntes compartidos" | Out-File -Encoding ascii -NoNewline apuntes.txt
(Get-FileHash apuntes.txt -Algorithm SHA256).Hash.ToLower()
$env:TAGFS_USER = "test01"; $mio  = & $tagfs put apuntes.txt
$env:TAGFS_USER = "test02"; $suyo = & $tagfs put apuntes.txt
$env:TAGFS_USER = "test01"; & $tagfs delete $mio
```

```
cd7daafc71ec672ffbfbc239fae871fb56335cf7a42d21c1d5d2a3cd3bdba57c
85ac2c22a20111a9b59bca0160db4d90 eliminado (versión 2)
```

Pasado más de un minuto, el contenido sigue en sus tres nodos y test02 lo lee:

```powershell
foreach ($n in 1..5) { "node${n}: " + (docker exec node$n ls /data/store) }
$env:TAGFS_USER = "test02"; & $tagfs get $suyo -o leido.txt; Get-Content leido.txt
```

```
apuntes compartidos
```

### Prueba 9. Un archivo borrado pierde sus bytes en todos los nodos

Ahora borramos el de la prueba 1:

```powershell
$env:TAGFS_USER = "test01"
& $tagfs delete b09b26855cb8d34d9b76f6fa6d8c0455
& $tagfs list
```

```
b09b26855cb8d34d9b76f6fa6d8c0455 eliminado (versión 2)
no tienes archivos
```

Los bytes no desaparecen en el momento: la limpieza espera 30 s
(`ORPHAN_GRACE`) por si fuera un put que aún no ha terminado. Pasado algo más de
un minuto, `08be0804...` ya no está en ningún store:

```powershell
foreach ($n in 1..5) { "node${n}: " + (docker exec node$n ls /data/store) }
```

```
node1: cd7daafc...
node2:
node3: cd7daafc...
node4: cd7daafc...
node5:
```

Solo queda el contenido compartido de la prueba 8.

### Prueba 10. Sin meta no se borra nada

test02 borra su archivo y, antes de que pase el margen, congelamos node1:

```powershell
$env:TAGFS_USER = "test02"
$env:TAGFS_GATEWAYS = "localhost:8120,localhost:8130,localhost:8140,localhost:8150"
& $tagfs delete $suyo
docker pause node1
```

(Sacamos node1 de la lista de gateways para que `tagfs` no se quede esperando
en él.)

Pasado más de un minuto, el contenido sigue ahí. Los demás nodos no saben qué
está en uso, así que no se atreven a borrar:

```powershell
foreach ($n in 2..5) { "node${n}: " + (docker exec node$n ls /data/store) }
docker logs node2 2>&1 | Select-String "no se borra nada"
```

```
node2: cd7daafc...
node3: cd7daafc...
node4: cd7daafc...
node5:
{"level":"WARN","msg":"limpieza: no se borra nada en esta ronda","process":"gateway","error":"el meta no dijo qué contenidos están en uso: ..."}
```

(Puede aparecer una copia en un nodo nuevo, aquí node2: con node1 congelado, la
reparación repone la suya en otro sitio. Lo que no puede pasar es que falte
alguna.)

Descongelamos node1 y, en algo más de un minuto, el contenido desaparece de
todos:

```powershell
docker unpause node1
$env:TAGFS_GATEWAYS = "localhost:8110,localhost:8120,localhost:8130,localhost:8140,localhost:8150"
```

```
node1:
node2:
node3:
node4:
node5:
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
- si el meta se reinicia vacío, la limpieza no lo borra todo.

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
| `tagfs` dice que no hay gateway en `localhost:8100` | falta `TAGFS_GATEWAYS` | paso 8 |
| `cannot start a paused container` | se usó `start` en un nodo congelado | `docker unpause` |
| `invalid spec: :/etc/tagfs/users.json:ro: empty section between colons` | `$users` no está definida en esta terminal (se abrió otra, o se saltó el paso 4) | paso 4, desde la raíz del repositorio |
| el cluster arranca con archivos de otra vez | no se borraron los volúmenes | paso 12 completo |

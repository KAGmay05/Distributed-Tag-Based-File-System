# Pruebas automáticas con el cluster levantado a mano

Las pruebas de `tests/native/test_docker_manual.py` no encienden ni apagan
nada. Nosotros levantamos los 5 nodos con `docker run`, ellas provocan los
fallos (`docker kill`, `pause`, `network disconnect`) y deshacen cada uno al
terminar, y al final nosotros bajamos el cluster.

Son 25 pruebas y tardan unos 16 minutos. Los comandos son de PowerShell, desde
la raíz del repositorio y en la misma terminal. Cada paso está explicado con
detalle en [README.md](README.md).

## 1. Levantar el cluster

Hace falta un cluster **nuevo**: las pruebas comprueban antes de empezar que los
stores están vacíos.

```powershell
docker build -t tagfs-node native
docker build -t tagfs-client -f native/Dockerfile.client native

docker network create tagfs
docker volume create node1-data
docker volume create node2-data
docker volume create node3-data
docker volume create node4-data
docker volume create node5-data

$users  = "$PWD\tests\native\users.json"
$stores = "node1=http://node1:8101,node2=http://node2:8101,node3=http://node3:8101,node4=http://node4:8101,node5=http://node5:8101"
$metas  = "node1=http://node1:8102,node2=http://node2:8102,node3=http://node3:8102,node4=http://node4:8102,node5=http://node5:8102"
```

Los cinco nodos son iguales, cada uno con su réplica de meta. node1:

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

node2 a node5:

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

docker run -d --name node3 --hostname node3 --network tagfs `
  -p 8130:8100 `
  -v node3-data:/data `
  -v "${users}:/etc/tagfs/users.json:ro" `
  -e NODE_NAME=node3 `
  -e STORES=$stores -e RUN_META=1 -e META_PEERS=$metas `
  -e COPIES=3 -e REPAIR_EVERY=10s -e CLEANUP_EVERY=15s -e ORPHAN_GRACE=30s `
  --restart no --stop-timeout 10 `
  tagfs-node

docker run -d --name node4 --hostname node4 --network tagfs `
  -p 8140:8100 `
  -v node4-data:/data `
  -v "${users}:/etc/tagfs/users.json:ro" `
  -e NODE_NAME=node4 `
  -e STORES=$stores -e RUN_META=1 -e META_PEERS=$metas `
  -e COPIES=3 -e REPAIR_EVERY=10s -e CLEANUP_EVERY=15s -e ORPHAN_GRACE=30s `
  --restart no --stop-timeout 10 `
  tagfs-node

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

Comprobamos que los cinco están `Up`:

```powershell
docker ps
```

Las variables tienen que ser exactamente estas: las pruebas esperan, por
ejemplo, que la reparación pase cada 10 s y la limpieza cada 15 s.

Si algún `docker run` dice `Ports are not available ... forbidden by its access
permissions` y los nodos se quedan en `Created` en vez de `Up`, Windows reservó
un rango de puertos que incluye los nuestros (lo cambia al reiniciar). Se ve
con:

```powershell
netsh int ipv4 show excludedportrange protocol=tcp
```

Si sale un rango que incluye 8110-8150 (por ejemplo, `8081 8180`), se arregla
en una PowerShell abierta como administrador:

```powershell
net stop winnat; net start winnat
```

Después se borra lo creado (paso 3) y se empieza otra vez.

## 2. Ejecutar las pruebas

```powershell
$env:TAGFS_DOCKER = "manual"
python -m pytest tests/native/test_docker_manual.py -v
```

Sin `TAGFS_DOCKER=manual` las 25 salen como `skipped`: así no se ejecutan sin
querer con el resto de pruebas.

Antes de la primera prueba se revisa el cluster. Si algo no cuadra, se para
sin probar nada y dice qué falla:

```
El cluster no está como pide native/deploy/PRUEBAS-AUTOMATICAS.md:
  - node3 no tiene CLEANUP_EVERY=15s
  - el store de node5 no está vacío: el cluster no es nuevo
```

Lo que revisa: que exista la imagen `tagfs-client`, que los cinco nodos estén
encendidos y en la red `tagfs`, que tengan las variables del paso 1 y que sus
stores estén vacíos.

Si todo va bien, al final:

```
======================= 25 passed in ... (0:16:...) ========================
```

Mientras corren no hay que tocar los contenedores. Las pruebas matan, congelan
y aíslan nodos, y después los dejan otra vez encendidos y en la red. Si se
cortan a la mitad (Ctrl+C), puede quedar un nodo caído o congelado; da igual,
porque el paso 3 lo borra todo.

Al terminar, los logs de los cinco nodos quedan en `native/deploy/cluster-test.log`.
Si una prueba falla, ahí se ve qué hizo cada nodo.

## 3. Bajar el cluster

```powershell
docker rm -f node1 node2 node3 node4 node5
docker volume rm node1-data node2-data node3-data node4-data node5-data
docker network rm tagfs
```

Hay que borrar también los volúmenes: si no, la próxima vez los stores no
estarán vacíos y las pruebas no arrancarán.

Para volver a ejecutarlas, se empieza otra vez por el paso 1 (sin los
`docker build`, si el código no ha cambiado).

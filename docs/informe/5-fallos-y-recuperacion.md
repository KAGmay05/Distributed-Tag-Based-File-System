# 5. Dos fallos a la vez y recuperación

## Qué fallos consideramos

| Fallo | Cómo lo provocamos | Qué ven los demás |
|---|---|---|
| Caída | `docker kill` | la conexión falla enseguida |
| Congelación | `docker pause` | acepta la conexión y no contesta: solo se nota por el plazo |
| Aislamiento | `docker network disconnect` | no se llega a él, pero él sigue funcionando por su lado |
| Disco perdido | borrar los archivos del store | el nodo contesta, pero le faltan datos |

Si un proceso se cae, el nodo entero se apaga (`node.sh`). Es a propósito: así
no hay nodos a medias, y dos procesos caídos son, como mucho, dos nodos caídos.

No consideramos nodos que mientan ni atacantes dentro de la red.

## Por qué cubre cualquier pareja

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

## Un caso completo: subir un archivo con dos nodos muertos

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

## Con tres fallos

No hay mayoría, y meta deja de contestar: preferimos parar a dar datos viejos o
aceptar cambios que se podrían perder. La limpieza tampoco borra nada. En cuanto
vuelve un nodo hay mayoría otra vez y el sistema sigue solo.

Si se apagan **los cinco**, al encenderlos siguen todos los archivos: los bytes
y el log de Raft están en disco.

## Cómo se recupera un nodo

Basta con arrancarlo (`docker start`):

1. **Store:** conserva sus contenidos y borra los temporales a medias.
2. **Meta:** recupera su log, sigue al líder y recibe lo que se perdió.
3. **Reparación:** si le falta algún contenido que le toca, se lo copia. Mientras
   estaba caído, ya había puesto sus copias en otros nodos.
4. **Limpieza:** quita esas copias, que ahora sobran.

## Pruebas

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

## Limitaciones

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

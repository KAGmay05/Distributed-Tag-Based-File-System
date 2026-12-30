# 1. El servicio y sus garantías

## Qué hace

Es un sistema para guardar archivos y encontrarlos por **etiquetas**, no por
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

## Las dos clases de datos

Todo el diseño parte de separar dos cosas que se comportan distinto:

- **Los bytes (contenidos).** Ocupan mucho y nunca cambian: su nombre es su
  SHA-256, así que bytes distintos son otro contenido. Basta con tener varias
  copias. Los guarda `store`.
- **Las fichas (metadatos).** Ocupan poco y cambian: dueño, nombre, etiquetas,
  versión y hash del contenido. Todos los nodos tienen que estar de acuerdo en
  el orden de los cambios. Las guarda `meta`, replicadas con Raft.

## Qué garantiza

| Garantía | Cómo se consigue |
|---|---|
| Sigue funcionando, para leer y escribir, con **dos nodos caídos** de cinco | 3 copias de cada contenido, 5 réplicas de meta, 5 gateways |
| Un cambio confirmado no se pierde | antes de contestar, los bytes están en 3 discos y la ficha en el log de 3 réplicas |
| Una lectura ve todos los cambios confirmados antes | las lecturas también pasan por el líder y la mayoría |
| Reintentar no repite el cambio | cada cambio lleva un `request_id`, y meta recuerda su resultado |
| Nunca se entregan bytes dañados | el hash se comprueba en cada lectura |

## Qué no garantiza

- **Con tres nodos caídos se para.** No contesta, en vez de contestar con datos
  viejos. Al volver uno de los tres, sigue.
- **"No disponible" no significa "no se hizo".** Si se pierde la respuesta de un
  cambio, pudo hacerse. El cliente lo dice y da el `request_id` para repetirlo.
- **Las contraseñas y los datos viajan sin cifrar** (no hay TLS), y los procesos
  se fían entre ellos. Suponemos que la red interna es de confianza.

#!/bin/sh
# Arranca los procesos de un nodo dentro de su contenedor: store, meta y gateway.
#
# Se configura con variables de entorno:
#   NODE_NAME   nombre del nodo, por ejemplo node1 (obligatoria)
#   STORES      stores de todos los nodos: node1=http://node1:8101,... (obligatoria)
#   RUN_META    1 para arrancar una réplica de meta en este nodo (por defecto 0)
#   META_PEERS  réplicas de meta de todos los nodos: node1=http://node1:8102,...
#               (vacía: el meta de este nodo es una réplica sola)
#   META_URL    direcciones de meta para el gateway, separadas por comas (por
#               defecto, las de META_PEERS empezando por la de este nodo; sin
#               META_PEERS, el meta de este nodo)
#   COPIES      copias de cada contenido (por defecto 3)
#   REPAIR_EVERY  cada cuánto reponer las copias que faltan, por ejemplo 10s
#                 (por defecto 0: no repara)
#   CLEANUP_EVERY cada cuánto borrar lo que sobra, por ejemplo 15s
#                 (por defecto 0: no limpia)
#   ORPHAN_GRACE  cuánto tiene que llevar un contenido sin usarse para
#                 borrarlo (por defecto 1m)
#   USERS_FILE  archivo de usuarios (por defecto /etc/tagfs/users.json)
#
# Con RUN_META=1 en los 5 nodos, meta tiene una réplica en cada uno (Raft) y
# sigue funcionando mientras haya 3 encendidas. El log de Raft se guarda en
# /data/raft, junto a los contenidos del store.
set -eu

# meta_urls pone primero la réplica de meta de este nodo y después las demás:
# así el gateway pregunta antes a la que tiene más cerca.
meta_urls() {
	mine=""
	others=""
	for entry in $(echo "$META_PEERS" | tr ',' ' '); do
		if [ "${entry%%=*}" = "$NODE_NAME" ]; then
			mine="${entry#*=}"
		else
			others="$others,${entry#*=}"
		fi
	done
	echo "$mine$others" | sed 's/^,//'
}

: "${NODE_NAME:?falta NODE_NAME}"
: "${STORES:?falta STORES}"
RUN_META="${RUN_META:-0}"
META_PEERS="${META_PEERS:-}"
if [ -z "${META_URL:-}" ]; then
	if [ -n "$META_PEERS" ]; then
		META_URL=$(meta_urls)
	else
		META_URL=http://localhost:8102
	fi
fi
COPIES="${COPIES:-3}"
USERS_FILE="${USERS_FILE:-/etc/tagfs/users.json}"
REPAIR_EVERY="${REPAIR_EVERY:-0}"
CLEANUP_EVERY="${CLEANUP_EVERY:-0}"
ORPHAN_GRACE="${ORPHAN_GRACE:-1m}"

pids=""

start() {
	"$@" &
	pids="$pids $!"
}

stop_all() {
	for pid in $pids; do
		kill "$pid" 2>/dev/null || true
	done
	wait || true
}

# alive dice si un proceso sigue funcionando. Un proceso que terminó pero
# del que nadie ha recogido el resultado sigue existiendo como "zombi" (Z):
# eso también cuenta como apagado.
alive() {
	state=$(cut -d' ' -f3 "/proc/$1/stat" 2>/dev/null) || return 1
	[ "$state" != Z ]
}

# docker stop manda SIGTERM: se apagan los procesos con orden y se sale.
trap 'stop_all; exit 0' TERM INT

echo "nodo $NODE_NAME arrancando (meta aquí: $RUN_META, meta en: $META_URL)" >&2
start store -addr :8101 -data /data/store
if [ "$RUN_META" = 1 ]; then
	start meta -addr :8102 -id "$NODE_NAME" -peers "$META_PEERS" -data /data/raft
fi
start gateway -addr :8100 -meta "$META_URL" -stores "$STORES" -copies "$COPIES" -users "$USERS_FILE" \
	-node "$NODE_NAME" -repair-every "$REPAIR_EVERY" \
	-cleanup-every "$CLEANUP_EVERY" -orphan-grace "$ORPHAN_GRACE"

# Si un proceso se apaga, se apaga el nodo entero. Un nodo a medias (por
# ejemplo, con gateway pero sin store) sería un fallo raro que el resto del
# sistema no espera; así Docker lo muestra como caído.
while :; do
	for pid in $pids; do
		if ! alive "$pid"; then
			echo "un proceso del nodo $NODE_NAME se detuvo: se apaga el nodo" >&2
			stop_all
			exit 1
		fi
	done
	sleep 1
done

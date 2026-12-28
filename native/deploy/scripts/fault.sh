#!/bin/sh
# Simula fallos en los nodos del cluster de Docker (deploy/docker-compose.yml).
# Es la versión para Linux, macOS o Git Bash de fault.ps1: hace lo mismo.
#
#   fault.sh kill    <nodo>   lo mata de golpe, como si se fuera la luz
#   fault.sh stop    <nodo>   lo apaga con orden, como un apagado normal
#   fault.sh freeze  <nodo>   lo congela: sigue "encendido" pero no contesta nada
#   fault.sh isolate <nodo>   lo desconecta de la red: no ve a nadie y nadie lo ve
#   fault.sh restore [nodo]   lo devuelve a la normalidad; sin nodo, a todos
#   fault.sh status           muestra cómo está cada nodo
set -eu

NETWORK=tagfs
NODES="node1 node2 node3 node4 node5"

usage() {
	sed -n '2,11p' "$0" | sed 's/^# \{0,1\}//' >&2
	exit 2
}

check_node() {
	for n in $NODES; do
		[ "$n" = "${1:-}" ] && return 0
	done
	echo "nodo no válido: '${1:-}'. Usa uno de: $NODES" >&2
	exit 2
}

status_of() {
	docker inspect -f '{{.State.Status}}' "$1" 2>/dev/null || echo "no existe"
}

connected() {
	docker inspect -f '{{range $name, $_ := .NetworkSettings.Networks}}{{$name}} {{end}}' "$1" 2>/dev/null |
		grep -qw "$NETWORK"
}

restore() {
	status=$(status_of "$1")
	if [ "$status" = "no existe" ]; then
		echo "$1 no existe: enciende el cluster con 'docker compose up -d' desde deploy" >&2
		exit 1
	fi
	fine=1
	if ! connected "$1"; then
		docker network connect "$NETWORK" "$1"
		echo "$1 vuelve a la red"
		fine=0
	fi
	if [ "$status" = paused ]; then
		docker unpause "$1" >/dev/null
		echo "$1 descongelado"
		fine=0
	elif [ "$status" != running ]; then
		docker start "$1" >/dev/null
		echo "$1 encendido"
		fine=0
	fi
	[ "$fine" = 1 ] && echo "$1 ya estaba bien"
	return 0
}

action=${1:-}
node=${2:-}

case "$action" in
kill)
	check_node "$node"
	docker kill "$node" >/dev/null
	echo "$node muerto (SIGKILL). Para volver: $0 restore $node"
	;;
stop)
	check_node "$node"
	docker stop "$node" >/dev/null
	echo "$node apagado con orden. Para volver: $0 restore $node"
	;;
freeze)
	check_node "$node"
	docker pause "$node" >/dev/null
	echo "$node congelado. Para volver: $0 restore $node"
	;;
isolate)
	check_node "$node"
	docker network disconnect "$NETWORK" "$node"
	echo "$node aislado de la red. Para volver: $0 restore $node"
	;;
restore)
	if [ -n "$node" ]; then
		check_node "$node"
		restore "$node"
	else
		for n in $NODES; do restore "$n"; done
	fi
	;;
status)
	printf '%-7s %-10s %s\n' NODO ESTADO "EN LA RED"
	for n in $NODES; do
		if connected "$n"; then net=sí; else net=no; fi
		printf '%-7s %-10s %s\n' "$n" "$(status_of "$n")" "$net"
	done
	;;
*)
	usage
	;;
esac

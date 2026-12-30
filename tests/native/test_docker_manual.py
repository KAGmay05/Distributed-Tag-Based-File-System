"""Las pruebas del cluster en Docker, con un cluster levantado a mano.

Antes hay que levantar los 5 nodos siguiendo native/deploy/PRUEBAS-AUTOMATICAS.md.
Las pruebas no encienden ni apagan nada: solo provocan los fallos (kill, pause,
network disconnect) y dejan cada nodo como estaba. Tardan unos 16 minutos.

    $env:TAGFS_DOCKER = "manual"
    python -m pytest tests/native/test_docker_manual.py -v

Las pruebas están en docker_cluster.py.
"""

import os

import pytest
from docker_cluster import *  # noqa: F401,F403  las 25 pruebas y el fixture tagfs
from docker_cluster import CLIENT_IMAGE, NETWORK, NODES, docker, node_env, node_state, require_docker, save_logs

pytestmark = pytest.mark.skipif(
    os.environ.get("TAGFS_DOCKER") != "manual",
    reason="pruebas con el cluster levantado a mano: se activan con TAGFS_DOCKER=manual",
)

GUIDE = "native/deploy/PRUEBAS-AUTOMATICAS.md"


def _check_cluster() -> None:
    """Las pruebas cuentan con un cluster recién levantado y con la configuración
    de la guía. Si no, fallarían por motivos que no tienen que ver con el sistema."""
    problems = []
    if docker("image", "inspect", CLIENT_IMAGE, check=False).returncode != 0:
        problems.append(f"falta la imagen {CLIENT_IMAGE}")
    for node in NODES:
        state = node_state(node)
        if state["status"] != "running" or not state["connected"]:
            problems.append(f"{node} no está encendido y en la red {NETWORK} ({state['status']})")
            continue
        env = docker("inspect", "-f", "{{range .Config.Env}}{{println .}}{{end}}", node).stdout.splitlines()
        for name, value in node_env(node).items():
            if f"{name}={value}" not in env:
                problems.append(f"{node} no tiene {name}={value}")
        if docker("exec", node, "ls", "/data/store", check=False).stdout.strip():
            problems.append(f"el store de {node} no está vacío: el cluster no es nuevo")
    if problems:
        pytest.fail(f"El cluster no está como pide {GUIDE}:\n  - " + "\n  - ".join(problems))


@pytest.fixture(scope="module")
def cluster():
    """El cluster ya está levantado: se comprueba y, al final, se guardan los logs."""
    require_docker()
    _check_cluster()
    try:
        yield
    finally:
        save_logs()

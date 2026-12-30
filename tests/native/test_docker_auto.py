"""Las pruebas del cluster en Docker, levantando y bajando el cluster solas.

Construyen las dos imágenes, crean la red y los volúmenes, encienden los 5
nodos con docker run (los mismos comandos de native/deploy/README.md) y al
final lo borran todo. Tardan unos 16 minutos, más la primera construcción.

    $env:TAGFS_DOCKER = "auto"
    python -m pytest tests/native/test_docker_auto.py -v

Las pruebas están en docker_cluster.py. Si no se puede levantar el cluster
de forma automática, basta con borrar este archivo: test_docker_manual.py
hace las mismas pruebas con el cluster levantado a mano.
"""

import os

import pytest
from docker_cluster import *  # noqa: F401,F403  las 25 pruebas y el fixture tagfs
from docker_cluster import (
    CLIENT_IMAGE,
    NETWORK,
    NODE_IMAGE,
    NODES,
    USERS_FILE,
    NATIVE_DIR,
    docker,
    node_env,
    require_docker,
    save_logs,
)

pytestmark = pytest.mark.skipif(
    os.environ.get("TAGFS_DOCKER") != "auto",
    reason="pruebas que levantan el cluster solas: se activan con TAGFS_DOCKER=auto",
)

BUILD_TIMEOUT = 900


def _start_cluster() -> None:
    docker("build", "-t", NODE_IMAGE, str(NATIVE_DIR), timeout=BUILD_TIMEOUT)
    docker("build", "-t", CLIENT_IMAGE, "-f", str(NATIVE_DIR / "Dockerfile.client"), str(NATIVE_DIR),
           timeout=BUILD_TIMEOUT)
    docker("network", "create", NETWORK)
    for i, node in enumerate(NODES, start=1):
        docker("volume", "create", f"{node}-data")
        command = [
            "run", "-d",
            "--name", node, "--hostname", node,
            "--network", NETWORK,
            "-p", f"81{i}0:8100",
            "-v", f"{node}-data:/data",
            "-v", f"{USERS_FILE}:/etc/tagfs/users.json:ro",
            "--restart", "no",
            "--stop-timeout", "10",
        ]
        for name, value in node_env(node).items():
            command += ["-e", f"{name}={value}"]
        docker(*command, NODE_IMAGE)


def _remove_cluster() -> None:
    docker("rm", "-f", *NODES, check=False)
    docker("volume", "rm", *(f"{node}-data" for node in NODES), check=False)
    docker("network", "rm", NETWORK, check=False)


def _leftovers() -> list[str]:
    """Lo que queda de un cluster anterior: contenedores, volúmenes o la red."""
    found = []
    for node in NODES:
        if docker("container", "inspect", node, check=False).returncode == 0:
            found.append(f"el contenedor {node}")
        if docker("volume", "inspect", f"{node}-data", check=False).returncode == 0:
            found.append(f"el volumen {node}-data")
    if docker("network", "inspect", NETWORK, check=False).returncode == 0:
        found.append(f"la red {NETWORK}")
    return found


@pytest.fixture(scope="module")
def cluster():
    """Levanta el cluster para todas las pruebas y lo borra al terminar."""
    require_docker()
    left = _leftovers()
    if left:
        pytest.fail("Queda un cluster de antes (" + ", ".join(left) + "). Bórralo con los pasos de "
                    "'Apagar y borrar todo' en native/deploy/README.md")
    try:
        _start_cluster()
    except BaseException:
        _remove_cluster()
        raise
    try:
        yield
    finally:
        save_logs()
        _remove_cluster()

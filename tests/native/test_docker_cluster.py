"""El cluster de 5 nodos en Docker (native/deploy) aguanta caídas, congelaciones y aislamientos,
y repone solo las copias que faltan (A7).

Estas pruebas encienden los 5 contenedores, provocan los fallos con el script
deploy/scripts/fault y usan tagfs como lo usaría una persona. Tardan unos
minutos y necesitan Docker, así que solo se ejecutan si se piden:

    $env:TAGFS_DOCKER = "1"; python -m pytest tests/native/test_docker_cluster.py

No tocan node1: tiene el único meta hasta que Raft lo replique, y sin él el
sistema no puede crear ni buscar archivos.
"""

from __future__ import annotations

import hashlib
import os
import shutil
import subprocess
import time
import uuid
from pathlib import Path

import pytest
from native_system import NATIVE_DIR

pytestmark = pytest.mark.skipif(
    os.environ.get("TAGFS_DOCKER") != "1",
    reason="pruebas del cluster en Docker: se activan con TAGFS_DOCKER=1",
)

DEPLOY_DIR = NATIVE_DIR / "deploy"
NODES = ["node1", "node2", "node3", "node4", "node5"]
GATEWAYS = {node: f"localhost:81{i}0" for i, node in enumerate(NODES, start=1)}
COPIES = 3
START_TIMEOUT = 120
COMMAND_TIMEOUT = 120


def _run(command, *, timeout=COMMAND_TIMEOUT, check=True, **options):
    result = subprocess.run(
        command, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout, **options
    )
    if check and result.returncode != 0:
        raise AssertionError(f"falló {command}:\n{result.stdout}\n{result.stderr}")
    return result


def _docker(*args, check=True, timeout=COMMAND_TIMEOUT):
    return _run(["docker", *args], check=check, timeout=timeout)


def _compose(*args, timeout=COMMAND_TIMEOUT):
    return _run(["docker", "compose", *args], cwd=DEPLOY_DIR, timeout=timeout)


def fault(action, node=None):
    """Provoca un fallo con el script de deploy/scripts, el de este sistema operativo."""
    scripts = DEPLOY_DIR / "scripts"
    if os.name == "nt":
        command = ["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(scripts / "fault.ps1")]
    else:
        command = ["sh", str(scripts / "fault.sh")]
    return _run([*command, action, *([node] if node else [])]).stdout


class Tagfs:
    """Ejecuta el programa tagfs contra el cluster, como el usuario dado."""

    def __init__(self, program: Path, user: str, workdir: Path) -> None:
        self._program = program
        self._user = user
        self._workdir = workdir

    def __call__(self, *args, gateways=None, check=True, timeout=COMMAND_TIMEOUT):
        env = {
            **os.environ,
            "TAGFS_GATEWAYS": ",".join(gateways or GATEWAYS.values()),
            "TAGFS_USER": self._user,
            "TAGFS_PASSWORD": "test",
        }
        result = _run([str(self._program), *args], env=env, cwd=self._workdir, check=False, timeout=timeout)
        if check:
            assert result.returncode == 0, f"tagfs {args} → {result.returncode}\n{result.stdout}\n{result.stderr}"
        return result

    def put(self, name: str, content: bytes, *tags: str, **options) -> str:
        (self._workdir / name).write_bytes(content)
        args = ["put", name, *(["-tags", ",".join(tags)] if tags else [])]
        return self(*args, **options).stdout.strip()

    def listed(self, **options) -> str:
        return self("list", **options).stdout


def holders(content: bytes) -> list[str]:
    """Los nodos cuyo store guarda ese contenido (el store lo llama por su hash)."""
    key = hashlib.sha256(content).hexdigest()
    found = []
    for node in NODES:
        result = _docker("exec", node, "ls", "/data/store", check=False)
        if result.returncode == 0 and key in result.stdout.split():
            found.append(node)
    return found


@pytest.fixture(scope="module")
def cluster():
    """Enciende los 5 nodos una vez para todas las pruebas y los borra al final."""
    if shutil.which("docker") is None:
        pytest.fail("No se encuentra docker: instala Docker Desktop o añádelo al PATH")
    if _docker("info", check=False).returncode != 0:
        pytest.fail("Docker no responde: abre Docker Desktop y espera a que diga 'Engine running'")
    if _docker("ps", "-aq", "--filter", "name=^node1$", check=False).stdout.strip():
        pytest.fail("Ya hay un cluster encendido: apágalo con 'docker compose down -v' desde native/deploy")

    _compose("up", "-d", "--build", timeout=900)
    try:
        yield
    finally:
        _compose("down", "-v")


@pytest.fixture
def tagfs(cluster, programs, tmp_path):
    """tagfs con un usuario nuevo en cada prueba: para él, el sistema empieza vacío."""
    client = Tagfs(programs / "tagfs", f"test{_next_user():02d}", tmp_path)
    _wait_until_ready(client)
    yield client
    # Pase lo que pase en la prueba, los nodos vuelven a la normalidad.
    fault("restore")


# El cluster es un sistema aparte del de las demás pruebas: puede usar los 40.
_users = iter(range(1, 41))


def _next_user() -> int:
    return next(_users)


def _wait_until_ready(client: Tagfs) -> None:
    """Espera a que los 5 gateways contesten (al encender, o tras un restore)."""
    deadline = time.monotonic() + START_TIMEOUT
    pending = set(NODES)
    while pending:
        for node in sorted(pending):
            if client("check", gateways=[GATEWAYS[node]], check=False, timeout=10).returncode == 0:
                pending.discard(node)
        if pending and time.monotonic() > deadline:
            raise AssertionError(f"estos nodos no contestan tras {START_TIMEOUT} s: {sorted(pending)}")
        time.sleep(0.5)


def _content() -> bytes:
    """Un contenido que nadie más ha subido, para que su hash sea nuevo."""
    return f"contenido {uuid.uuid4()}".encode()


# --- Sin fallos ----------------------------------------------------------


def test_every_gateway_sees_the_same_files(tagfs):
    file_id = tagfs.put("a.txt", _content(), "cluster")

    for node, gateway in GATEWAYS.items():
        assert file_id in tagfs.listed(gateways=[gateway]), f"el gateway de {node} no ve el archivo"


def test_each_content_is_kept_in_three_different_nodes(tagfs):
    content = _content()
    tagfs.put("a.txt", content)

    assert len(holders(content)) == COPIES


def test_the_client_inside_the_network_uses_the_node_names(tagfs, cluster):
    result = _compose("run", "--rm", "-e", "TAGFS_USER=test01", "client", "check")

    assert "test01" in result.stdout


# --- Caída ------------------------------------------------------------------


def test_with_a_dead_node_files_can_still_be_listed_read_and_added(tagfs):
    old = _content()
    old_id = tagfs.put("viejo.txt", old)
    dead = next(node for node in holders(old) if node != "node1")

    assert "muerto" in fault("kill", dead)

    assert old_id in tagfs.listed()
    tagfs("get", old_id, "-o", "copia.txt")
    assert (tagfs._workdir / "copia.txt").read_bytes() == old
    new = _content()
    tagfs.put("nuevo.txt", new)
    assert len(holders(new)) == COPIES


def test_a_node_keeps_its_contents_after_it_is_killed_and_restarted(tagfs):
    content = _content()
    tagfs.put("a.txt", content)
    node = next(node for node in holders(content) if node != "node1")

    fault("kill", node)
    fault("restore", node)

    assert node in holders(content)


# --- Congelación ---------------------------------------------------------


def test_with_a_frozen_node_new_files_still_get_three_copies(tagfs):
    assert "congelado" in fault("freeze", "node2")

    content = _content()
    tagfs.put("a.txt", content, gateways=[GATEWAYS["node3"], GATEWAYS["node4"]])

    assert len([node for node in holders(content) if node != "node2"]) >= COPIES


def test_the_client_skips_a_frozen_gateway(tagfs):
    file_id = tagfs.put("a.txt", _content())
    fault("freeze", "node2")

    start = time.monotonic()
    listed = tagfs.listed(gateways=[GATEWAYS["node2"], GATEWAYS["node3"]])
    waited = time.monotonic() - start

    assert file_id in listed
    # Un gateway congelado acepta la conexión y no contesta: tagfs espera su
    # límite (40 s) antes de pasar al siguiente. Si esto cambia, hay que saberlo.
    assert 30 < waited < 70, f"tagfs tardó {waited:.0f} s en pasar al siguiente gateway"


# --- Aislamiento ---------------------------------------------------------


def test_an_isolated_gateway_is_skipped_at_once(tagfs):
    file_id = tagfs.put("a.txt", _content())
    assert "aislado" in fault("isolate", "node4")

    start = time.monotonic()
    listed = tagfs.listed(gateways=[GATEWAYS["node4"], GATEWAYS["node5"]])

    assert file_id in listed
    assert time.monotonic() - start < 15


def test_with_an_isolated_node_new_files_avoid_it(tagfs):
    fault("isolate", "node4")

    content = _content()
    tagfs.put("a.txt", content)

    found = holders(content)  # docker exec llega al contenedor aunque esté sin red
    assert "node4" not in found
    assert len(found) == COPIES


def test_restore_puts_every_node_back(tagfs):
    fault("kill", "node3")
    fault("freeze", "node2")
    fault("isolate", "node4")

    fault("restore")

    status = fault("status")
    for node in NODES:
        line = next(line for line in status.splitlines() if line.startswith(node))
        assert "running" in line and "no" not in line.split()[2:], f"{node} no volvió: {line}"


# --- Reparación (A7) -----------------------------------------------------
#
# Cada nodo repara cada 10 s (REPAIR_EVERY en docker-compose.yml), y la primera
# ronda es 10 s después de arrancar. Se espera hasta REPAIR_TIMEOUT a que la
# reparación termine: dos rondas y algo de margen.

REPAIR_TIMEOUT = 60


def _wait_for(condition, what):
    deadline = time.monotonic() + REPAIR_TIMEOUT
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError(f"tras {REPAIR_TIMEOUT} s, {what}")
        time.sleep(1)


def _live_holders(content: bytes, dead: str) -> list[str]:
    return [node for node in holders(content) if node != dead]


def test_after_a_node_dies_its_contents_get_back_to_three_copies(tagfs):
    content = _content()
    file_id = tagfs.put("a.txt", content)
    dead = next(node for node in holders(content) if node != "node1")

    fault("kill", dead)

    _wait_for(lambda: len(_live_holders(content, dead)) == COPIES,
              f"el contenido sigue en {_live_holders(content, dead)}, sin sus 3 copias vivas")
    tagfs("get", file_id, "-o", "copia.txt")
    assert (tagfs._workdir / "copia.txt").read_bytes() == content
    logs = "".join(_docker("logs", node, check=False).stderr for node in NODES if node != dead)
    assert "copia reparada" in logs


def test_a_node_whose_disk_was_wiped_gets_its_copies_back(tagfs):
    content = _content()
    tagfs.put("a.txt", content)
    wiped = next(node for node in holders(content) if node != "node1")

    # Como si el disco se hubiera estropeado: el nodo sigue vivo, pero vacío.
    _docker("exec", wiped, "sh", "-c", "rm -f /data/store/*")
    assert wiped not in holders(content)

    _wait_for(lambda: wiped in holders(content), f"{wiped} no recuperó su copia")
    assert len(holders(content)) == COPIES


def test_when_the_dead_node_comes_back_there_is_one_extra_copy(tagfs):
    content = _content()
    tagfs.put("a.txt", content)
    dead = next(node for node in holders(content) if node != "node1")
    fault("kill", dead)
    _wait_for(lambda: len(_live_holders(content, dead)) == COPIES, "no se repusieron las 3 copias")

    fault("restore", dead)

    # Vuelve con su copia: ahora hay 4. La reparación nunca borra; quitar la que
    # sobra es trabajo de la limpieza (A8).
    _wait_for(lambda: len(holders(content)) == COPIES + 1, f"hay {len(holders(content))} copias")

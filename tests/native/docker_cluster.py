"""Lo común a las dos formas de probar el cluster de 5 nodos en Docker, y las
25 pruebas: aguanta caídas, congelaciones y aislamientos, repone solo las
copias que faltan (A7) y borra solo lo que sobra (A8).

Este archivo no se ejecuta solo (pytest busca los que empiezan por test_).
Lo usan estos dos, que solo cambian en quién levanta el cluster:

    test_docker_manual.py   el cluster se levanta a mano antes, siguiendo
                            native/deploy/PRUEBAS-AUTOMATICAS.md
    test_docker_auto.py     las pruebas lo levantan y lo bajan solas

En los dos, las pruebas provocan los fallos con docker (kill, pause, network
disconnect...) y usan tagfs como lo usaría una persona. Los comandos docker
son los mismos de native/deploy/README.md.

Cada nodo tiene una réplica de meta, y las 5 se ponen de acuerdo con Raft. Por
eso las pruebas pueden tirar cualquier nodo, también el del líder: mientras
queden 3 réplicas, el sistema sigue creando y buscando archivos. La última
prueba deja el meta vacío a propósito.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import time
import uuid
from pathlib import Path

import pytest
from native_system import NATIVE_DIR

DEPLOY_DIR = NATIVE_DIR / "deploy"
NODES = ["node1", "node2", "node3", "node4", "node5"]
GATEWAYS = {node: f"localhost:81{i}0" for i, node in enumerate(NODES, start=1)}
COPIES = 3
START_TIMEOUT = 120
COMMAND_TIMEOUT = 120

# Cómo se levanta el cluster, igual que en deploy/README.md.
NETWORK = "tagfs"
NODE_IMAGE = "tagfs-node"
CLIENT_IMAGE = "tagfs-client"
USERS_FILE = Path(__file__).resolve().parent / "users.json"
NODE_ENV = {
    "STORES": ",".join(f"{node}=http://{node}:8101" for node in NODES),
    "RUN_META": "1",
    "META_PEERS": ",".join(f"{node}=http://{node}:8102" for node in NODES),
    "COPIES": str(COPIES),
    "REPAIR_EVERY": "10s",
    "CLEANUP_EVERY": "15s",
    "ORPHAN_GRACE": "30s",
}


def node_env(node: str) -> dict[str, str]:
    """Las variables con las que arranca cada nodo."""
    return {"NODE_NAME": node, **NODE_ENV}


def _run(command, *, timeout=COMMAND_TIMEOUT, check=True, **options):
    result = subprocess.run(
        command, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout, **options
    )
    if check and result.returncode != 0:
        raise AssertionError(f"falló {command}:\n{result.stdout}\n{result.stderr}")
    return result


def docker(*args, check=True, timeout=COMMAND_TIMEOUT):
    return _run(["docker", *args], check=check, timeout=timeout)


def require_docker() -> None:
    if shutil.which("docker") is None:
        pytest.fail("No se encuentra docker: instala Docker Desktop o añádelo al PATH")
    if docker("info", check=False).returncode != 0:
        pytest.fail("Docker no responde: abre Docker Desktop y espera a que diga 'Engine running'")


def save_logs() -> None:
    """Guarda los logs de los 5 nodos, para ver qué pasó si algo falla."""
    logs = DEPLOY_DIR / "cluster-test.log"
    parts = []
    for node in NODES:
        result = docker("logs", node, check=False)
        parts += [f"{node} | {line}" for line in (result.stdout + result.stderr).splitlines()]
    logs.write_text("\n".join(parts) + "\n", encoding="utf-8")
    print(f"\nlogs del cluster en {logs}")


# --- Fallos ----------------------------------------------------------------
#
# Cada uno es un comando de docker, el mismo que se escribe a mano.


def kill(node: str) -> None:
    """Como si se fuera la luz: los programas no se enteran."""
    docker("kill", node)


def freeze(node: str) -> None:
    """Sigue encendido pero no contesta nada."""
    docker("pause", node)


def isolate(node: str) -> None:
    """Sin red: no ve a nadie y nadie lo ve."""
    docker("network", "disconnect", NETWORK, node)


def node_state(node: str) -> dict:
    """El estado del contenedor (running, paused, exited...) y si está en la red."""
    status = docker("inspect", "-f", "{{.State.Status}}", node, check=False)
    if status.returncode != 0:
        return {"status": "no existe", "connected": False}
    networks = docker("inspect", "-f", "{{range $name, $_ := .NetworkSettings.Networks}}{{$name}} {{end}}",
                      node).stdout.split()
    return {"status": status.stdout.strip(), "connected": NETWORK in networks}


def restore(*nodes: str) -> None:
    """Deja cada nodo encendido y en la red, deshaciendo lo que haga falta."""
    for node in nodes or NODES:
        state = node_state(node)
        if state["status"] == "no existe":
            raise AssertionError(f"{node} no existe")
        if not state["connected"]:
            docker("network", "connect", NETWORK, node)
        if state["status"] == "paused":
            docker("unpause", node)
        elif state["status"] != "running":
            docker("start", node)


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
        result = docker("exec", node, "ls", "/data/store", check=False)
        if result.returncode == 0 and key in result.stdout.split():
            found.append(node)
    return found


@pytest.fixture
def tagfs(cluster, programs, tmp_path):
    """tagfs con un usuario nuevo en cada prueba: para él, el sistema empieza vacío.

    Necesita el fixture cluster, que pone cada archivo test_docker_*.py."""
    client = Tagfs(programs / "tagfs", f"test{_next_user():02d}", tmp_path)
    _wait_until_ready(client)
    yield client
    # Pase lo que pase en la prueba, los nodos vuelven a la normalidad.
    restore()


# El cluster es un sistema aparte del de las demás pruebas: puede usar los 40.
_users = iter(range(1, 41))


def _next_user() -> int:
    return next(_users)


def _wait_until_ready(client: Tagfs) -> None:
    """Espera a que los 5 gateways contesten (al encender, o tras un restore).

    Usa list y no check: list necesita al meta, así que también espera a que
    las réplicas tengan un líder."""
    deadline = time.monotonic() + START_TIMEOUT
    pending = set(NODES)
    while pending:
        for node in sorted(pending):
            if client("list", gateways=[GATEWAYS[node]], check=False, timeout=60).returncode == 0:
                pending.discard(node)
        if pending and time.monotonic() > deadline:
            raise AssertionError(f"estos nodos no contestan tras {START_TIMEOUT} s: {sorted(pending)}")
        time.sleep(0.5)


def _announce_put(content: bytes) -> str:
    """Deja en el meta el aviso de un put a medias, como haría un gateway antes de
    enviar los bytes. Solo el líder lo acepta (las demás réplicas contestan 503):
    se prueba una por una, y se devuelve el nodo del líder."""
    request = json.dumps({"file_id": f"a-medias-{uuid.uuid4()}",
                          "content_hash": hashlib.sha256(content).hexdigest()})
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        for node in NODES:
            sent = docker("exec", node, "wget", "-q", "-T", "5", "-O", "-", "--header", "Content-Type: application/json",
                          "--post-data", request, f"http://{node}:8102/meta/intent", check=False)
            if sent.returncode == 0:
                return node
        time.sleep(0.5)
    raise AssertionError("ninguna réplica de meta aceptó el aviso en 30 s: no hay líder")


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


def test_the_client_inside_the_network_uses_the_node_names(tagfs):
    gateways = ",".join(f"{node}:8100" for node in NODES)
    result = docker("run", "--rm", "--network", NETWORK,
                     "-e", f"TAGFS_GATEWAYS={gateways}", "-e", "TAGFS_USER=test01", "-e", "TAGFS_PASSWORD=test",
                     CLIENT_IMAGE, "check")

    assert "test01" in result.stdout


# --- Caída ------------------------------------------------------------------


def test_with_a_dead_node_files_can_still_be_listed_read_and_added(tagfs):
    old = _content()
    old_id = tagfs.put("viejo.txt", old)
    dead = holders(old)[0]

    kill(dead)
    assert node_state(dead)["status"] == "exited"

    assert old_id in tagfs.listed()
    tagfs("get", old_id, "-o", "copia.txt")
    assert (tagfs._workdir / "copia.txt").read_bytes() == old
    new = _content()
    tagfs.put("nuevo.txt", new)
    assert len(holders(new)) == COPIES


def test_a_node_keeps_its_contents_after_it_is_killed_and_restarted(tagfs):
    content = _content()
    tagfs.put("a.txt", content)
    node = holders(content)[0]

    kill(node)
    restore(node)

    assert node in holders(content)


def test_with_two_dead_nodes_and_one_the_meta_leader_everything_still_works(tagfs):
    old = _content()
    old_id = tagfs.put("viejo.txt", old, "antes")
    leader = _announce_put(_content())
    other = next(node for node in NODES if node != leader)

    kill(leader)
    kill(other)

    # Quedan 3 réplicas de meta: eligen otro líder y no se pierde ninguna ficha.
    # También queda al menos una de las 3 copias.
    assert old_id in tagfs.listed()
    tagfs("get", old_id, "-o", "copia.txt")
    assert (tagfs._workdir / "copia.txt").read_bytes() == old
    new = _content()
    new_id = tagfs.put("nuevo.txt", new)
    assert len(holders(new)) == COPIES
    tagfs("delete", old_id)

    # Los que vuelven se ponen al día: los 5 gateways ven lo mismo.
    restore()
    _wait_until_ready(tagfs)
    for node, gateway in GATEWAYS.items():
        listed = tagfs.listed(gateways=[gateway])
        assert new_id in listed and old_id not in listed, f"el gateway de {node} ve:\n{listed}"


def test_files_survive_when_every_node_is_killed_and_restarted(tagfs):
    content = _content()
    file_id = tagfs.put("a.txt", content, "cluster")

    # Las fichas están en el log de Raft de cada nodo, en su volumen.
    for node in NODES:
        kill(node)
    restore()
    _wait_until_ready(tagfs)

    assert file_id in tagfs("query", "cluster").stdout
    tagfs("get", file_id, "-o", "copia.txt")
    assert (tagfs._workdir / "copia.txt").read_bytes() == content


# --- Congelación ---------------------------------------------------------


def test_with_a_frozen_node_new_files_still_get_three_copies(tagfs):
    freeze("node2")
    assert node_state("node2")["status"] == "paused"

    content = _content()
    tagfs.put("a.txt", content, gateways=[GATEWAYS["node3"], GATEWAYS["node4"]])

    assert len([node for node in holders(content) if node != "node2"]) >= COPIES


def test_the_client_skips_a_frozen_gateway(tagfs):
    file_id = tagfs.put("a.txt", _content())
    freeze("node2")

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
    isolate("node4")
    assert not node_state("node4")["connected"]

    start = time.monotonic()
    listed = tagfs.listed(gateways=[GATEWAYS["node4"], GATEWAYS["node5"]])

    assert file_id in listed
    assert time.monotonic() - start < 15


def test_with_an_isolated_node_new_files_avoid_it(tagfs):
    isolate("node4")

    content = _content()
    tagfs.put("a.txt", content)

    found = holders(content)  # docker exec llega al contenedor aunque esté sin red
    assert "node4" not in found
    assert len(found) == COPIES


def test_restore_puts_every_node_back(tagfs):
    kill("node3")
    freeze("node2")
    isolate("node4")

    restore()

    for node in NODES:
        state = node_state(node)
        assert state["status"] == "running" and state["connected"], f"{node} no volvió: {state}"


# --- Reparación (A7) -----------------------------------------------------
#
# Cada nodo repara cada 10 s (REPAIR_EVERY), y la primera ronda es 10 s
# después de arrancar. Se espera hasta REPAIR_TIMEOUT a que la reparación
# termine: dos rondas y algo de margen.

REPAIR_TIMEOUT = 60


def _wait_for(condition, what, timeout=REPAIR_TIMEOUT):
    # Cada comprobación hace varios docker exec. Mirar cada 2 s y no cada 1 s
    # carga menos a Docker: con mucha carga, su DNS deja de encontrar a los
    # nodos y el cluster cree que están muertos.
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError(f"tras {timeout} s, {what}")
        time.sleep(2)


def _all_holdings() -> dict[str, int]:
    """Cuántos nodos guardan cada contenido, mirando cada store una sola vez."""
    count: dict[str, int] = {}
    for node in NODES:
        result = docker("exec", node, "ls", "/data/store", check=False)
        if result.returncode == 0:
            for key in result.stdout.split():
                count[key] = count.get(key, 0) + 1
    return count


def _live_holders(content: bytes, dead: str) -> list[str]:
    return [node for node in holders(content) if node != dead]


def test_after_a_node_dies_its_contents_get_back_to_three_copies(tagfs):
    content = _content()
    file_id = tagfs.put("a.txt", content)
    dead = holders(content)[0]

    kill(dead)

    _wait_for(lambda: len(_live_holders(content, dead)) == COPIES,
              f"el contenido sigue en {_live_holders(content, dead)}, sin sus 3 copias vivas")
    tagfs("get", file_id, "-o", "copia.txt")
    assert (tagfs._workdir / "copia.txt").read_bytes() == content
    logs = "".join(docker("logs", node, check=False).stderr for node in NODES if node != dead)
    assert "copia reparada" in logs


def test_a_node_whose_disk_was_wiped_gets_its_copies_back(tagfs):
    content = _content()
    tagfs.put("a.txt", content)
    wiped = holders(content)[0]

    # Como si el disco se hubiera estropeado: el nodo sigue vivo, pero vacío.
    # Se comprueba en el mismo comando: la reparación pasa cada 10 s y podría
    # devolver la copia antes de que holders() llegue a mirar.
    left = docker("exec", wiped, "sh", "-c", "rm -f /data/store/* && ls /data/store").stdout
    assert hashlib.sha256(content).hexdigest() not in left.split()

    _wait_for(lambda: wiped in holders(content), f"{wiped} no recuperó su copia")
    assert len(holders(content)) == COPIES


def test_when_the_dead_node_comes_back_the_extra_copy_is_removed(tagfs):
    content = _content()
    file_id = tagfs.put("a.txt", content)
    original = holders(content)
    dead = original[0]
    kill(dead)
    _wait_for(lambda: len(_live_holders(content, dead)) == COPIES, "no se repusieron las 3 copias")

    restore(dead)

    # Vuelve con su copia y por un momento hay 4. La limpieza borra la que hizo
    # la reparación: el nodo que volvió es otra vez uno de los 3 que le tocan.
    _wait_for(lambda: holders(content) == original,
              f"el contenido está en {holders(content)}; se esperaba en {original}", timeout=CLEANUP_TIMEOUT)
    tagfs("get", file_id, "-o", "copia.txt")
    assert (tagfs._workdir / "copia.txt").read_bytes() == content


# --- Limpieza (A8) -------------------------------------------------------
#
# Cada nodo limpia cada 15 s (CLEANUP_EVERY), y un contenido que nadie usa se
# borra cuando lleva 30 s así (ORPHAN_GRACE). Se espera hasta CLEANUP_TIMEOUT:
# el margen, varias rondas y algo de holgura.

# Con Docker muy cargado, alguna ronda ve a un nodo como muerto y tarda más en
# ponerse de acuerdo: se deja tiempo de sobra.
CLEANUP_TIMEOUT = 180
GRACE = 30
# Dos rondas y algo de holgura: si la limpieza fuera a borrar algo que no le
# toca, ya lo habría hecho.
ROUNDS = 2 * 15 + 10


def _key(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def _write_copy(node: str, content: bytes) -> None:
    """Guarda a mano una copia en el store de node, como si la hubiera dejado un put."""
    _run(["docker", "exec", "-i", node, "sh", "-c", f"cat > /data/store/{_key(content)}"], input=content.decode())


def _damage(node: str, content: bytes) -> None:
    """Estropea la copia de node: el nombre sigue siendo el hash, pero los bytes no."""
    docker("exec", node, "sh", "-c", f"printf danado > /data/store/{_key(content)}")


def _logs(*nodes: str) -> str:
    return "".join(docker("logs", node, check=False).stderr for node in nodes or NODES)


def _removed_by(content: bytes) -> set[str]:
    """Los nodos cuyo gateway escribió que borró una copia de ese contenido."""
    key, who = _key(content), set()
    for node in NODES:
        for line in _logs(node).splitlines():
            if key in line and "copia sobrante borrada" in line and '"process":"gateway"' in line:
                who.add(node)
    return who


def test_a_deleted_file_loses_its_content_in_every_store(tagfs):
    content = _content()
    file_id = tagfs.put("a.txt", content)
    where = holders(content)
    assert len(where) == COPIES

    tagfs("delete", file_id)

    # Antes del margen no se toca: podría ser un put que aún no ha terminado.
    # (Puede haber una copia de más si la reparación dio un nodo por muerto un
    # momento; lo que no puede pasar es que falte alguna.)
    time.sleep(GRACE - 10)
    assert set(where) <= set(holders(content)), "se borró antes de cumplir el margen"
    _wait_for(lambda: holders(content) == [], f"el contenido sigue en {holders(content)}", timeout=CLEANUP_TIMEOUT)
    # Lo borró un solo gateway, el responsable, aunque los 5 limpian.
    assert len(_removed_by(content)) == 1, f"lo borraron los gateways de {_removed_by(content)}"


def test_a_content_two_users_share_is_kept_when_one_deletes_it(tagfs, programs, tmp_path):
    # Los mismos bytes son el mismo contenido: los dos archivos lo comparten.
    other = Tagfs(programs / "tagfs", f"test{_next_user():02d}", tmp_path / "otro")
    (tmp_path / "otro").mkdir()
    content = _content()
    mine = tagfs.put("mio.txt", content)
    theirs = other.put("suyo.txt", content)
    where = holders(content)

    tagfs("delete", mine)
    # Más que el margen y dos rondas: si se fuera a borrar, ya se habría borrado.
    time.sleep(GRACE + ROUNDS)

    assert holders(content) == where
    other("get", theirs, "-o", "copia.txt")
    assert (tmp_path / "otro" / "copia.txt").read_bytes() == content


def test_no_live_file_loses_its_content_while_the_cleanup_works(tagfs):
    """Sube y borra archivos durante más de un minuto, y vuelve a subir bytes que
    se acaban de borrar: es justo lo que podría hacer que la limpieza borre un
    contenido en el mismo momento en que alguien empieza a usarlo."""
    live = {}  # id → bytes de los archivos que deben seguir existiendo
    deleted = []
    end = time.monotonic() + 75
    i = 0
    while time.monotonic() < end:
        content = _content()
        file_id = tagfs.put(f"f{i}.txt", content)
        tagfs("delete", file_id)
        deleted.append(content)
        # Uno que se borró hace un rato, quizá a punto de ser limpiado: se reutiliza.
        if len(deleted) > 3:
            again = deleted.pop(0)
            live[tagfs.put(f"otra-vez{i}.txt", again)] = again
        live[tagfs.put(f"vivo{i}.txt", _content())] = None
        i += 1
        time.sleep(2)

    # Que pasen otro margen y dos rondas más, por si algo quedaba a medias.
    time.sleep(GRACE + ROUNDS)
    assert live, "la prueba no llegó a crear archivos"

    # Lo importante: ningún archivo vivo perdió sus bytes.
    keys = {}
    for n, (file_id, expected) in enumerate(live.items()):
        tagfs("get", file_id, "-o", f"leido{n}.txt")
        data = (tagfs._workdir / f"leido{n}.txt").read_bytes()
        if expected is not None:
            assert data == expected, f"{file_id} no tiene sus bytes"
        keys[file_id] = _key(data)

    # Y con el tiempo, cada uno termina exactamente con sus 3 copias: ni menos
    # (la reparación repone) ni más (la limpieza quita las que sobran).
    def wrong():
        count = _all_holdings()
        return {file_id: count.get(key, 0) for file_id, key in keys.items() if count.get(key, 0) != COPIES}

    _wait_for(lambda: not wrong(), f"estos archivos no tienen 3 copias: {wrong()}", timeout=CLEANUP_TIMEOUT)


def test_without_a_majority_of_metas_nothing_is_removed(tagfs):
    content = _content()
    file_id = tagfs.put("a.txt", content)
    # Se congelan 3 nodos y quedan 2 que tienen el contenido.
    alive = holders(content)[:2]
    frozen = [node for node in NODES if node not in alive]
    tagfs("delete", file_id)

    for node in frozen:
        freeze(node)

    # Con 2 réplicas de 5 no hay mayoría: el meta no contesta, ni siquiera para
    # leer, porque no puede saber si lo que tiene está al día.
    assert tagfs("list", gateways=[GATEWAYS[node] for node in alive], check=False).returncode != 0
    # Sin el meta no se sabe qué está en uso: no se borra nada.
    time.sleep(GRACE + ROUNDS)
    left = holders(content)
    assert set(alive) <= set(left), f"lo tenían {alive} y queda en {left}: se borró sin poder preguntar al meta"
    assert "no se borra nada en esta ronda" in _logs(*alive)

    restore()
    _wait_for(lambda: holders(content) == [], f"con el meta de vuelta sigue en {holders(content)}",
              timeout=CLEANUP_TIMEOUT)


def test_an_extra_copy_is_kept_while_a_good_copy_is_damaged(tagfs):
    content = _content()
    file_id = tagfs.put("a.txt", content)
    good = holders(content)
    extra = next(node for node in NODES if node not in good)
    _write_copy(extra, content)
    # list solo ve nombres: la copia dañada parece buena. has la descubre.
    _damage(good[0], content)

    time.sleep(ROUNDS)
    assert extra in holders(content), "se borró la copia de más, que era una de las dos sanas que quedaban"
    assert "una de las buenas no" in _logs()

    _write_copy(good[0], content)  # se arregla: ahora la de más sí sobra
    _wait_for(lambda: holders(content) == good, f"está en {holders(content)}; se esperaba en {good}",
              timeout=CLEANUP_TIMEOUT)
    tagfs("get", file_id, "-o", "copia.txt")
    assert (tagfs._workdir / "copia.txt").read_bytes() == content


def test_an_orphan_that_cannot_be_read_is_not_removed(tagfs):
    content = _content()
    file_id = tagfs.put("a.txt", content)
    where = holders(content)
    for node in where:
        _damage(node, content)
    tagfs("delete", file_id)

    # Antes de borrar un huérfano se leen sus bytes, por si hubiera que
    # devolverlo. Si no se pueden leer, se deja.
    time.sleep(GRACE + ROUNDS)

    assert holders(content) == where
    assert "no se pudo leer un hu" in _logs()


def test_a_put_still_in_progress_is_kept_and_an_abandoned_one_is_removed(tagfs):
    # Un put a medias: dejó su aviso en el meta y sus bytes, pero aún no la ficha.
    in_progress = _content()
    _announce_put(in_progress)
    # Uno abandonado: sus bytes llegaron, pero ya no hay aviso ni ficha.
    abandoned = _content()
    for node in ["node2", "node3", "node4"]:
        _write_copy(node, in_progress)
        _write_copy(node, abandoned)

    _wait_for(lambda: holders(abandoned) == [], f"el abandonado sigue en {holders(abandoned)}",
              timeout=CLEANUP_TIMEOUT)
    # El aviso dura 10 minutos: mientras tanto, el de en curso no se toca. Puede
    # cambiar de nodos (la reparación lo lleva a los que le tocan), pero no se pierde.
    assert len(holders(in_progress)) >= COPIES, f"el put a medias quedó en {holders(in_progress)}"


def test_a_removal_that_fails_is_retried(tagfs):
    content = _content()
    file_id = tagfs.put("a.txt", content)
    good = holders(content)
    extra = next(node for node in NODES if node not in good)
    _write_copy(extra, content)
    # Sin permiso de escritura en la carpeta, el store de extra no puede borrar.
    docker("exec", "-u", "root", extra, "chmod", "a-w", "/data/store")
    try:
        time.sleep(ROUNDS)
        assert extra in holders(content)
        assert "borrado fallido" in _logs()
    finally:
        docker("exec", "-u", "root", extra, "chmod", "u+w", "/data/store")

    _wait_for(lambda: holders(content) == good, f"está en {holders(content)}; se esperaba en {good}",
              timeout=CLEANUP_TIMEOUT)
    tagfs("get", file_id, "-o", "copia.txt")
    assert (tagfs._workdir / "copia.txt").read_bytes() == content


def test_an_isolated_node_that_comes_back_ends_with_three_copies(tagfs):
    content = _content()
    file_id = tagfs.put("a.txt", content)
    original = holders(content)
    isolated = original[0]

    # Aislado, su gateway sigue limpiando, pero solo se ve a sí mismo y no
    # llega al meta: no debe borrar nada. Los demás reponen la copia.
    isolate(isolated)
    _wait_for(lambda: len(_live_holders(content, isolated)) == COPIES, "no se repusieron las 3 copias")
    assert isolated in holders(content), "el nodo aislado borró su copia"

    restore(isolated)
    _wait_for(lambda: holders(content) == original, f"está en {holders(content)}; se esperaba en {original}",
              timeout=CLEANUP_TIMEOUT)
    tagfs("get", file_id, "-o", "copia.txt")
    assert (tagfs._workdir / "copia.txt").read_bytes() == content


# --- Debe ser la última: deja el meta vacío -----------------------------


def test_when_every_meta_loses_its_disk_the_cleanup_removes_nothing(tagfs):
    contents = [_content() for _ in range(12)]
    for i, content in enumerate(contents):
        tagfs.put(f"f{i}.txt", content)

    # Con el log de Raft borrado en los 5 nodos, el meta vuelve vacío y dice que
    # no se usa nada. Si la limpieza le creyera, lo borraría todo. El log se
    # borra con los nodos apagados, desde un contenedor que usa sus volúmenes.
    for node in NODES:
        kill(node)
    for node in NODES:
        docker("run", "--rm", "--volumes-from", node, "--entrypoint", "rm", NODE_IMAGE, "-rf", "/data/raft")
    restore()
    _wait_until_ready(tagfs)
    assert "f0.txt" not in tagfs.listed(), "el meta no volvió vacío: la prueba no comprueba nada"
    time.sleep(GRACE + ROUNDS)

    for i, content in enumerate(contents):
        assert len(holders(content)) >= COPIES, f"f{i} quedó en {holders(content)}"
    assert "parecen hu" in _logs() and "demasiados contenidos" in _logs()

"""Enciende y apaga el sistema nativo: varios stores, meta y un gateway."""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import time
from pathlib import Path

from native_client import NativeClient

NATIVE_DIR = Path(__file__).parents[2] / "native"
START_TIMEOUT = 15.0

# Usuarios de prueba de users.json: test01 a test40, todos con la contraseña "test".
USERS_FILE = Path(__file__).parent / "users.json"
TEST_USERS = [f"test{i:02d}" for i in range(1, 41)]
TEST_PASSWORD = "test"


def build_programs(target: Path) -> Path:
    """Compila los programas de native/cmd en la carpeta target y la devuelve."""
    go = shutil.which("go")
    if go is None:
        raise RuntimeError("No se encuentra Go. Instálalo o añádelo al PATH para probar el sistema nativo.")
    result = subprocess.run(
        [go, "build", "-o", f"{target}{os.sep}", "./cmd/..."],
        cwd=NATIVE_DIR,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    if result.returncode != 0:
        raise RuntimeError(f"El sistema nativo no compila:\n{result.stderr}")
    return target


class NativeSystem:
    """Un sistema con stores stores, meta y un gateway. Guarda datos y registros
    en directory. Cada store se llama como su nodo: nodo1, nodo2…

    Se usa con `with`, que lo enciende y lo apaga siempre, también si algo falla.
    """

    def __init__(self, programs: Path, directory: Path, *, stores: int = 3) -> None:
        self._programs = programs
        self._directory = directory
        self._processes: dict[str, subprocess.Popen] = {}
        self.stores = [f"nodo{i}" for i in range(1, stores + 1)]
        # Los stores van primero: el gateway necesita que ya estén encendidos.
        names = [*self.stores, "meta", "gateway"]
        self._addresses = dict(zip(names, _free_addresses(len(names))))
        self.url = f"http://{self._addresses['gateway']}"
        store_list = ",".join(f"{node}=http://{self._addresses[node]}" for node in self.stores)
        self._options = {node: ["-data", str(self.data_dir(node))] for node in self.stores}
        self._options["meta"] = ["-data", str(self._directory / "data" / "meta")]
        self._options["gateway"] = [
            "-meta", f"http://{self._addresses['meta']}",
            "-stores", store_list,
            "-copies", str(min(3, stores)),
            "-users", str(USERS_FILE),
        ]

    def __enter__(self) -> NativeSystem:
        try:
            for name in self._addresses:
                self.start(name)
        except BaseException:
            self.stop_all()
            raise
        return self

    def __exit__(self, *error: object) -> None:
        self.stop_all()

    def client(self, user: str, password: str = TEST_PASSWORD) -> NativeClient:
        return NativeClient(self.url, user, password)

    def data_dir(self, node: str) -> Path:
        """Carpeta donde guarda los contenidos el store de ese nodo."""
        return self._directory / "data" / node

    def start(self, name: str) -> None:
        """Enciende un proceso y espera a que atienda peticiones."""
        if name in self._processes:
            raise RuntimeError(f"{name} ya está encendido")
        program = "store" if name in self.stores else name
        command = [str(self._programs / program), "-addr", self._addresses[name], *self._options[name]]
        with open(self._log_path(name), "ab") as log:  # al reiniciar, sigue el mismo registro
            process = subprocess.Popen(command, stdout=log, stderr=log)
        self._processes[name] = process

        deadline = time.monotonic() + START_TIMEOUT
        while not _is_listening(self._addresses[name]):
            if process.poll() is not None:
                raise RuntimeError(f"{name} se apagó al arrancar:\n{self.log(name)}")
            if time.monotonic() > deadline:
                raise RuntimeError(f"{name} no contesta tras {START_TIMEOUT} s:\n{self.log(name)}")
            time.sleep(0.02)

    def kill(self, name: str) -> None:
        """Mata un proceso de golpe, sin dejarle terminar nada."""
        process = self._processes.pop(name)
        process.kill()
        process.wait()

    def stop_all(self) -> None:
        for name in list(self._processes):
            self.kill(name)

    def log(self, name: str) -> str:
        """Devuelve lo que el proceso ha escrito en su registro."""
        path = self._log_path(name)
        return path.read_text(encoding="utf-8", errors="replace") if path.exists() else ""

    def _log_path(self, name: str) -> Path:
        return self._directory / f"{name}.log"


def _free_addresses(count: int) -> list[str]:
    # Se reservan todos antes de soltar ninguno, para que no se repitan.
    sockets = [socket.socket() for _ in range(count)]
    try:
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        return [f"127.0.0.1:{sock.getsockname()[1]}" for sock in sockets]
    finally:
        for sock in sockets:
            sock.close()


def _is_listening(address: str) -> bool:
    host, port = address.split(":")
    try:
        with socket.create_connection((host, int(port)), timeout=0.2):
            return True
    except OSError:
        return False

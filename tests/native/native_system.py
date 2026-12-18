"""Enciende y apaga un nodo nativo completo: store, meta y gateway."""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import time
from pathlib import Path

NATIVE_DIR = Path(__file__).parents[2] / "native"
START_TIMEOUT = 15.0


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
    """Un nodo con los tres procesos. Guarda datos y registros en directory.

    Se usa con `with`, que lo enciende y lo apaga siempre, también si algo falla.
    """

    def __init__(self, programs: Path, directory: Path) -> None:
        self._programs = programs
        self._directory = directory
        self._processes: dict[str, subprocess.Popen] = {}
        store, meta, gateway = _free_addresses(3)
        self.url = f"http://{gateway}"
        self._addresses = {"store": store, "meta": meta, "gateway": gateway}
        self._options = {
            "store": ["-data", str(directory / "data")],
            "meta": [],
            "gateway": ["-meta", f"http://{meta}", "-store", f"http://{store}"],
        }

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

    def start(self, name: str) -> None:
        """Enciende un proceso y espera a que atienda peticiones."""
        if name in self._processes:
            raise RuntimeError(f"{name} ya está encendido")
        command = [str(self._programs / name), "-addr", self._addresses[name], *self._options[name]]
        with open(self._log_path(name), "ab") as log:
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

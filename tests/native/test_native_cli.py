"""El programa tagfs (cliente Go de terminal) contra el sistema nativo de verdad."""

from __future__ import annotations

import os
import subprocess

import pytest
from native_system import TEST_PASSWORD

TIMEOUT = 60


@pytest.fixture
def user(unused_users):
    """Un usuario que ninguna otra prueba ha usado: su sistema está vacío."""
    name = next(unused_users, None)
    if name is None:
        raise RuntimeError("Se acabaron los usuarios de users.json: hay que añadir más")
    return name


@pytest.fixture
def tagfs(programs, shared_system, user, tmp_path):
    """Ejecuta tagfs como ese usuario y devuelve el proceso terminado.

    gateways cambia la lista de gateways; password=None quita TAGFS_PASSWORD;
    stdin es lo que se escribe en el programa (por ejemplo, en una sesión).
    """

    def run(*args, gateways=None, password=TEST_PASSWORD, stdin=""):
        env = {**os.environ, "TAGFS_GATEWAYS": gateways or shared_system.url, "TAGFS_USER": user}
        env.pop("TAGFS_PASSWORD", None)
        if password is not None:
            env["TAGFS_PASSWORD"] = password
        return subprocess.run(
            [str(programs / "tagfs"), *args],
            input=stdin,
            capture_output=True,
            text=True,
            encoding="utf-8",
            env=env,
            cwd=tmp_path,
            timeout=TIMEOUT,
        )

    return run


def _ok(result):
    assert result.returncode == 0, f"código {result.returncode}\n{result.stdout}\n{result.stderr}"
    return result.stdout


def test_put_get_and_query_with_the_real_system(tagfs, tmp_path):
    (tmp_path / "foto.jpg").write_bytes(b"bytes de la foto")

    file_id = _ok(tagfs("put", "foto.jpg", "-tags", "playa,2026")).strip()
    _ok(tagfs("get", file_id, "-o", "copia.jpg"))

    assert (tmp_path / "copia.jpg").read_bytes() == b"bytes de la foto"
    assert file_id in _ok(tagfs("query", "playa", "AND", "NOT", "2025"))
    assert "foto.jpg" in _ok(tagfs("list"))


def test_tags_rename_and_delete(tagfs, tmp_path):
    (tmp_path / "a.txt").write_text("hola")
    file_id = _ok(tagfs("put", "a.txt")).strip()

    assert "versión 2" in _ok(tagfs("tag", file_id, "doc", "urgente"))
    assert "versión 3" in _ok(tagfs("untag", file_id, "urgente"))
    assert "b.txt" in _ok(tagfs("rename", file_id, "b.txt"))
    assert file_id in _ok(tagfs("query", "doc"))
    _ok(tagfs("delete", file_id))

    assert "no tienes archivos" in _ok(tagfs("list"))


def test_the_same_request_id_does_not_create_a_second_file(tagfs, tmp_path):
    (tmp_path / "a.txt").write_text("hola")

    first = _ok(tagfs("put", "a.txt", "-request-id", "cli-repetido-1")).strip()
    again = _ok(tagfs("put", "a.txt", "-request-id", "cli-repetido-1")).strip()

    assert first == again
    assert _ok(tagfs("list")).count("a.txt") == 1


def test_a_dead_gateway_in_the_list_is_skipped(tagfs, shared_system, free_address):
    result = tagfs("check", gateways=f"{free_address},{shared_system.url}")

    assert result.returncode == 0, result.stderr


def test_a_wrong_password_is_refused(tagfs):
    result = tagfs("check", password="mala")

    assert result.returncode == 1
    assert "Usuario o contraseña incorrectos" in result.stderr


def test_a_command_needs_TAGFS_PASSWORD(tagfs):
    result = tagfs("check", password=None)

    assert result.returncode == 2
    assert "TAGFS_PASSWORD" in result.stderr


def test_an_interactive_session(tagfs, user, tmp_path):
    (tmp_path / "foto.jpg").write_text("hola")
    typed = "\n".join(
        ["list", f"login {user}", TEST_PASSWORD, "put foto.jpg -tags playa", 'query "playa OR video"', "logout", "list", "exit", ""]
    )

    result = tagfs("shell", password=None, stdin=typed)

    assert result.returncode == 0, result.stderr
    assert f"Sesión iniciada como {user}." in result.stdout
    assert "foto.jpg" in result.stdout
    assert f"Sesión de {user} cerrada." in result.stdout
    assert result.stderr.count("Primero inicia sesión con login.") == 2
    assert TEST_PASSWORD not in result.stdout.replace(user, "")


@pytest.fixture
def free_address():
    """Una dirección en la que no escucha nadie."""
    import socket

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{sock.getsockname()[1]}"

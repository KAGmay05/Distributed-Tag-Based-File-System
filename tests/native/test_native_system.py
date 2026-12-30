"""Comprueba que las pruebas pueden encender, apagar y romper el sistema nativo."""

import hashlib
import socket

import pytest
from native_system import NativeSystem

from tagfs.model import FileNotFound, ServiceUnavailable


def copies_of(system, content):
    key = hashlib.sha256(content).hexdigest()
    return [node for node in system.stores if (system.data_dir(node) / key).exists()]


def test_a_file_goes_through_every_program(system):
    gateway = system.client("test01")
    file_id = gateway.put("foto.jpg", b"hola", {"Playa"})

    assert gateway.get(file_id) == ("foto.jpg", b"hola", {"playa"}, 1)
    assert copies_of(system, b"hola") == system.stores
    assert file_id in system.log("gateway")


def test_another_system_does_not_share_anything(system, programs, tmp_path):
    file_id = system.client("test01").put("a.txt", b"x")
    directory = tmp_path / "otro"
    directory.mkdir()

    with NativeSystem(programs, directory) as other:
        with pytest.raises(FileNotFound):
            other.client("test01").get(file_id)


def test_content_survives_restarting_every_store(system):
    gateway = system.client("test01")
    file_id = gateway.put("foto.jpg", b"hola")

    for node in system.stores:
        system.kill(node)
    for node in system.stores:
        system.start(node)

    assert gateway.get(file_id).content == b"hola"


def test_a_file_can_be_read_with_one_store_down(system):
    gateway = system.client("test01")
    file_id = gateway.put("foto.jpg", b"hola")

    system.kill(system.stores[0])

    assert gateway.get(file_id).content == b"hola"


def test_a_dead_meta_gives_service_unavailable(system):
    system.kill("meta")

    with pytest.raises(ServiceUnavailable):
        system.client("test01").put("foto.jpg", b"hola")


def test_everything_is_off_at_the_end_even_after_an_error(programs, tmp_path):
    with pytest.raises(ZeroDivisionError):
        with NativeSystem(programs, tmp_path) as running:
            addresses = list(running._addresses.values())
            raise ZeroDivisionError

    for address in addresses:
        host, port = address.split(":")
        with pytest.raises(OSError):
            socket.create_connection((host, int(port)), timeout=0.2)


def test_a_program_that_cannot_start_says_why(programs, tmp_path):
    (tmp_path / "data").write_text("esto es un archivo, no una carpeta")

    with pytest.raises(RuntimeError, match="no se pudo abrir el almacén"):
        with NativeSystem(programs, tmp_path):
            pass

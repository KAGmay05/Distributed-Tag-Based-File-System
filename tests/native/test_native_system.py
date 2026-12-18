"""Comprueba que las pruebas pueden encender, apagar y romper el sistema nativo."""

import socket

import pytest
from native_client import NativeClient
from native_system import NativeSystem

from tagfs.model import FileNotFound, ServiceUnavailable


def test_a_file_goes_through_the_three_programs(system, gateway):
    file_id = gateway.put("foto.jpg", b"hola", {"Playa"})

    assert gateway.get(file_id) == ("foto.jpg", b"hola", {"playa"}, 1)
    assert file_id in system.log("gateway")


def test_each_system_starts_empty(programs, tmp_path, gateway):
    file_id = gateway.put("a.txt", b"x")
    directory = tmp_path / "otro"
    directory.mkdir()

    with NativeSystem(programs, directory) as other:
        with pytest.raises(FileNotFound):
            NativeClient(other.url).get(file_id)


def test_content_survives_killing_the_store(system, gateway):
    file_id = gateway.put("foto.jpg", b"hola")

    system.kill("store")
    system.start("store")

    assert gateway.get(file_id).content == b"hola"


def test_a_dead_meta_gives_service_unavailable(system, gateway):
    system.kill("meta")

    with pytest.raises(ServiceUnavailable):
        gateway.put("foto.jpg", b"hola")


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

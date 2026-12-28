"""Prueba el cliente Python con un gateway falso, sin necesitar Go."""

import json
import re
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest
from native_client import ERRORS, InvalidTag, NativeClient, ServiceUnavailable, Unauthorized, UnknownOperation

ROOT = Path(__file__).parents[2]


class FakeGateway:
    """Contesta siempre lo mismo y recuerda las peticiones que recibe."""

    def __init__(self):
        self.requests = []
        self.headers = []
        self.status, self.body, self.delay = 200, b"{}", 0.0
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                raw = self.rfile.read(int(self.headers["Content-Length"]))
                fake.requests.append((self.path, json.loads(raw)))
                fake.headers.append(dict(self.headers))
                time.sleep(fake.delay)
                try:
                    self.send_response(fake.status)
                    self.send_header("Content-Length", str(len(fake.body)))
                    self.end_headers()
                    self.wfile.write(fake.body)
                except ConnectionError:
                    pass  # el cliente se cansó de esperar

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, args=(0.01,), daemon=True).start()

    def answer(self, status, body):
        self.status = status
        self.body = body if isinstance(body, bytes) else json.dumps(body).encode()

    def close(self):
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def fake():
    gateway = FakeGateway()
    yield gateway
    gateway.close()


def test_put_sends_the_file_and_returns_its_id(fake):
    fake.answer(200, {"file_id": "f1"})

    assert NativeClient(fake.url, "ana", "secreta").put("foto.jpg", b"hola", {"Playa"}, request_id="r1") == "f1"
    assert fake.requests == [
        ("/files/put", {"request_id": "r1", "name": "foto.jpg", "tags": ["Playa"], "content": "aG9sYQ=="})
    ]


def test_each_put_has_its_own_request_id(fake):
    fake.answer(200, {"file_id": "f1"})
    client = NativeClient(fake.url, "ana", "secreta")
    client.put("a", b"")
    client.put("a", b"")

    first, second = (body["request_id"] for _, body in fake.requests)
    assert first and second and first != second


def test_get_returns_the_file_with_python_types(fake):
    fake.answer(200, {"name": "foto.jpg", "content": "aG9sYQ==", "tags": ["playa"], "version": 1})

    assert NativeClient(fake.url, "ana", "secreta").get("f1") == ("foto.jpg", b"hola", {"playa"}, 1)
    assert fake.requests == [("/files/get", {"file_id": "f1"})]


FILES = {"files": [{"file_id": "f1", "name": "a.txt", "tags": ["doc"], "version": 2}]}

# Cada operación: cómo se llama, qué se envía, qué contesta el gateway y qué devuelve.
CHANGES = [
    (lambda c, **r: c.add_tags("f1", {"b", "a"}, **r), "/files/add-tags", {"file_id": "f1", "tags": ["a", "b"]}, {"version": 2}, 2),
    (lambda c, **r: c.remove_tags("f1", {"a"}, **r), "/files/remove-tags", {"file_id": "f1", "tags": ["a"]}, {"version": 2}, 2),
    (lambda c, **r: c.rename("f1", "b.txt", **r), "/files/rename", {"file_id": "f1", "name": "b.txt"}, {"version": 2}, 2),
    (lambda c, **r: c.delete("f1", **r), "/files/delete", {"file_id": "f1"}, {"version": 2}, None),
    (lambda c, **r: c.delete_by_query("doc", **r), "/files/delete-by-query", {"query": "doc"}, {"done": {"f1": 2}}, ({"f1": 2}, [])),
    (lambda c, **r: c.add_tags_by_query("doc", {"a"}, **r), "/files/add-tags-by-query", {"query": "doc", "tags": ["a"]}, {"done": {}}, ({}, [])),
    (lambda c, **r: c.remove_tags_by_query("doc", {"a"}, **r), "/files/remove-tags-by-query", {"query": "doc", "tags": ["a"]}, {"done": {"f1": 2}}, ({"f1": 2}, [])),
]
READS = [
    (lambda c: c.query("doc"), "/files/query", {"query": "doc"}, FILES, ["f1"]),
    (lambda c: c.list("doc"), "/files/list", {"query": "doc"}, FILES, [("f1", "a.txt", {"doc"}, 2)]),
    (lambda c: c.list(), "/files/list", {}, FILES, [("f1", "a.txt", {"doc"}, 2)]),
    (lambda c: c.list(""), "/files/list", {"query": ""}, FILES, [("f1", "a.txt", {"doc"}, 2)]),
]


@pytest.mark.parametrize("call, path, body, answer, result", CHANGES, ids=[c[1] for c in CHANGES])
def test_each_change(fake, call, path, body, answer, result):
    fake.answer(200, answer)
    client = NativeClient(fake.url, "ana", "secreta")

    assert call(client, request_id="r1") == result
    assert fake.requests == [(path, {"request_id": "r1", **body})]

    call(client)
    call(client)
    ids = [sent["request_id"] for _, sent in fake.requests]
    assert all(ids) and len(set(ids)) == 3


@pytest.mark.parametrize("call, path, body, answer, result", READS)
def test_each_read(fake, call, path, body, answer, result):
    fake.answer(200, answer)

    assert call(NativeClient(fake.url, "ana", "secreta")) == result
    assert fake.requests == [(path, body)]


def test_every_request_carries_the_user_in_a_header_and_not_in_the_body(fake):
    fake.answer(200, {"file_id": "f1"})
    NativeClient(fake.url, "ana", "secreta").put("a.txt", b"x")

    # base64 de "ana:secreta"
    assert fake.headers[0]["Authorization"] == "Basic YW5hOnNlY3JldGE="
    assert "user" not in fake.requests[0][1]


def test_check_returns_the_name_of_the_user(fake):
    fake.answer(200, {"user": "ana"})

    assert NativeClient(fake.url, "ana", "secreta").check() == "ana"
    assert fake.requests == [("/auth/check", {})]


def test_a_wrong_password_is_unauthorized(fake):
    fake.answer(401, {"error": "Unauthorized", "message": "usuario o contraseña incorrectos"})

    with pytest.raises(Unauthorized):
        NativeClient(fake.url, "ana", "mala").check()


def test_an_address_the_gateway_does_not_have_is_an_unknown_operation(fake):
    fake.answer(404, b"404 page not found\n")

    with pytest.raises(UnknownOperation):
        NativeClient(fake.url, "ana", "secreta").list()


@pytest.mark.parametrize("name", ERRORS)
def test_each_contract_error_is_its_own_exception(fake, name):
    fake.answer(400, {"error": name, "message": "lo que pasó"})

    with pytest.raises(ERRORS[name], match="lo que pasó"):
        NativeClient(fake.url, "ana", "secreta").get("f1")


def test_every_error_of_the_go_api_has_an_exception():
    source = (ROOT / "native/internal/api/errors.go").read_text(encoding="utf-8")
    names = set(re.findall(r'^(?:const)?\s*\w+\s*= "(\w+)"', source, re.MULTILINE))

    assert names == set(ERRORS)


@pytest.mark.parametrize("status, body", [(500, b"ups"), (500, {"error": "Raro"}), (200, b"no es json"), (200, b"[]")])
def test_an_answer_outside_the_contract_is_service_unavailable(fake, status, body):
    fake.answer(status, body)

    with pytest.raises(ServiceUnavailable):
        NativeClient(fake.url, "ana", "secreta").get("f1")


def test_a_gateway_that_is_too_slow_is_service_unavailable(fake):
    fake.delay = 0.5
    with pytest.raises(ServiceUnavailable):
        NativeClient(fake.url, "ana", "secreta", timeout=0.1).get("f1")


def test_a_gateway_that_is_down_is_service_unavailable():
    gateway = FakeGateway()
    gateway.close()
    with pytest.raises(ServiceUnavailable):
        NativeClient(gateway.url, "ana", "secreta").get("f1")


def test_wrong_types_are_rejected_without_sending_anything(fake):
    client = NativeClient(fake.url, "ana", "secreta")

    for name in [None, 7, b"a.txt"]:
        with pytest.raises(TypeError):
            client.put(name, b"x")
        with pytest.raises(TypeError):
            client.rename("f1", name)
    with pytest.raises(TypeError):
        client.put("a.txt", "texto")
    for tags in ["foto", [7]]:
        with pytest.raises(InvalidTag):
            client.put("a.txt", b"x", tags)
        with pytest.raises(InvalidTag):
            client.add_tags("f1", tags)
        with pytest.raises(InvalidTag):
            client.remove_tags_by_query("doc", tags)
    assert fake.requests == []


def test_the_client_does_not_need_ray():
    code = "import sys, native_client; sys.exit('ray' in sys.modules or 'tagfs.gateway' in sys.modules)"
    env_path = [str(ROOT / "src"), str(Path(__file__).parent)]
    result = subprocess.run([sys.executable, "-c", f"import sys; sys.path[:0] = {env_path!r}; {code}"])
    assert result.returncode == 0

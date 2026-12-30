"""Cliente Python del sistema nativo: habla por HTTP con un gateway en Go.

Tiene los mismos métodos, resultados y errores que el Gateway de la Fase 1, para
poder pasarle el mismo contrato. No importa tagfs.gateway, que depende de Ray.
"""

from __future__ import annotations

import base64
import http.client
import json
import urllib.error
import urllib.request
import uuid
from typing import Any, Iterable, NamedTuple

from tagfs.content import ContentCorrupted, ContentNotFound, StorageUnavailable
from tagfs.model import (
    BulkResult,
    FileId,
    FileIdConflict,
    FileInfo,
    FileNotFound,
    InvalidQuery,
    InvalidTag,
    ServiceUnavailable,
    TagFSError,
)

# Un poco más que los 30 s del gateway, para recibir su error y no cortar antes.
DEFAULT_TIMEOUT = 35.0


class Unauthorized(TagFSError):
    """El usuario no existe o la contraseña no es la suya."""


class InvalidRequest(TagFSError):
    """El gateway no entendió la petición."""


class IntentExpired(TagFSError):
    """Los bytes tardaron demasiado en subir y el aviso del put caducó."""


class UnknownOperation(TagFSError):
    """El gateway no tiene esa dirección: la operación aún no está hecha."""


# Nombre de cada error en native/internal/api/errors.go y su excepción.
ERRORS = {
    "FileNotFound": FileNotFound,
    "FileIdConflict": FileIdConflict,
    "InvalidTag": InvalidTag,
    "InvalidQuery": InvalidQuery,
    "ServiceUnavailable": ServiceUnavailable,
    "IntentExpired": IntentExpired,
    "ContentNotFound": ContentNotFound,
    "ContentCorrupted": ContentCorrupted,
    "StorageUnavailable": StorageUnavailable,
    "InvalidRequest": InvalidRequest,
    "Unauthorized": Unauthorized,
    # Solo entre meta y el gateway: el gateway busca al líder y nunca lo devuelve.
    "NotLeader": ServiceUnavailable,
}


class StoredFile(NamedTuple):
    """Archivo completo tal como lo recibe el cliente."""

    name: str
    content: bytes
    tags: frozenset[str]
    version: int


class NativeClient:
    """Un cliente de un gateway, con el usuario que hace las peticiones.

    Todo cambio acepta request_id. Para reintentar uno que quizá se hizo, hay que
    repetir el mismo; si no se da, cada llamada usa uno nuevo.
    """

    def __init__(self, base_url: str, user: str, password: str, *, timeout: float = DEFAULT_TIMEOUT) -> None:
        self._base_url = base_url.rstrip("/")
        # Basic Auth: el usuario y la contraseña van en una cabecera, nunca en el cuerpo.
        credentials = base64.b64encode(f"{user}:{password}".encode("utf-8")).decode("ascii")
        self._authorization = f"Basic {credentials}"
        self._timeout = timeout
        # Sin proxies: los del sistema no sirven para llegar a los nodos.
        self._opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def put(
        self,
        name: str,
        content: bytes,
        tags: Iterable[str] = (),
        *,
        request_id: str | None = None,
    ) -> FileId:
        """Crea un archivo y devuelve su ID."""
        _check_name(name)
        if not isinstance(content, bytes):
            raise TypeError(f"El contenido debe ser bytes, no {type(content).__name__}")
        encoded = base64.b64encode(content).decode("ascii")
        return self._change(
            "/files/put", request_id, name=name, tags=_tag_list(tags), content=encoded
        )["file_id"]

    def check(self) -> str:
        """Devuelve el nombre del usuario si la contraseña es correcta."""
        return self._call("/auth/check", {})["user"]

    def get(self, file_id: FileId) -> StoredFile:
        answer = self._call("/files/get", {"file_id": file_id})
        return StoredFile(
            answer["name"],
            base64.b64decode(answer["content"]),
            frozenset(answer["tags"]),
            answer["version"],
        )

    def add_tags(self, file_id: FileId, tags: Iterable[str], *, request_id: str | None = None) -> int:
        """Agrega etiquetas y devuelve la versión resultante."""
        return self._change("/files/add-tags", request_id, file_id=file_id, tags=_tag_list(tags))["version"]

    def remove_tags(self, file_id: FileId, tags: Iterable[str], *, request_id: str | None = None) -> int:
        """Quita etiquetas y devuelve la versión resultante."""
        return self._change("/files/remove-tags", request_id, file_id=file_id, tags=_tag_list(tags))["version"]

    def rename(self, file_id: FileId, new_name: str, *, request_id: str | None = None) -> int:
        """Cambia el nombre y devuelve la versión resultante."""
        _check_name(new_name)
        return self._change("/files/rename", request_id, file_id=file_id, name=new_name)["version"]

    def delete(self, file_id: FileId, *, request_id: str | None = None) -> None:
        self._change("/files/delete", request_id, file_id=file_id)

    def query(self, expr: str) -> list[FileId]:
        """Devuelve los IDs de los archivos que cumplen la consulta."""
        return [file["file_id"] for file in self._call("/files/query", {"query": expr})["files"]]

    def list(self, expr: str | None = None) -> list[FileInfo]:
        """Describe los archivos que cumplen la consulta; sin consulta, todos."""
        # Una consulta vacía es un error, así que no es lo mismo que no enviarla.
        body = {} if expr is None else {"query": expr}
        return [
            FileInfo(file["file_id"], file["name"], frozenset(file["tags"]), file["version"])
            for file in self._call("/files/list", body)["files"]
        ]

    def delete_by_query(self, expr: str, *, request_id: str | None = None) -> BulkResult:
        return self._change_by_query("/files/delete-by-query", request_id, query=expr)

    def add_tags_by_query(
        self, expr: str, tags: Iterable[str], *, request_id: str | None = None
    ) -> BulkResult:
        return self._change_by_query("/files/add-tags-by-query", request_id, query=expr, tags=_tag_list(tags))

    def remove_tags_by_query(
        self, expr: str, tags: Iterable[str], *, request_id: str | None = None
    ) -> BulkResult:
        return self._change_by_query("/files/remove-tags-by-query", request_id, query=expr, tags=_tag_list(tags))

    def _change_by_query(self, path: str, request_id: str | None, **body: Any) -> BulkResult:
        # En la Fase 1, unknown eran los archivos de los shards que no respondían.
        # Aquí meta hace el cambio entero o no lo hace, así que siempre está vacío.
        return BulkResult(self._change(path, request_id, **body)["done"], [])

    def _change(self, path: str, request_id: str | None, **body: Any) -> dict[str, Any]:
        return self._call(path, {"request_id": request_id or uuid.uuid4().hex, **body})

    def _call(self, path: str, body: dict[str, Any]) -> dict[str, Any]:
        """Envía una petición y devuelve la respuesta o lanza el error del contrato."""
        request = urllib.request.Request(
            self._base_url + path,
            data=json.dumps(body).encode("utf-8"),
            headers={"Content-Type": "application/json", "Authorization": self._authorization},
        )
        try:
            try:
                with self._opener.open(request, timeout=self._timeout) as response:
                    status, raw = response.status, response.read()
            except urllib.error.HTTPError as error:
                with error:
                    status, raw = error.code, error.read()
        except (OSError, http.client.HTTPException) as error:
            raise ServiceUnavailable(f"El gateway no respondió a {path}: {error}") from error

        try:
            answer = json.loads(raw)
        except ValueError:
            answer = None
        if status == 200 and isinstance(answer, dict):
            return answer
        if isinstance(answer, dict) and answer.get("error") in ERRORS:
            raise ERRORS[answer["error"]](answer.get("message", ""))
        if status == 404:
            raise UnknownOperation(f"El gateway no tiene {path}")
        raise ServiceUnavailable(f"Respuesta {status} fuera del contrato a {path}: {raw[:200]!r}")


def _check_name(name: str) -> None:
    if not isinstance(name, str):
        raise TypeError(f"El nombre debe ser texto, no {type(name).__name__}")


def _tag_list(tags: Iterable[str]) -> list[str]:
    """Comprueba solo los tipos. Si una etiqueta es válida lo decide el servidor."""
    if isinstance(tags, str):
        raise InvalidTag(f"Se espera un conjunto de etiquetas, no un texto: {tags!r}")
    result = list(tags)
    for tag in result:
        if not isinstance(tag, str):
            raise InvalidTag(f"Una etiqueta debe ser texto: {tag!r}")
    return sorted(result)

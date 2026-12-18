"""Ejecuta el contrato de la Fase 1 sobre el sistema nativo, sin cambiarlo.

El fixture `gateway` está en conftest.py. Cada prueba recibe un sistema nuevo y
vacío.
"""

import pytest
from gateway_contract import GatewayContract
from native_client import UnknownOperation

# Pruebas que solo usan operaciones que el gateway ya tiene. Las demás se ejecutan también,
# pero se espera que fallen. Cuando una empiece a pasar, pytest la marcará como
# fallo (strict) para recordarnos que hay que añadirla aquí.
READY = {"test_put_and_get_round_trip"}


class TestNativeSystem(GatewayContract):
    @pytest.fixture(autouse=True)
    def expect_pending_to_fail(self, request):
        if request.node.name not in READY:
            request.node.add_marker(
                # raises: un fallo por otro motivo es un error de verdad.
                pytest.mark.xfail(raises=UnknownOperation, strict=True, reason="operación pendiente")
            )

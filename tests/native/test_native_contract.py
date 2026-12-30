"""Ejecuta el contrato de la Fase 1 sobre el sistema nativo, sin cambiarlo.

El fixture `gateway` está en conftest.py: cada prueba entra con un usuario que
no ha subido nada, así que ve el sistema vacío.
"""

from gateway_contract import GatewayContract


class TestNativeSystem(GatewayContract):
    pass

import pytest
from native_client import NativeClient
from native_system import NativeSystem, build_programs


@pytest.fixture(scope="session")
def programs(tmp_path_factory):
    """Los programas de Go, compilados una sola vez para todas las pruebas."""
    return build_programs(tmp_path_factory.mktemp("programs"))


@pytest.fixture
def system(programs, tmp_path):
    """Un sistema nuevo y vacío para cada prueba."""
    with NativeSystem(programs, tmp_path) as running:
        yield running
        # pytest solo lo enseña si la prueba falla.
        for name in ("gateway", "meta", "store"):
            print(f"--- registro de {name} ---\n{running.log(name)}")


@pytest.fixture
def gateway(system):
    """Un cliente del sistema, con el nombre que espera el contrato."""
    return NativeClient(system.url)

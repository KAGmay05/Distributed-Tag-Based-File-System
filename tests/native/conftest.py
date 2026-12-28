import pytest
from native_system import TEST_PASSWORD, TEST_USERS, NativeSystem, build_programs


@pytest.fixture(scope="session")
def programs(tmp_path_factory):
    """Los programas de Go, compilados una sola vez para todas las pruebas."""
    return build_programs(tmp_path_factory.mktemp("programs"))


@pytest.fixture(scope="session")
def shared_system(programs, tmp_path_factory):
    """Un sistema para todas las pruebas que no lo rompen.

    No hace falta vaciarlo entre pruebas: cada una usa un usuario nuevo, y cada
    usuario solo ve sus archivos.
    """
    with NativeSystem(programs, tmp_path_factory.mktemp("shared")) as running:
        yield running


@pytest.fixture(scope="session")
def unused_users():
    return iter(TEST_USERS)


@pytest.fixture
def login(shared_system, unused_users):
    """Crea clientes del sistema compartido.

    login() da un usuario que no se ha usado en ninguna otra prueba: para él, el
    sistema está vacío. login("test05", "otra") entra con un usuario concreto.
    """

    def make(user=None, password=TEST_PASSWORD):
        if user is None:
            user = next(unused_users, None)
            if user is None:
                raise RuntimeError("Se acabaron los usuarios de users.json: hay que añadir más")
        return shared_system.client(user, password)

    return make


@pytest.fixture
def gateway(login):
    """Un cliente con un usuario nuevo, con el nombre que espera el contrato."""
    return login()


@pytest.fixture
def system(programs, tmp_path):
    """Un sistema propio, para las pruebas que apagan o rompen procesos."""
    with NativeSystem(programs, tmp_path) as running:
        yield running
        # pytest solo lo enseña si la prueba falla.
        for name in ["gateway", "meta", *running.stores]:
            print(f"--- registro de {name} ---\n{running.log(name)}")

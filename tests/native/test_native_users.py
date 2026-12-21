"""Cada archivo pertenece a un usuario, y solo él lo ve y lo cambia."""

import pytest
from native_client import Unauthorized

from tagfs.model import FileNotFound


def test_check_says_who_logged_in(login):
    assert login("test40").check() == "test40"


@pytest.mark.parametrize("user, password", [("test01", "mala"), ("nadie", "test"), ("", "")])
def test_a_wrong_user_or_password_is_unauthorized(login, user, password):
    intruder = login(user, password)

    for operation in [intruder.check, intruder.list, lambda: intruder.put("a.txt", b"x")]:
        with pytest.raises(Unauthorized):
            operation()


def test_a_new_user_sees_an_empty_system(login):
    login().put("a.txt", b"x", {"doc"})

    newcomer = login()
    assert newcomer.list() == []
    assert newcomer.query("doc") == []


def test_another_user_cannot_see_or_change_a_file(login):
    ana, bea = login(), login()
    file_id = ana.put("diario.txt", b"secreto", {"privado"})

    for operation in [
        lambda: bea.get(file_id),
        lambda: bea.add_tags(file_id, {"robado"}),
        lambda: bea.remove_tags(file_id, {"privado"}),
        lambda: bea.rename(file_id, "mio.txt"),
        lambda: bea.delete(file_id),
    ]:
        with pytest.raises(FileNotFound):
            operation()
    assert bea.delete_by_query("privado") == ({}, [])
    assert bea.add_tags_by_query("privado", {"robado"}) == ({}, [])

    assert ana.get(file_id) == ("diario.txt", b"secreto", {"privado"}, 1)


def test_the_same_request_id_from_two_users_creates_two_files(login):
    ana, bea = login(), login()

    first = ana.put("a.txt", b"de ana", request_id="r1")
    second = bea.put("b.txt", b"de bea", request_id="r1")

    assert first != second
    assert bea.get(second).content == b"de bea"
    assert ana.list()[0].file_id == first

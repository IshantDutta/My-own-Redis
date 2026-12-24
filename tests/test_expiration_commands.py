
from python_server.database import Database
from python_server.server import process_command, encode_response


def test_expire_command():
    database = Database()
    database.set("session", "active")

    result = process_command("EXPIRE session 10", database)

    assert result == "1"


def test_ttl_command():
    database = Database()
    database.set("session", "active")
    database.expire("session", 10)

    result = process_command("TTL session", database)

    assert 0 <= int(result) <= 10


def test_persist_command():
    database = Database()
    database.set("session", "active")
    database.expire("session", 10)

    result = process_command("PERSIST session", database)

    assert result == "1"
    assert database.ttl("session") == -1


def test_expire_missing_key():
    database = Database()

    assert process_command("EXPIRE missing 10", database) == "0"


def test_ttl_missing_key():
    database = Database()

    assert process_command("TTL missing", database) == "-2"


def test_persist_non_expiring_key():
    database = Database()
    database.set("session", "active")

    assert process_command("PERSIST session", database) == "0"


def test_invalid_expiration_argument():
    database = Database()

    result = process_command("EXPIRE session abc", database)

    assert result.startswith("ERROR:")


def test_expire_resp_integer_encoding():
    response = encode_response(["EXPIRE", "session", "10"], "1")

    assert response == b":1\r\n"


def test_ttl_resp_integer_encoding():
    response = encode_response(["TTL", "session"], "-1")

    assert response == b":-1\r\n"


import pytest

from python_server.resp import (
    encode_command,
    parse_command,
    encode_simple_string,
    encode_error,
    encode_integer,
    encode_bulk_string,
)

from python_server.resp import parse_response_from_buffer


def test_encode_command():
    result = encode_command(["SET", "name", "Ishant"])

    expected = (
        b"*3\r\n"
        b"$3\r\nSET\r\n"
        b"$4\r\nname\r\n"
        b"$6\r\nIshant\r\n"
    )

    assert result == expected


def test_parse_command():
    message = (
        b"*3\r\n"
        b"$3\r\nSET\r\n"
        b"$4\r\nname\r\n"
        b"$6\r\nIshant\r\n"
    )

    assert parse_command(message) == ["SET", "name", "Ishant"]


def test_command_with_spaces():
    message = encode_command(["SET", "project", "My Own Redis"])

    assert parse_command(message) == [
        "SET",
        "project",
        "My Own Redis",
    ]


def test_unicode_command():
    message = encode_command(["SET", "greeting", "नमस्ते"])

    assert parse_command(message) == [
        "SET",
        "greeting",
        "नमस्ते",
    ]


def test_encode_simple_string():
    assert encode_simple_string("OK") == b"+OK\r\n"


def test_encode_error():
    assert encode_error("Something went wrong") == (
        b"-Something went wrong\r\n"
    )


def test_encode_integer():
    assert encode_integer(42) == b":42\r\n"


def test_encode_bulk_string():
    assert encode_bulk_string("Ishant") == b"$6\r\nIshant\r\n"


def test_encode_null_bulk_string():
    assert encode_bulk_string(None) == b"$-1\r\n"


def test_invalid_array_header():
    with pytest.raises(ValueError):
        parse_command(b"hello\r\n")


def test_invalid_bulk_string():
    with pytest.raises(ValueError):
        parse_command(b"*1\r\n$3\r\nAB\r\n")


def test_invalid_utf8():
    message = b"*1\r\n$1\r\n\xff\r\n"

    with pytest.raises(ValueError):
        parse_command(message)


from python_server.resp import parse_command_from_buffer


def test_incomplete_resp_message():
    message = b"*2\r\n$4\r\nPI"

    assert parse_command_from_buffer(message) is None


def test_complete_resp_message_from_buffer():
    message = b"*1\r\n$4\r\nPING\r\n"

    result = parse_command_from_buffer(message)

    assert result == (["PING"], len(message))


def test_multiple_resp_messages_in_buffer():
    first = b"*1\r\n$4\r\nPING\r\n"
    second = b"*2\r\n$3\r\nGET\r\n$4\r\nname\r\n"

    result = parse_command_from_buffer(first + second)

    assert result == (["PING"], len(first))


def test_invalid_resp_terminator():
    message = b"*1\r\n$4\r\nPINGXX"

    import pytest

    with pytest.raises(ValueError):
        parse_command_from_buffer(message)



def test_parse_simple_string_response():
    result = parse_response_from_buffer(b"+PONG\r\n")
    assert result == ("simple", "PONG", 7)


def test_parse_error_response():
    result = parse_response_from_buffer(b"-Invalid command\r\n")
    assert result == ("error", "Invalid command", 18)


def test_parse_integer_response():
    result = parse_response_from_buffer(b":123\r\n")
    assert result == ("integer", 123, 6)


def test_parse_bulk_string_response():
    result = parse_response_from_buffer(b"$5\r\nhello\r\n")
    assert result == ("bulk", "hello", 11)


def test_parse_null_bulk_string_response():
    result = parse_response_from_buffer(b"$-1\r\n")
    assert result == ("bulk", None, 5)


def test_parse_incomplete_response():
    result = parse_response_from_buffer(b"$5\r\nhel")
    assert result is None


def test_parse_incomplete_header():
    result = parse_response_from_buffer(b"$5\r")
    assert result is None


def test_parse_multiple_responses_in_buffer():
    data = b"+PONG\r\n:10\r\n"

    first = parse_response_from_buffer(data)

    assert first == ("simple", "PONG", 7)

    second = parse_response_from_buffer(data[first[2]:])

    assert second == ("integer", 10, 5)


def test_parse_invalid_integer_response():
    try:
        parse_response_from_buffer(b":abc\r\n")
        assert False
    except ValueError:
        pass


def test_parse_invalid_bulk_terminator():
    try:
        parse_response_from_buffer(b"$5\r\nhelloXX")
        assert False
    except ValueError:
        pass


"""RESP2 protocol encoding and decoding utilities."""


def encode_command(parts):
    """Encode command arguments as a RESP array of bulk strings."""

    result = f"*{len(parts)}\r\n".encode("utf-8")

    for part in parts:
        value = str(part).encode("utf-8")
        result += f"${len(value)}\r\n".encode("utf-8")
        result += value + b"\r\n"

    return result


def parse_command(data):
    """Parse one RESP array containing bulk strings."""

    if not data.endswith(b"\r\n"):
        raise ValueError("Incomplete RESP message")

    position = 0

    # Read array header
    end = data.find(b"\r\n", position)

    if end == -1:
        raise ValueError("Invalid RESP array header")

    header = data[position:end]

    if not header.startswith(b"*"):
        raise ValueError("Expected RESP array")

    try:
        count = int(header[1:])
    except ValueError:
        raise ValueError("Invalid array length")

    if count <= 0:
        raise ValueError("Array must contain at least one element")

    position = end + 2
    parts = []

    for _ in range(count):

        end = data.find(b"\r\n", position)

        if end == -1:
            raise ValueError("Invalid bulk string header")

        header = data[position:end]

        if not header.startswith(b"$"):
            raise ValueError("Expected bulk string")

        try:
            length = int(header[1:])
        except ValueError:
            raise ValueError("Invalid bulk string length")

        if length < 0:
            raise ValueError("Null bulk strings are not valid command arguments")

        position = end + 2

        value_end = position + length

        if value_end + 2 > len(data):
            raise ValueError("Incomplete bulk string")

        value = data[position:value_end]

        if data[value_end:value_end + 2] != b"\r\n":
            raise ValueError("Invalid bulk string terminator")

        try:
            parts.append(value.decode("utf-8"))
        except UnicodeDecodeError:
            raise ValueError("Invalid UTF-8 in command")

        position = value_end + 2

    if position != len(data):
        raise ValueError("Unexpected data after RESP command")

    return parts


def encode_simple_string(value):
    """Encode a RESP simple string."""
    return f"+{value}\r\n".encode("utf-8")


def encode_error(message):
    """Encode a RESP error."""
    return f"-{message}\r\n".encode("utf-8")


def encode_integer(value):
    """Encode a RESP integer."""
    return f":{value}\r\n".encode("utf-8")


def encode_bulk_string(value):
    """Encode a RESP bulk string."""

    if value is None:
        return b"$-1\r\n"

    value = str(value).encode("utf-8")

    return (
        f"${len(value)}\r\n".encode("utf-8")
        + value
        + b"\r\n"
    )


def parse_command_from_buffer(data):
    """
    Parse one RESP command from a TCP receive buffer.

    Returns:
        (parts, bytes_consumed) when a complete command exists.
        None when more bytes are needed.

    Raises:
        ValueError for malformed RESP messages.
    """

    position = 0

    # Read array header
    end = data.find(b"\r\n", position)

    if end == -1:
        return None

    header = data[position:end]

    if not header.startswith(b"*"):
        raise ValueError("Expected RESP array")

    try:
        count = int(header[1:])
    except ValueError:
        raise ValueError("Invalid array length")

    if count <= 0:
        raise ValueError("Array must contain at least one element")

    position = end + 2
    parts = []

    for _ in range(count):

        # Read bulk string header
        end = data.find(b"\r\n", position)

        if end == -1:
            return None

        header = data[position:end]

        if not header.startswith(b"$"):
            raise ValueError("Expected bulk string")

        try:
            length = int(header[1:])
        except ValueError:
            raise ValueError("Invalid bulk string length")

        if length < 0:
            raise ValueError("Invalid bulk string length")

        position = end + 2

        value_end = position + length

        # Wait if the complete value and terminator haven't arrived
        if value_end + 2 > len(data):
            return None

        value = data[position:value_end]

        if data[value_end:value_end + 2] != b"\r\n":
            raise ValueError("Invalid bulk string terminator")

        try:
            parts.append(value.decode("utf-8"))
        except UnicodeDecodeError:
            raise ValueError("Invalid UTF-8 in command")

        position = value_end + 2

    return parts, position


def parse_response_from_buffer(data):
    """
    Parse one RESP2 response from a byte buffer.

    Returns:
        (response_type, value, bytes_consumed)

    Returns None if the response is incomplete.
    """

    if not data:
        return None

    line_end = data.find(b"\r\n")

    if line_end == -1:
        return None

    header = data[:line_end]

    if not header:
        raise ValueError("Empty RESP response")

    response_type = chr(header[0])
    payload = header[1:]

    # Simple string: +OK\r\n
    if response_type == "+":
        try:
            value = payload.decode("utf-8")
        except UnicodeDecodeError:
            raise ValueError("Invalid UTF-8 in simple string")

        return ("simple", value, line_end + 2)

    # Error: -ERR message\r\n
    elif response_type == "-":
        try:
            value = payload.decode("utf-8")
        except UnicodeDecodeError:
            raise ValueError("Invalid UTF-8 in error response")

        return ("error", value, line_end + 2)

    # Integer: :123\r\n
    elif response_type == ":":
        try:
            value = int(payload)
        except ValueError:
            raise ValueError("Invalid RESP integer")

        return ("integer", value, line_end + 2)

    # Bulk string: $5\r\nhello\r\n
    elif response_type == "$":
        try:
            length = int(payload)
        except ValueError:
            raise ValueError("Invalid bulk string length")

        if length < -1:
            raise ValueError("Invalid bulk string length")

        # Null bulk string
        if length == -1:
            return ("bulk", None, line_end + 2)

        data_start = line_end + 2
        data_end = data_start + length
        message_end = data_end + 2

        # Incomplete bulk string
        if len(data) < message_end:
            return None

        if data[data_end:message_end] != b"\r\n":
            raise ValueError("Invalid bulk string terminator")

        try:
            value = data[data_start:data_end].decode("utf-8")
        except UnicodeDecodeError:
            raise ValueError("Invalid UTF-8 in bulk string")

        return ("bulk", value, message_end)

    else:
        raise ValueError("Unknown RESP response type")

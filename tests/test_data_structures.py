from python_server.data_structures import HashTable


def test_insert_and_search():
    table = HashTable()
    table.insert("name", "Noor")

    assert table.search("name") == "Noor"


def test_update_existing_key():
    table = HashTable()
    table.insert("name", "Noor")
    table.insert("name", "Ishant")

    assert table.search("name") == "Ishant"
    assert len(table) == 1


def test_delete_existing_key():
    table = HashTable()
    table.insert("name", "Noor")

    assert table.delete("name") is True
    assert table.contains("name") is False
    assert len(table) == 0


def test_delete_missing_key():
    table = HashTable()

    assert table.delete("unknown") is False


def test_contains():
    table = HashTable()
    table.insert("name", "Noor")

    assert table.contains("name") is True
    assert table.contains("age") is False


def test_keys():
    table = HashTable()
    table.insert("name", "Noor")
    table.insert("age", "19")

    assert set(table.keys()) == {"name", "age"}


def test_clear():
    table = HashTable()
    table.insert("name", "Noor")
    table.insert("age", "19")

    table.clear()

    assert len(table) == 0
    assert table.keys() == []


def test_collision_handling():
    table = HashTable(capacity=10)

    first_key = "key1"
    first_index = table._hash(first_key)

    second_key = None

    for number in range(1000):
        candidate = f"key{number}"

        if candidate != first_key:
            if table._hash(candidate) == first_index:
                second_key = candidate
                break

    assert second_key is not None

    table.insert(first_key, "value1")
    table.insert(second_key, "value2")

    assert table.search(first_key) == "value1"
    assert table.search(second_key) == "value2"
    assert len(table) == 2


def test_load_factor():
    table = HashTable(capacity=10)

    table.insert("a", "1")
    table.insert("b", "2")

    assert table.load_factor() == 0.2


def test_automatic_resizing():
    table = HashTable(capacity=4)

    table.insert("a", "1")
    table.insert("b", "2")
    table.insert("c", "3")
    table.insert("d", "4")

    assert table.capacity == 8


def test_data_preserved_after_resizing():
    table = HashTable(capacity=4)

    table.insert("name", "Ishant")
    table.insert("language", "Python")
    table.insert("project", "Redis")
    table.insert("status", "Building")

    assert table.capacity == 8

    assert table.search("name") == "Ishant"
    assert table.search("language") == "Python"
    assert table.search("project") == "Redis"
    assert table.search("status") == "Building"

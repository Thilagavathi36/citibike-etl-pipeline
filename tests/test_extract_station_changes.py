"""These tests use small fake objects. They need no database."""
from src.ingestion import extract_station_changes as extract


class FakeSpark:
    """Pretends that the Bronze table does not exist yet."""
    class catalog:
        @staticmethod
        def tableExists(table):
            return False


class FakeConnection:
    """Remembers the query, and returns no rows."""
    def execute(self, sql, values):
        self.sql, self.values = sql, values
        return self

    def fetchall(self):
        return []


def test_first_run_starts_from_zero():
    assert extract.last_change_id(FakeSpark, "any_table") == 0


def test_only_newer_changes_are_read():
    connection = FakeConnection()
    extract.read_new_changes(connection, 2524)
    assert "change_id > %s" in connection.sql
    assert connection.values == (2524,)


def test_no_new_changes_writes_nothing():
    assert extract.copy_changes(FakeSpark, FakeConnection(), "any_table") == 0

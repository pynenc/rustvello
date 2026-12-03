"""Tests for RustMemClientDataStore: values kept by key (pynenc's client data store)."""

import pytest

from rustvello import PayloadTooLargeError, RustMemClientDataStore, RustSqliteClientDataStore, RustSqliteDatabase


class TestRustMemClientDataStore:
    def test_store_and_retrieve_by_key(self):
        store = RustMemClientDataStore()
        store.store("k1", "small")
        assert store.retrieve("k1") == "small"

    def test_large_value_round_trips(self):
        store = RustMemClientDataStore()
        large = "a" * 1_000_000
        store.store("big", large)
        assert store.retrieve("big") == large

    def test_old_size_arguments_are_accepted(self):
        store = RustMemClientDataStore(min_size_to_cache=10, max_size_to_cache=0, local_cache_size=8)
        store.store("k", "value")
        assert store.retrieve("k") == "value"

    def test_missing_key_says_key_not_found(self):
        store = RustMemClientDataStore()
        with pytest.raises(Exception, match="key not found"):
            store.retrieve("missing")

    def test_purge_clears_store(self):
        store = RustMemClientDataStore()
        store.store("k", "b" * 100)
        store.purge()
        with pytest.raises(Exception, match="key not found"):
            store.retrieve("k")

    def test_value_over_max_payload_size_is_refused(self):
        store = RustMemClientDataStore(max_payload_size=10)
        with pytest.raises(PayloadTooLargeError):
            store.store("k", "x" * 11)

    def test_backend_name(self):
        assert RustMemClientDataStore().backend_name()


def test_sqlite_keyed_store(tmp_path):
    db = RustSqliteDatabase(str(tmp_path / "cds.db"), "cds_app")
    store = RustSqliteClientDataStore(db)
    store.store("k", "value" * 100_000)
    assert store.retrieve("k") == "value" * 100_000
    with pytest.raises(Exception, match="key not found"):
        store.retrieve("missing")

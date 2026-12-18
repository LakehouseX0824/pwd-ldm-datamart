import pytest

from pwd_ldm.ingestion.bronze import _required, canonical_json

def test_canonical_json_is_stable_across_key_order():
    assert canonical_json({"b": 2, "a": 1}) == canonical_json({"a": 1, "b": 2})

def test_required_rejects_blank_values():
    with pytest.raises(ValueError):
        _required("  ", "source_system")

def test_required_trims_value():
    assert _required("  HR  ", "source_system") == "HR"

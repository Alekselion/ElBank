from pathlib import Path

import pytest

UNIT_DIR = Path(__file__).parent


def pytest_collection_modifyitems(items):
    """хук, который помечает все тесты как unit"""
    unit_marker = pytest.mark.unit
    for item in items:
        if UNIT_DIR in Path(item.fspath).parents:
            item.add_marker(unit_marker)

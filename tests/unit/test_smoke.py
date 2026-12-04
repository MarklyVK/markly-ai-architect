"""Тест-заглушка: пакеты проекта импортируются. Заменить настоящими тестами."""

import importlib


def test_packages_import():
    for name in ("src", "src.etl_pipeline", "api", "streaming"):
        assert importlib.import_module(name)

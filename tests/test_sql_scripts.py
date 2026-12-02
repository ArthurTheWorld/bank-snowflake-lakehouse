"""Garante que os scripts DDL/DCL do Snowflake são sintaticamente válidos.

Não substitui rodar os scripts numa conta real, mas pega erro de sintaxe
no CI sem precisar de credenciais.
"""
from pathlib import Path

import pytest
from sqlfluff.core import Linter

SCRIPTS = sorted((Path(__file__).parent.parent / "infra" / "snowflake").glob("*.sql"))


def test_scripts_found():
    assert len(SCRIPTS) == 4


@pytest.mark.parametrize("script", SCRIPTS, ids=lambda p: p.name)
def test_script_parses(script):
    parsed = Linter(dialect="snowflake").parse_string(script.read_text())
    assert not parsed.violations, [str(v) for v in parsed.violations]
    assert "unparsable" not in parsed.tree.descendant_type_set

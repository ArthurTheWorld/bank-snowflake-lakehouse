"""Lógica pura do dashboard (sem Streamlit, sem conexão): fácil de testar."""
from __future__ import annotations

import re
from typing import Dict

import pandas as pd

# Papéis que enxergam dado SEM máscara. Um dashboard de consumo nunca deveria
# rodar com nenhum deles (menor privilégio).
PRIVILEGED_ROLES = {"ACCOUNTADMIN", "SYSADMIN", "SECURITYADMIN", "BANK_TRANSFORMER"}
EXPECTED_ROLE = "BANK_REPORTER"

_SHA256_HEX = re.compile(r"^[0-9a-f]{64}$")
_ROLE_NAME = re.compile(r"^[A-Z_][A-Z0-9_$]*$")


def is_privileged_role(role: str) -> bool:
    return (role or "").upper() in PRIVILEGED_ROLES


def validate_role_name(role: str) -> str:
    """Papel vem de variável de ambiente e vai para um `USE ROLE`: valida o formato."""
    role = (role or "").upper()
    if not _ROLE_NAME.fullmatch(role):
        raise ValueError(f"nome de papel inválido: {role!r}")
    return role


def masking_status(clients: pd.DataFrame, partners: pd.DataFrame) -> Dict[str, object]:
    """Verifica, olhando os DADOS (não o papel declarado), se a máscara está ativa.

    - birth_date mascarada  => TODAS as datas caem em 1º de janeiro
    - partner_account mascarada => TODOS os valores são SHA-256 em hexadecimal
    Sem linhas para avaliar, o estado é None ("não verificável"), nunca True.
    """
    dates = pd.to_datetime(clients["birth_date"], errors="coerce").dropna() if len(clients) else pd.Series(dtype="datetime64[ns]")
    accounts = partners["partner_account"].dropna().astype(str) if len(partners) else pd.Series(dtype=str)

    birth_masked = None if dates.empty else bool(((dates.dt.month == 1) & (dates.dt.day == 1)).all())
    partner_masked = None if accounts.empty else bool(accounts.map(lambda v: bool(_SHA256_HEX.match(v))).all())
    return {
        "birth_date_masked": birth_masked,
        "partner_account_masked": partner_masked,
        "all_masked": birth_masked is True and partner_masked is True,
        "verifiable": birth_masked is not None and partner_masked is not None,
    }


def fmt_money(value: float) -> str:
    """1.234.567,89 (padrão brasileiro)."""
    return f"{value:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


def fmt_int(value: float) -> str:
    return f"{int(value):,}".replace(",", ".")

"""Deterministic test fixtures for all test modules."""

from __future__ import annotations

from datetime import datetime, date
from typing import Any


def make_accounts_df() -> Any:
    """Return a small deterministic accounts pandas DataFrame."""
    import pandas as pd
    return pd.DataFrame({
        "account_id": ["A001", "A002", "A003", "A004"],
        "customer_id": ["C01", "C01", "C02", "C03"],
        "balance": [1000.0, 2000.0, 3000.0, 500.0],
        "status": ["current", "current", "delinquent", "current"],
        "origination_date": pd.to_datetime(["2020-01-01", "2021-06-01", "2019-03-15", "2022-09-01"]),
        "reporting_date": pd.to_datetime(["2024-01-01"] * 4),
    })


def make_transactions_df() -> Any:
    """Return a small deterministic transactions pandas DataFrame."""
    import pandas as pd
    return pd.DataFrame({
        "transaction_id": ["T1", "T2", "T3", "T4", "T5"],
        "account_id": ["A001", "A001", "A002", "A003", "A001"],
        "amount": [100.0, 200.0, 150.0, 300.0, 50.0],
        "transaction_date": pd.to_datetime([
            "2024-01-05", "2024-01-10", "2024-01-07", "2024-01-03", "2024-01-15"
        ]),
        "type": ["credit", "debit", "credit", "debit", "credit"],
    })


def make_panel_df() -> Any:
    """Return a small entity-period panel DataFrame."""
    import pandas as pd
    records = []
    for entity in ["E1", "E2"]:
        for period in ["2023-01", "2023-02", "2023-03"]:
            records.append({
                "entity_id": entity,
                "period": period,
                "value": float(len(records) + 1),
                "balance": float((len(records) + 1) * 100),
            })
    return pd.DataFrame(records)


def make_survival_df() -> Any:
    """Return a small survival DataFrame."""
    import pandas as pd
    return pd.DataFrame({
        "entity_id": ["E1", "E2", "E3"],
        "start_date": pd.to_datetime(["2020-01-01", "2021-03-01", "2019-07-01"]),
        "end_date": pd.to_datetime(["2022-05-01", "2023-01-01", "2021-12-01"]),
        "event": [1, 0, 1],
    })


def make_config_dict(overrides: dict[str, Any] | None = None) -> dict[str, Any]:
    """Return a minimal config dict for tests."""
    base: dict[str, Any] = {
        "project": {"name": "test_project"},
        "run": {"run_name": "test_run", "random_seed": 42},
        "validation": {"enabled": False},
    }
    if overrides:
        for k, v in overrides.items():
            if isinstance(v, dict) and isinstance(base.get(k), dict):
                base[k].update(v)
            else:
                base[k] = v
    return base

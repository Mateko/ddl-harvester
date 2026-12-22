"""Zero-setup demo: creates a sample relational database, crawls it, and exports all formats."""

from __future__ import annotations

import argparse
import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path

from ddl_harvester import harvest
from ddl_harvester.exporters import available_exporters

_DEMO_DDL = """
CREATE TABLE currencies (
    currency_code TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    minor_units INTEGER NOT NULL DEFAULT 2
);

CREATE TABLE customers (
    customer_id INTEGER PRIMARY KEY,
    email TEXT NOT NULL UNIQUE,
    full_name TEXT NOT NULL,
    tier TEXT NOT NULL DEFAULT 'STANDARD',
    created_at TEXT NOT NULL
);

CREATE TABLE accounts (
    account_id INTEGER PRIMARY KEY,
    customer_id INTEGER NOT NULL REFERENCES customers(customer_id) ON DELETE CASCADE,
    currency_code TEXT NOT NULL REFERENCES currencies(currency_code),
    balance REAL NOT NULL DEFAULT 0.0
);

CREATE TABLE trades (
    trade_id INTEGER PRIMARY KEY,
    account_id INTEGER NOT NULL REFERENCES accounts(account_id),
    symbol TEXT NOT NULL,
    side TEXT NOT NULL CHECK (side IN ('BUY', 'SELL')),
    quantity REAL NOT NULL,
    price REAL NOT NULL,
    status TEXT NOT NULL,
    executed_at TEXT NOT NULL
);

CREATE INDEX idx_trades_account_symbol ON trades(account_id, symbol);
CREATE INDEX idx_accounts_customer ON accounts(customer_id);

CREATE VIEW v_filled_trades AS
    SELECT
        t.trade_id,
        a.customer_id,
        t.symbol,
        t.quantity * t.price AS notional,
        t.executed_at
    FROM trades t
    JOIN accounts a ON a.account_id = t.account_id
    WHERE t.status = 'FILLED';

CREATE VIEW v_customer_exposure AS
    SELECT
        c.customer_id,
        c.email,
        COUNT(f.trade_id) AS trade_count,
        SUM(f.notional) AS total_notional
    FROM customers c
    JOIN v_filled_trades f ON f.customer_id = c.customer_id
    GROUP BY c.customer_id, c.email;
"""


def run_demo(output_dir: Path) -> list[Path]:
    """Create a temporary SQLite sample database, crawl it, and export every supported format."""
    with tempfile.TemporaryDirectory(prefix="ddl-harvester-demo-") as tmp:
        db_path = Path(tmp) / "trading_demo.sqlite"
        with closing(sqlite3.connect(db_path)) as conn:  # an open file cannot be deleted on Windows
            conn.executescript(_DEMO_DDL)
        result = harvest(str(db_path), project="trading-demo")
        formats = sorted(available_exporters())
        written = result.write_reports(output_dir, formats)
        return [path for path, _ in written]


def main() -> None:  # pragma: no cover
    parser = argparse.ArgumentParser(description="Run ddl-harvester demo against a bundled SQLite database.")
    parser.add_argument("--output", "-o", type=Path, default=Path("ddl-report"), help="Output directory.")
    args = parser.parse_args()
    paths = run_demo(args.output)
    for path in paths:
        print(path)


if __name__ == "__main__":  # pragma: no cover
    main()

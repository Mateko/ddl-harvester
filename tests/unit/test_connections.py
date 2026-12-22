"""Unit tests for ConnectionResolver, Oracle TNS parser, pg_service.conf, and my.cnf."""

from __future__ import annotations

from pathlib import Path

import pytest

from ddl_harvester.connections.mycnf import parse_my_cnf
from ddl_harvester.connections.pgservice import parse_pg_service
from ddl_harvester.connections.resolver import ConnectionResolutionError, ConnectionResolver
from ddl_harvester.connections.tns import TnsNamesParser, TnsParseError, parse_tns_descriptor
from ddl_harvester.domain.models import EngineKind

SAMPLE_TNSNAMES = """
# Production Oracle Data Warehouse
PROD_DW, PROD_DW.CORP.LOCAL =
  (DESCRIPTION =
    (LOAD_BALANCE = YES)
    (ADDRESS_LIST =
      (ADDRESS = (PROTOCOL = TCPS)(HOST = ora-prod-01.corp.local)(PORT = 2484))
      (ADDRESS = (PROTOCOL = TCP)(HOST = ora-prod-02.corp.local)(PORT = 1521))
    )
    (CONNECT_DATA =
      (SERVER = DEDICATED)
      (SERVICE_NAME = DWHPROD.CORP.LOCAL)
    )
  )

LEGACY_SID =
  (DESCRIPTION =
    (ADDRESS = (PROTOCOL = TCP)(HOST = 10.20.30.40)(PORT = 1521))
    (CONNECT_DATA =
      (SID = LEGACY01)
    )
  )
"""


def test_parse_inline_tns_descriptor_extracts_host_port_service_and_protocol() -> None:
    raw = (
        "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=ora.internal)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=FINANCE_PDB)))"
    )
    entry = parse_tns_descriptor(raw, alias="INLINE")
    assert entry.host == "ora.internal"
    assert entry.port == 1521
    assert entry.service_name == "FINANCE_PDB"
    assert entry.protocol == "TCP"
    assert entry.sid == ""


def test_tnsnames_parser_handles_multi_alias_comments_and_ifile(tmp_path: Path) -> None:
    extra = tmp_path / "extra.ora"
    extra.write_text(
        "ANALYTICS = (DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=ana.corp)(PORT=1522))(CONNECT_DATA=(SERVICE_NAME=ANA)))\n",
        encoding="utf-8",
    )
    main = tmp_path / "tnsnames.ora"
    main.write_text(SAMPLE_TNSNAMES + f"\nIFILE = {extra.name}\n", encoding="utf-8")

    entries = TnsNamesParser().parse_file(main)
    assert "PROD_DW" in entries
    assert "PROD_DW.CORP.LOCAL" in entries
    assert "LEGACY_SID" in entries
    assert "ANALYTICS" in entries

    prod = entries["PROD_DW"]
    assert prod.host == "ora-prod-01.corp.local"
    assert prod.port == 2484
    assert prod.protocol == "TCPS"
    assert prod.service_name == "DWHPROD.CORP.LOCAL"
    assert len(prod.addresses) == 2

    legacy = entries["LEGACY_SID"]
    assert legacy.sid == "LEGACY01"
    assert legacy.host == "10.20.30.40"


def test_tnsnames_parser_prevents_circular_ifile_loop(tmp_path: Path) -> None:
    a = tmp_path / "a.ora"
    b = tmp_path / "b.ora"
    a.write_text("IFILE = b.ora\nDB_A = (DESCRIPTION=(ADDRESS=(HOST=a)(PORT=1521))(CONNECT_DATA=(SID=A)))\n")
    b.write_text("IFILE = a.ora\nDB_B = (DESCRIPTION=(ADDRESS=(HOST=b)(PORT=1521))(CONNECT_DATA=(SID=B)))\n")
    entries = TnsNamesParser().parse_file(a)
    assert {"DB_A", "DB_B"} <= set(entries)


def test_tns_descriptor_malformed_raises_error() -> None:
    with pytest.raises(TnsParseError):
        parse_tns_descriptor("(DESCRIPTION=(ADDRESS=(HOST=broken")


def test_resolver_auto_detects_oracle_tns_alias_from_tns_admin(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / "tnsnames.ora").write_text(SAMPLE_TNSNAMES, encoding="utf-8")
    monkeypatch.setenv("TNS_ADMIN", str(tmp_path))
    monkeypatch.setenv("ORACLE_RO_PWD", "UltraSecret99!")

    target = ConnectionResolver().resolve("PROD_DW", username="readonly", password_env="ORACLE_RO_PWD")
    assert target.engine is EngineKind.ORACLE
    assert target.tns_alias == "PROD_DW"
    assert target.tns_admin == tmp_path
    assert target.host == "ora-prod-01.corp.local"
    assert target.port == 2484
    assert target.service_name == "DWHPROD.CORP.LOCAL"
    assert target.ssl_mode == "TCPS"
    assert target.password_value() == "UltraSecret99!"
    # Password MUST never appear in repr, str, or safe_endpoint.
    assert "UltraSecret99!" not in repr(target)
    assert "UltraSecret99!" not in str(target)
    assert target.safe_endpoint().namespace == "oracle://ora-prod-01.corp.local:2484"


def test_resolver_auto_detects_inline_tns_and_ezconnect() -> None:
    resolver = ConnectionResolver()

    inline = "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=ora1.corp)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=SALES)))"
    t1 = resolver.resolve(inline, username="reader")
    assert t1.engine is EngineKind.ORACLE
    assert t1.host == "ora1.corp"
    assert t1.service_name == "SALES"
    assert t1.dsn == inline

    t2 = resolver.resolve("scott/SecretTiger@ora2.corp:1521/ORCLPDB1")
    assert t2.engine is EngineKind.ORACLE
    assert t2.username == "scott"
    assert t2.password_value() == "SecretTiger"
    assert t2.host == "ora2.corp"
    assert t2.port == 1521
    assert t2.service_name == "ORCLPDB1"
    assert "SecretTiger" not in repr(t2)


def test_resolver_parses_uris_for_all_engines() -> None:
    resolver = ConnectionResolver()

    pg = resolver.resolve("postgresql://ro:pw@pg.corp:5432/analytics?sslmode=require")
    assert pg.engine is EngineKind.POSTGRESQL
    assert pg.host == "pg.corp"
    assert pg.port == 5432
    assert pg.database == "analytics"
    assert pg.ssl_mode == "require"

    hive = resolver.resolve("hive://hive.corp:10000/warehouse?auth=KERBEROS&kerberos_service_name=hive")
    assert hive.engine is EngineKind.HIVE
    assert hive.host == "hive.corp"
    assert hive.port == 10000
    assert hive.database == "warehouse"
    assert hive.auth_mechanism == "KERBEROS"
    assert hive.options["kerberos_service_name"] == "hive"

    mssql = resolver.resolve("mssql://sa:pw@sql.corp:1433/OrdersDB")
    assert mssql.engine is EngineKind.MSSQL
    assert mssql.host == "sql.corp"
    assert mssql.port == 1433
    assert mssql.database == "OrdersDB"

    mysql = resolver.resolve("mariadb://app:pw@db.corp:3306/shop")
    assert mysql.engine is EngineKind.MARIADB
    assert mysql.port == 3306
    assert mysql.database == "shop"

    sqlite = resolver.resolve("sqlite:///tmp/example.db")
    assert sqlite.engine is EngineKind.SQLITE
    assert sqlite.database == "/tmp/example.db"

    bq = resolver.resolve("bigquery://my-gcp-project/analytics_ds")
    assert bq.engine is EngineKind.BIGQUERY
    assert bq.host == "my-gcp-project"
    assert bq.database == "analytics_ds"

    sf = resolver.resolve("snowflake://user:pw@xy12345.eu-central-1/PROD_DW?warehouse=COMPUTE_WH&role=READER")
    assert sf.engine is EngineKind.SNOWFLAKE
    assert sf.host == "xy12345.eu-central-1"
    assert sf.database == "PROD_DW"
    assert sf.options["warehouse"] == "COMPUTE_WH"
    assert sf.options["role"] == "READER"


def test_resolver_handles_odbc_and_libpq_and_pg_service(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    resolver = ConnectionResolver()

    odbc = "Driver={ODBC Driver 18 for SQL Server};Server=sql.corp,1433;Database=ERP;Uid=ro;Pwd=SecretOdbc!;Encrypt=yes"
    t_odbc = resolver.resolve(odbc)
    assert t_odbc.engine is EngineKind.MSSQL
    assert t_odbc.host == "sql.corp"
    assert t_odbc.port == 1433
    assert t_odbc.database == "ERP"
    assert t_odbc.username == "ro"
    assert t_odbc.password_value() == "SecretOdbc!"
    assert "SecretOdbc!" not in repr(t_odbc)

    service_file = tmp_path / "pg_service.conf"
    service_file.write_text(
        "[analytics_prod]\nhost=pg-prod.corp\nport=5433\ndbname=dwh\nuser=ro_user\nsslmode=verify-full\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("PGSERVICEFILE", str(service_file))
    services = parse_pg_service(service_file)
    assert services["analytics_prod"]["host"] == "pg-prod.corp"

    t_pg = resolver.resolve("service=analytics_prod")
    assert t_pg.engine is EngineKind.POSTGRESQL
    assert t_pg.host == "pg-prod.corp"
    assert t_pg.port == 5433
    assert t_pg.database == "dwh"
    assert t_pg.username == "ro_user"
    assert t_pg.ssl_mode == "verify-full"


def test_parse_my_cnf_reads_client_and_custom_groups(tmp_path: Path) -> None:
    cnf = tmp_path / ".my.cnf"
    cnf.write_text(
        "[client]\nhost = mysql.corp\nport = 3307\nuser = reader\n\n[reporting]\ndatabase = bi_db\n",
        encoding="utf-8",
    )
    cfg = parse_my_cnf(cnf, group="reporting")
    assert cfg["host"] == "mysql.corp"
    assert cfg["port"] == "3307"
    assert cfg["user"] == "reader"
    assert cfg["database"] == "bi_db"


def test_resolver_detects_local_sqlite_and_duckdb_files(tmp_path: Path) -> None:
    db_file = tmp_path / "warehouse.sqlite3"
    db_file.write_bytes(b"")
    target = ConnectionResolver().resolve(str(db_file))
    assert target.engine is EngineKind.SQLITE
    assert target.database == str(db_file)


def test_resolver_rejects_unrecognized_target_cleanly() -> None:
    with pytest.raises(ConnectionResolutionError):
        ConnectionResolver().resolve("totally-unknown-alias-without-engine")

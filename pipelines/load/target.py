"""Independent local/demo and TLS-protected Supabase warehouse connections."""
from __future__ import annotations

import os
import re
import shutil
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from pathlib import Path

import psycopg
from dotenv import dotenv_values

LOCAL_HOSTS = {"127.0.0.1", "localhost", "::1"}
POS_PROJECT = "thsnbwedxbfrjkrkjdgt"


def selected_target(*, local: bool = False) -> str:
    values = {**dotenv_values(".env"), **os.environ}
    target = "local" if local else values.get("WAREHOUSE_TARGET", "local")
    if target not in {"local", "supabase"}:
        raise ValueError("WAREHOUSE_TARGET must be local or supabase")
    return target


@dataclass(frozen=True)
class WarehouseConfig:
    host: str = "127.0.0.1"
    port: int = 55432
    dbname: str = "jowen_analytics"
    user: str = "jowen_etl_local"
    password: str = field(default="", repr=False)
    storage_path: Path = Path("data/warehouse")
    minimum_free_bytes: int = 1024 ** 3
    allow_demo: bool = False
    target: str = "local"
    project_id: str = ""
    sslmode: str = "disable"
    sslrootcert: str = ""
    maximum_database_bytes: int = 0

    def validate(self):
        if self.target == "local":
            if self.host not in LOCAL_HOSTS or self.project_id:
                raise ValueError("local PostgreSQL only: use loopback without a project ID")
        elif self.target == "supabase":
            if not re.fullmatch(r"[a-z]{20}", self.project_id) or self.project_id == POS_PROJECT:
                raise ValueError("warehouse must identify a separate Supabase project, never the POS source")
            source = {**dotenv_values(".env"), **os.environ}
            if (source.get("SUPABASE_DB_HOST") == f"db.{self.project_id}.supabase.co"
                    or str(source.get("SUPABASE_DB_USER", "")).endswith("." + self.project_id)):
                raise ValueError("warehouse must differ from the configured POS source project")
            direct = self.host == f"db.{self.project_id}.supabase.co"
            pooled = bool(re.fullmatch(r"aws-[0-9]+-[a-z0-9-]+\.pooler\.supabase\.com", self.host))
            if not direct and not (pooled and self.user.endswith("." + self.project_id)):
                raise ValueError("warehouse host/user do not match the configured Supabase project")
            if self.port != 5432 or self.dbname != "postgres":
                raise ValueError("use direct/session mode on port 5432 and database postgres")
            if self.sslmode not in {"require", "verify-ca", "verify-full"}:
                raise ValueError("Supabase warehouse connections require TLS")
            if self.allow_demo:
                raise ValueError("demo data is restricted to the local demo/test warehouse")
            if self.maximum_database_bytes <= self.minimum_free_bytes:
                raise ValueError("set an explicit database-size budget greater than reserved headroom")
        else:
            raise ValueError("WAREHOUSE_TARGET must be local or supabase")
        if self.minimum_free_bytes < 0 or not 1 <= self.port <= 65535:
            raise ValueError("invalid warehouse storage threshold or port")
        return self

    def connect(self):
        self.validate()
        options = {"host": self.host, "port": self.port, "dbname": self.dbname,
                   "user": self.user, "password": self.password, "connect_timeout": 10,
                   "sslmode": self.sslmode, "prepare_threshold": None,
                   "application_name": "jowen_etl_warehouse",
                   "options": "-c lock_timeout=10000 -c statement_timeout=180000"}
        if self.sslrootcert:
            options["sslrootcert"] = self.sslrootcert
        return psycopg.connect(**options)

    def for_demo(self):
        if self.target != "local":
            raise ValueError("demo data is restricted to the local demo/test warehouse")
        return replace(self, dbname=self.dbname if self.dbname.endswith(("_demo", "_test"))
                       else self.dbname + "_demo", allow_demo=True)

    def check_storage(self, connection, estimated_batch_bytes: int = 0) -> dict:
        if self.target == "local":
            available = shutil.disk_usage(self.storage_path).free
            if available < self.minimum_free_bytes:
                raise ValueError("insufficient free space on the configured local warehouse volume")
            return {"method": "local_volume", "free_bytes": available,
                    "required_free_bytes": self.minimum_free_bytes}
        used = int(connection.execute("SELECT pg_database_size(current_database())").fetchone()[0])
        if used + estimated_batch_bytes + self.minimum_free_bytes > self.maximum_database_bytes:
            raise ValueError("hosted warehouse database-size budget/headroom would be exceeded")
        return {"method": "database_size_budget", "database_bytes": used,
                "estimated_batch_bytes": estimated_batch_bytes,
                "budget_bytes": self.maximum_database_bytes, "reserved_bytes": self.minimum_free_bytes,
                "scope": "operator_budget_not_server_filesystem_free_space"}


def warehouse_config(env: Mapping[str, str] | None = None, *, local: bool = False) -> WarehouseConfig:
    if env is None:
        mode = selected_target(local=local)
        filename = ".env.warehouse.supabase" if mode == "supabase" else ".env.warehouse.local"
        values = dict(dotenv_values(filename, interpolate=False))
        if not local:
            values.update({key: value for key, value in os.environ.items() if key.startswith("WAREHOUSE_DB_")
                           or key in {"WAREHOUSE_STORAGE_PATH", "WAREHOUSE_MINIMUM_FREE_BYTES",
                                      "WAREHOUSE_MAX_DATABASE_BYTES", "WAREHOUSE_ALLOW_DEMO"}})
        env = dict(values, WAREHOUSE_TARGET=mode)
    password = env.get("WAREHOUSE_DB_PASSWORD", "")
    if not password:
        raise ValueError("WAREHOUSE_DB_PASSWORD is required; source credentials are never reused")
    mode = env.get("WAREHOUSE_TARGET", "local")
    hosted = mode == "supabase"
    config = WarehouseConfig(target=mode, project_id=env.get("WAREHOUSE_PROJECT_ID", ""),
        host=env.get("WAREHOUSE_DB_HOST", "127.0.0.1"),
        port=int(env.get("WAREHOUSE_DB_PORT", "5432" if hosted else "55432")),
        dbname=env.get("WAREHOUSE_DB_NAME", "postgres" if hosted else "jowen_analytics"),
        user=env.get("WAREHOUSE_DB_USER", "jowen_etl_local"), password=password,
        storage_path=Path(env.get("WAREHOUSE_STORAGE_PATH", "data/warehouse")),
        minimum_free_bytes=int(env.get("WAREHOUSE_MINIMUM_FREE_BYTES", str(64 * 1024 ** 2 if hosted else 1024 ** 3))),
        sslmode=env.get("WAREHOUSE_DB_SSLMODE", "require" if hosted else "disable"),
        sslrootcert=env.get("WAREHOUSE_DB_SSLROOTCERT", ""),
        maximum_database_bytes=int(env.get("WAREHOUSE_MAX_DATABASE_BYTES", "0")),
        allow_demo=env.get("WAREHOUSE_ALLOW_DEMO", "false").lower() == "true")
    return config.validate()

"""Provision a private Supabase warehouse using a local, gitignored admin profile."""
from __future__ import annotations

import argparse
import json
import os
import secrets
from pathlib import Path

import psycopg
from dotenv import dotenv_values, set_key
from psycopg import sql

from pipelines.load.runner import TABLES, validate_target
from pipelines.load.target import warehouse_config
from pipelines.transformation.schema import TABLE_COLUMNS

ROOT = Path(__file__).resolve().parents[2]
RUNTIME_PROFILE = Path('.env.warehouse.supabase')
SCRIPTS = ('schema.sql', 'roles.sql', 'load.sql', 'security.sql')
TABLE_NAMES = {*TABLES, 'transformation_quarantine', 'transformation_run_log',
               'load_log', 'load_quarantine', 'load_batches'}


def write_profile(path: Path, values: dict) -> None:
    temporary = path.with_name(path.name + '.tmp')
    temporary.write_text('', encoding='utf-8')
    for key, value in values.items():
        set_key(temporary, key, str(value), quote_mode='always')
    temporary.replace(path)


def setup_sql() -> str:
    return '\n\n'.join((ROOT / 'warehouse' / name).read_text(encoding='utf-8') for name in SCRIPTS)


def provision(admin_values: dict) -> dict:
    admin = warehouse_config(admin_values)
    if admin.target != 'supabase':
        raise ValueError('setup requires an explicit separate Supabase warehouse profile')
    login = 'jowen_etl_loader'
    username = login + '.' + admin.project_id if admin.host.endswith('.pooler.supabase.com') else login
    existing = dict(dotenv_values(RUNTIME_PROFILE, interpolate=False)) if RUNTIME_PROFILE.exists() else {}
    matching = (existing.get('WAREHOUSE_PROJECT_ID') == admin.project_id
                and existing.get('WAREHOUSE_DB_USER') == username
                and existing.get('WAREHOUSE_DB_PASSWORD'))
    password = existing['WAREHOUSE_DB_PASSWORD'] if matching else secrets.token_urlsafe(48)
    runtime_values = dict(admin_values, WAREHOUSE_DB_USER=username, WAREHOUSE_DB_PASSWORD=password,
                          WAREHOUSE_ALLOW_DEMO='false')
    runtime = warehouse_config(runtime_values)
    with admin.connect() as connection:
        connection.execute('SELECT pg_advisory_xact_lock(21477,4)')
        tables = {row[0] for row in connection.execute(
            "SELECT tablename FROM pg_tables WHERE schemaname='dw_analytics'").fetchall()}
        if tables - TABLE_NAMES:
            raise ValueError('existing warehouse has unexpected tables; inspect it before applying setup')
        role = connection.execute(
            'SELECT rolcanlogin,rolsuper,rolbypassrls,rolcreatedb,rolcreaterole,rolreplication '
            'FROM pg_roles WHERE rolname=%s', (login,)).fetchone()
        if role:
            if not matching or not role[0] or any(role[1:]):
                raise ValueError('existing loader must have matching saved credentials and restricted privileges; no password reset performed')
            with runtime.connect() as check:
                check.execute('SELECT 1')
        # Save recoverable credentials before DDL commit. Activation happens only after verification.
        # A failed attempt can reuse this password without resetting any existing login.
        write_profile(RUNTIME_PROFILE, runtime_values)
        connection.execute(setup_sql())
        if not role:
            connection.execute(sql.SQL(
                'CREATE ROLE {} LOGIN PASSWORD {} NOSUPERUSER NOCREATEDB NOCREATEROLE '
                'NOREPLICATION NOBYPASSRLS INHERIT CONNECTION LIMIT 5').format(
                    sql.Identifier(login), sql.Literal(password)))
        connection.execute(sql.SQL('GRANT etl_warehouse_writer TO {}').format(sql.Identifier(login)))
        for api_role in ('anon', 'authenticated'):
            if (connection.execute('SELECT 1 FROM pg_roles WHERE rolname=%s', (api_role,)).fetchone()
                    and connection.execute("SELECT has_schema_privilege(%s,'dw_analytics','USAGE')", (api_role,)).fetchone()[0]):
                raise ValueError('warehouse schema must not be accessible to API roles')
    with runtime.connect() as connection:
        validate_target(connection, {table: TABLE_COLUMNS[table] for table in TABLES})
        storage = runtime.check_storage(connection)
        identity = connection.execute('SELECT current_database(),current_user').fetchone()
        secure_tables = connection.execute(
            "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
            "WHERE n.nspname='dw_analytics' AND c.relkind='r' AND c.relrowsecurity").fetchone()[0]
        if secure_tables != len(TABLE_NAMES):
            raise ValueError('RLS verification failed')
    set_key('.env', 'WAREHOUSE_TARGET', 'supabase', quote_mode='always')
    return {'project': admin.project_id, 'database': identity[0], 'runtime_user': identity[1],
            'schema': 'dw_analytics', 'rls_tables': secure_tables, 'storage': storage,
            'runtime_profile': str(RUNTIME_PROFILE), 'status': 'READY'}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--admin-config', type=Path, default=Path('.env.warehouse.supabase.admin'))
    parser.add_argument('--print-sql', action='store_true')
    args = parser.parse_args(argv)
    os.chdir(ROOT)
    if args.print_sql:
        print(setup_sql())
        return 0
    values = dict(dotenv_values(args.admin_config, interpolate=False))
    try:
        print(json.dumps(provision(values), indent=2))
        return 0
    except (ValueError, OSError, psycopg.Error) as exc:
        # Do not expose credentials in setup error messages or tracebacks.
        print(json.dumps({'status': 'FAILED', 'error_code': type(exc).__name__,
                          'sqlstate': getattr(exc, 'sqlstate', None),
                          'action': 'Inspect the connection, saved profiles and schema; setup did not activate the hosted target.'}))
        return 1


if __name__ == '__main__':
    raise SystemExit(main())

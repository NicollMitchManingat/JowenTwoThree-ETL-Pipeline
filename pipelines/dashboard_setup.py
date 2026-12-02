"""Provision a SELECT-only dashboard login in the independent Supabase warehouse."""
from __future__ import annotations

import json
import os
import secrets
from pathlib import Path

from dotenv import dotenv_values
from psycopg import sql

from pipelines.dashboard import ROOT, load_payload
from pipelines.load.setup import write_profile
from pipelines.load.target import warehouse_config


def main():
    os.chdir(ROOT)
    admin_values = dict(dotenv_values('.env.warehouse.supabase.admin', interpolate=False))
    admin = warehouse_config(admin_values)
    if admin.target != 'supabase':
        raise ValueError('dashboard setup requires an independent hosted warehouse')
    profile = Path('.env.dashboard')
    existing = dict(dotenv_values(profile, interpolate=False)) if profile.exists() else {}
    login = 'jowen_dashboard_reader'
    username = login + '.' + admin.project_id if admin.host.endswith('.pooler.supabase.com') else login
    matching = (existing.get('WAREHOUSE_PROJECT_ID') == admin.project_id
                and existing.get('WAREHOUSE_DB_USER') == username and existing.get('WAREHOUSE_DB_PASSWORD'))
    password = existing['WAREHOUSE_DB_PASSWORD'] if matching else secrets.token_urlsafe(48)
    with admin.connect() as connection:
        role = connection.execute('SELECT rolcanlogin,rolsuper,rolbypassrls,rolcreatedb,rolcreaterole,rolreplication FROM pg_roles WHERE rolname=%s', (login,)).fetchone()
        if role and (not matching or not role[0] or any(role[1:])):
            raise ValueError('existing dashboard login must have matching credentials and no elevated privileges')
        if role and connection.execute("SELECT pg_has_role(%s,'etl_warehouse_writer','MEMBER')", (login,)).fetchone()[0]:
            raise ValueError('dashboard login must not inherit the warehouse writer role')
        write_profile(profile, dict(admin_values, WAREHOUSE_DB_USER=username, WAREHOUSE_DB_PASSWORD=password))
        if not role:
            connection.execute(sql.SQL('CREATE ROLE {} LOGIN PASSWORD {} NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS INHERIT CONNECTION LIMIT 5').format(sql.Identifier(login), sql.Literal(password)))
        connection.execute(sql.SQL('GRANT etl_reporting_reader TO {}').format(sql.Identifier(login)))
    payload = load_payload()
    print(json.dumps({'status': 'READY', 'role': login, 'project': admin.project_id,
                      'daily_rows': len(payload['daily']), 'profile': str(profile)}))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())

from dataclasses import replace

import pytest

from pipelines.load.target import WarehouseConfig, selected_target, warehouse_config

PROJECT = 'zdknsnxbnmtmaqehbquk'


def profile(**updates):
    return dict({'WAREHOUSE_TARGET': 'supabase', 'WAREHOUSE_PROJECT_ID': PROJECT,
                 'WAREHOUSE_DB_HOST': 'aws-1-ap-southeast-1.pooler.supabase.com',
                 'WAREHOUSE_DB_USER': 'jowen_etl_loader.' + PROJECT,
                 'WAREHOUSE_DB_PASSWORD': 'private-test-secret',
                 'WAREHOUSE_MAX_DATABASE_BYTES': str(500 * 1024 ** 2)}, **updates)


def test_hosted_profile_binds_tls_host_port_user_and_source(monkeypatch):
    monkeypatch.setenv('SUPABASE_DB_USER', 'postgres.thsnbwedxbfrjkrkjdgt')
    target = warehouse_config(profile())
    assert target.target == 'supabase' and target.sslmode == 'require'
    assert target.port == 5432 and target.dbname == 'postgres'
    for changes, message in [
        ({'WAREHOUSE_DB_SSLMODE': 'disable'}, 'TLS'),
        ({'WAREHOUSE_DB_PORT': '6543'}, 'session mode'),
        ({'WAREHOUSE_DB_USER': 'jowen_etl_loader.wrong'}, 'host/user'),
        ({'WAREHOUSE_DB_HOST': 'unrelated.example'}, 'host/user'),
        ({'WAREHOUSE_PROJECT_ID': 'thsnbwedxbfrjkrkjdgt'}, 'POS source'),
        ({'WAREHOUSE_MAX_DATABASE_BYTES': '1'}, 'budget'),
        ({'WAREHOUSE_ALLOW_DEMO': 'true'}, 'demo'),
    ]:
        with pytest.raises(ValueError, match=message):
            warehouse_config(profile(**changes))
    monkeypatch.setenv('SUPABASE_DB_USER', 'postgres.' + PROJECT)
    with pytest.raises(ValueError, match='configured POS'):
        warehouse_config(profile())


def test_direct_endpoint_must_name_project(monkeypatch):
    monkeypatch.setenv('SUPABASE_DB_USER', 'postgres.thsnbwedxbfrjkrkjdgt')
    assert warehouse_config(profile(WAREHOUSE_DB_HOST='db.' + PROJECT + '.supabase.co',
                                    WAREHOUSE_DB_USER='jowen_etl_loader')).target == 'supabase'


def test_hosted_connect_passes_tls_without_exposing_password(monkeypatch):
    monkeypatch.setenv('SUPABASE_DB_USER', 'postgres.thsnbwedxbfrjkrkjdgt')
    captured = {}
    monkeypatch.setattr('pipelines.load.target.psycopg.connect', lambda **kwargs: captured.update(kwargs))
    target = warehouse_config(profile())
    target.connect()
    assert captured['sslmode'] == 'require'
    assert captured['prepare_threshold'] is None
    assert captured['application_name'] == 'jowen_etl_warehouse'
    assert target.password not in repr(target)
    with pytest.raises(ValueError, match='local demo/test'):
        target.for_demo()


def test_demo_never_reads_hosted_profile_or_hosted_environment(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv('WAREHOUSE_TARGET', 'supabase')
    monkeypatch.setenv('WAREHOUSE_DB_HOST', 'db.hosted.supabase.co')
    monkeypatch.setenv('WAREHOUSE_DB_PASSWORD', 'hosted-password')
    (tmp_path / '.env.warehouse.local').write_text('WAREHOUSE_DB_PASSWORD=local-password\n')
    target = warehouse_config(local=True).for_demo()
    assert target.dbname == 'jowen_analytics_demo'
    assert target.password == 'local-password'
    assert target.host == '127.0.0.1'
    assert selected_target(local=True) == 'local'
    assert replace(target, dbname='safe_test').for_demo().dbname == 'safe_test'


def test_hosted_mode_never_falls_back_to_local_credentials(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv('WAREHOUSE_TARGET', 'supabase')
    monkeypatch.delenv('WAREHOUSE_DB_PASSWORD', raising=False)
    (tmp_path / '.env.warehouse.local').write_text('WAREHOUSE_DB_PASSWORD=local-secret\n')
    with pytest.raises(ValueError, match='PASSWORD'):
        warehouse_config()


def test_hosted_storage_uses_database_budget_not_laptop_disk(monkeypatch):
    class Connection:
        def execute(self, query):
            assert query == 'SELECT pg_database_size(current_database())'
            return self
        def fetchone(self):
            return (200,)
    def refuse_disk(*args):
        raise AssertionError('hosted checks must not inspect laptop free space')
    monkeypatch.setattr('pipelines.load.target.shutil.disk_usage', refuse_disk)
    target = WarehouseConfig(target='supabase', maximum_database_bytes=1000, minimum_free_bytes=100)
    assert target.check_storage(Connection(), 50)['database_bytes'] == 200
    with pytest.raises(ValueError, match='budget'):
        target.check_storage(Connection(), 800)


def test_private_profile_roundtrips_special_passwords_without_interpolation(tmp_path):
    from dotenv import dotenv_values

    from pipelines.load.setup import write_profile
    password = "a' b#c\\d${ENVIRONMENT_VARIABLE}"
    path = tmp_path / '.env.warehouse.supabase'
    write_profile(path, {'WAREHOUSE_DB_PASSWORD': password})
    assert dotenv_values(path, interpolate=False)['WAREHOUSE_DB_PASSWORD'] == password


def test_runtime_target_rejects_administrator_before_table_checks():
    from pipelines.load.runner import validate_target
    class Connection:
        def execute(self, query):
            assert 'pg_roles' in query
            return self
        def fetchone(self):
            return ('postgres', False, True, True, True)
    with pytest.raises(ValueError, match='restricted warehouse writer'):
        validate_target(Connection(), {})

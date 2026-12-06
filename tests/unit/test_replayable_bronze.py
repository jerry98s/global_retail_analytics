"""Regression coverage for lossless ingestion and downstream validation."""
import importlib
import json

import pytest

pytestmark = pytest.mark.unit


def parser():
    try:
        module = importlib.import_module('spark.identity_resolution.event_contract')
    except ModuleNotFoundError:
        pytest.fail('Silver replay parser is missing')
    return module.parse_event


def click(**changes):
    value = dict(event_id='E1', event_type='page_view',
                 event_time='2026-09-17T12:00:00+08:00', session_id='s1',
                 client_id='c1', customer_id=None, platform='web',
                 app_version='1.2.0', schema_version='1.2.0', properties={})
    value.update(changes)
    return json.dumps(value).encode()


@pytest.mark.parametrize('payload,reason', [
    (None, 'tombstone'), (b'\xff', 'invalid_utf8'),
    (b'{oops', 'invalid_json'), (b'[]', 'invalid_envelope'),
])
def test_invalid_records_have_explicit_quarantine_reason(payload, reason):
    assert parser()(payload, 'clickstream')['error_reason'] == reason


@pytest.mark.parametrize('payload', [
    b'{"event_id":"a","event_id":"b"}',
    b'{"qty_delta":1e400}',
])
def test_inventory_rejects_ambiguous_or_nonfinite_json(payload):
    assert parser()(payload, 'inventory')['error_reason'] == 'invalid_json'


def test_old_events_are_valid_and_normalized_to_utc_without_lateness_filter():
    result = parser()(click(event_time='2001-01-01T12:00:00+08:00'), 'clickstream')
    assert result['error_reason'] is None
    assert result['event_time'] == '2001-01-01T04:00:00.000000'


@pytest.mark.parametrize('changes,reason', [
    ({'event_time': 'not-a-time'}, 'invalid_event_time'),
    ({'client_id': ' '}, 'missing_client_id'),
    ({'properties': 'not-an-object'}, 'invalid_properties'),
    ({'event_type': 'checkout', 'properties': {'order_id': 'ORDER-ABCDEF123456', 'cart_value': -1}}, 'checkout_invalid_cart_value'),
    ({'event_type': 'checkout', 'properties': {'order_id': 'ORDER-ABCDEF123456', 'cart_value': 'oops'}}, 'checkout_invalid_cart_value'),
    ({'event_type': 'checkout', 'properties': {'order_id': 'ORDER-ABCDEF123456', 'cart_value': 10**400}}, 'checkout_invalid_cart_value'),
])
def test_invalid_business_data_does_not_enter_canonical_events(changes, reason):
    assert parser()(click(**changes), 'clickstream')['error_reason'] == reason


def test_v12_events_replay_without_a_session_instance():
    result = parser()(click(session_instance_id='SI-ignored'), 'clickstream')
    assert result['error_reason'] is None
    assert result['session_instance_id'] is None


def v13(**changes):
    value = dict(schema_version='1.3.0', session_instance_id='SI-1')
    value.update(changes)
    return click(**value)


def test_v13_keeps_the_session_instance():
    result = parser()(v13(session_instance_id=' SI-1 '), 'clickstream')
    assert result['error_reason'] is None
    assert result['session_instance_id'] == 'SI-1'


SIGNED_IN = {'customer_id': 'CUST-000001'}
CONSENT = {'marketing_consent': False, 'consent_source': 'preference_center'}


@pytest.mark.parametrize('changes,reason', [
    ({'session_instance_id': None}, 'missing_session_instance_id'),
    ({'session_instance_id': ' '}, 'missing_session_instance_id'),
    ({'event_type': 'login'}, 'login_missing_customer_id'),
    ({'event_type': 'logout', 'customer_id': ' '}, 'logout_missing_customer_id'),
    ({**SIGNED_IN, 'properties': {'loyalty_id': 'LOYAL-000001', 'loyalty_link_verified': True}},
     'invalid_loyalty_link'),
    ({**SIGNED_IN, 'event_type': 'login', 'properties': {'loyalty_id': 'LOYAL-000001'}}, 'invalid_loyalty_link'),
    ({**SIGNED_IN, 'event_type': 'login', 'properties': {'loyalty_link_verified': 'yes', 'loyalty_id': 'L'}},
     'invalid_loyalty_link'),
    ({'properties': CONSENT}, 'invalid_consent'),
    ({**SIGNED_IN, 'properties': {'marketing_consent': False}}, 'invalid_consent'),
    ({**SIGNED_IN, 'properties': {**CONSENT, 'marketing_consent': 'false'}}, 'invalid_consent'),
])
def test_v13_identity_and_consent_need_explicit_evidence(changes, reason):
    assert parser()(v13(**changes), 'clickstream')['error_reason'] == reason


@pytest.mark.parametrize('changes', [
    {**SIGNED_IN, 'event_type': 'login',
     'properties': {'loyalty_id': 'LOYAL-000099', 'loyalty_link_verified': False}},
    {**SIGNED_IN, 'properties': CONSENT},
])
def test_v13_accepts_well_formed_evidence(changes):
    assert parser()(v13(**changes), 'clickstream')['error_reason'] is None


def inventory(**changes):
    value = dict(event_id='0806905c-5179-4839-a900-b9382cfa1350',
                 event_time='2026-09-17T00:00:00Z', store_id='STORE-001',
                 product_id='PROD-0001', qty_delta=-3, event_type='receipt',
                 scanner_id='SCANNER-01', schema_version='2.0.0')
    return json.dumps({**value, **changes}).encode()


@pytest.mark.parametrize('changes,reason', [
    ({'event_id': 'I1'}, 'invalid_event_id'),
    ({'store_id': 'S1'}, 'invalid_store_id'),
    ({'product_id': 'P1'}, 'invalid_product_id'),
    ({'scanner_id': 'D1'}, 'invalid_scanner_id'),
    ({'scanner_id': None}, 'missing_scanner_id'),
    ({'event_time': '2026-09-17T00:00:00'}, 'invalid_event_time'),
    ({'event_time': '2026-09-17T00:00:00+00:99'}, 'invalid_event_time'),
    ({'event_time': '2026-09-17 00:00:00Z'}, 'invalid_event_time'),
    ({'event_time': '2026-02-30T00:00:00Z'}, 'invalid_event_time'),
    ({'qty_delta': True}, 'invalid_qty_delta'),
    ({'qty_delta': '3'}, 'invalid_qty_delta'),
    ({'qty_delta': 3.0}, 'invalid_qty_delta'),
    ({'qty_delta': 2**31}, 'invalid_qty_delta'),
    ({'qty_delta': -(2**31)-1}, 'invalid_qty_delta'),
    ({'schema_version': '1.0.0'}, 'invalid_schema_version'),
    ({'schema_version': '3.0.0'}, 'invalid_schema_version'),
    ({'event_type': 'shipment'}, 'invalid_event_type'),
    ({'is_late': 'false'}, 'invalid_is_late'),
    ({'is_late': 0}, 'invalid_is_late'),
    ({'is_late': None}, 'invalid_is_late'),
])
def test_invalid_inventory_is_quarantined(changes, reason):
    assert parser()(inventory(**changes), 'inventory')['error_reason'] == reason


def test_inventory_parses_supported_version_and_timestamp_without_sign_restrictions():
    result = parser()(inventory(schema_version='2.1.0', is_late=True,
                                event_time='2026-09-17T00:30:00.25+08:00'), 'inventory')
    assert result['error_reason'] is None
    assert result['qty_delta'] == -3  # No business rule restricts the sign of a receipt.
    assert result['is_late'] is True
    assert result['event_time'] == '2026-09-16T16:30:00.250000'
    assert result['event_date'] == '2026-09-16'
    assert parser()(inventory(qty_delta=-(2**31)), 'inventory')['is_late'] is False
    assert parser()(inventory(qty_delta=2**31 - 1), 'inventory')['error_reason'] is None


@pytest.mark.parametrize('stream', ['clickstream', 'inventory'])
def test_raw_capture_sql_does_not_transform_or_discard_records(stream):
    try:
        module = importlib.import_module('streaming.flink_jobs.raw_bronze')
    except ModuleNotFoundError:
        pytest.fail('Raw Kafka capture implementation is missing')
    source, sink, insert = module.capture_sql({
        'kafka_bootstrap_servers': 'broker:9092', 'clickstream_topic': 'clicks',
        'inventory_topic': 'inventory', 'consumer_group_inventory_bronze': 'capture-inventory',
        'consumer_group_clickstream': 'capture', 'bronze_source_system': 'retail-v1',
    }, stream, 'iceberg')
    assert "'value.format' = 'raw'" in source
    assert "METADATA FROM 'offset'" in source
    assert 'raw_payload BYTES' in source and 'raw_key BYTES' in source
    assert 'WATERMARK' not in source
    assert 'PARTITIONED BY (ingestion_date)' in sink
    assert 'raw_payload' in insert and 'kafka_offset' in insert
    assert all(token not in insert.upper() for token in ('WHERE', 'ROW_NUMBER', 'DISTINCT', 'GROUP BY'))


@pytest.mark.parametrize('stream', ['clickstream', 'inventory'])
def test_bronze_entrypoints_delegate_to_raw_capture(stream, monkeypatch):
    module = importlib.import_module(f'streaming.flink_jobs.{stream}_bronze_job')
    called = []
    monkeypatch.setattr(module, 'run_capture', called.append)
    module.run()
    assert called == [stream]


def test_replay_enums_match_ingestion_schema_contracts():
    from spark.identity_resolution.event_contract import CLICKSTREAM_TYPES, INVENTORY_TYPES
    from streaming.flink_jobs.event_types import CLICKSTREAM_EVENT_TYPES, INVENTORY_EVENT_TYPES

    assert CLICKSTREAM_TYPES == set(CLICKSTREAM_EVENT_TYPES)
    assert INVENTORY_TYPES == set(INVENTORY_EVENT_TYPES)


def test_cloud_flink_step_quotes_and_forwards_source_incarnation():
    import ast
    import shlex
    from pathlib import Path

    from jinja2 import Environment

    path = Path(__file__).resolve().parents[2] / 'orchestration/airflow/dags/streaming_manual_flink_jobs.py'
    tree = ast.parse(path.read_text(encoding='utf-8'))
    function = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == '_flink_step')
    namespace = {}
    exec(compile(ast.Module(body=[function], type_ignores=[]), str(path), 'exec'), namespace)
    dag = next(node for node in ast.walk(tree) if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == 'DAG')
    filter_kw = next((kw for kw in dag.keywords if kw.arg == 'user_defined_filters'), None)
    assert filter_kw is not None, 'DAG must register its shell quoting filter'
    filters = eval(compile(ast.Expression(filter_kw.value), str(path), 'eval'), {'shlex': shlex})
    environment = Environment()
    environment.filters.update(filters)
    template = namespace['_flink_step']('clicks', 'clickstream_bronze_job.py')['HadoopJarStep']['Args'][2]
    # Shell metacharacters remain one literal argument, never executable syntax.
    source_id = "cluster-v2';$(not-a-command)"
    rendered = environment.from_string(template).render(var={'value': {'bronze_source_system': source_id}})
    tokens = shlex.split(rendered)
    assert 'BRONZE_SOURCE_SYSTEM=' + source_id in tokens
    assert '/opt/flink-config-src/flink_jobs/event_contract.py' not in tokens
    script = tokens.index('/opt/flink-config-src/bin/submit_flink_job.sh')
    assert tokens[script + 1:script + 3] == ['clicks', 'clickstream_bronze_job.py']

    template = namespace['_flink_step']('inventory-hourly', 'inventory_silver_job.py')['HadoopJarStep']['Args'][2]
    rendered = environment.from_string(template).render(var={'value': {'artifacts_bucket': 'bundle'}})
    tokens = shlex.split(rendered)
    copy = tokens.index('s3://bundle/spark/identity_resolution/event_contract.py')
    assert tokens[copy - 4:copy + 2] == [
        '&&', 'aws', 's3', 'cp', 's3://bundle/spark/identity_resolution/event_contract.py',
        '/opt/flink-config-src/flink_jobs/event_contract.py',
    ]
    assert copy < tokens.index('/opt/flink-config-src/bin/submit_flink_job.sh')


def test_submit_script_forwards_every_config_variable_to_yarn_containers():
    import re
    from pathlib import Path

    root = Path(__file__).resolve().parents[2]
    script = (root / 'streaming/bin/submit_flink_job.sh').read_text(encoding='utf-8')
    conf = '\n'.join(
        line for line in (root / 'streaming/config/flink_conf.yaml').read_text(encoding='utf-8').splitlines()
        if not line.lstrip().startswith('#')
    )
    jobs = ''.join(p.read_text(encoding='utf-8') for p in (root / 'streaming/flink_jobs').glob('*.py'))
    read_vars = set(re.findall(r'\$\{([A-Z_]+)', conf)) | set(re.findall(r'os\.environ\.get\("([A-Z_]+)"', jobs))
    forwarded = set(re.search(r'forwarded=\(([^)]*)\)', script).group(1).split())
    assert read_vars <= forwarded, f'not forwarded to the JobManager: {sorted(read_vars - forwarded)}'
    assert '-Dcontainerized.master.env.${var}' in script

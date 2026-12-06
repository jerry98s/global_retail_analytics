"""Canonical event validation. Original bytes always remain in Bronze.

Spark and the provisional inventory job use the same inventory parser.
Returns JSON-compatible typed fields without requiring either engine.
"""
from __future__ import annotations

import json
import math
import re
from datetime import datetime, timezone

CLICKSTREAM_TYPES = {'page_view', 'product_view', 'search', 'add_to_cart',
                    'remove_from_cart', 'checkout_start', 'checkout', 'login', 'logout', 'error'}
INVENTORY_TYPES = {'sale_deduction', 'receipt', 'adjustment', 'transfer'}
INVENTORY_ID_PATTERNS = {
    'event_id': re.compile(r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}', re.IGNORECASE),
    'store_id': re.compile(r'STORE-[0-9]{3}'),
    'product_id': re.compile(r'PROD-[0-9]{4}'),
    'scanner_id': re.compile(r'SCANNER-[0-9]{2}'),
}
INVENTORY_VERSION = re.compile(r'2\.[0-9]+\.[0-9]+')
INVENTORY_TIME = re.compile(
    r'([0-9]{4}-[0-9]{2}-[0-9]{2})[Tt]([0-9]{2}:[0-9]{2}:[0-9]{2})'
    r'(?:\.([0-9]+))?([Zz]|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])'
)
# Envelope 1.3.0 adds session_instance_id and the identity/consent evidence
# rules below. Older events replay unchanged with session_instance_id NULL.
CLICKSTREAM_V13 = (1, 3, 0)
CONSENT_FLAGS = ('marketing_consent', 'analytics_consent')


def _inventory_timestamp(value: str) -> datetime:
    match = INVENTORY_TIME.fullmatch(value)
    if match is None:
        raise ValueError('Inventory event_time must have an explicit RFC 3339 timezone')
    date, time, fraction, zone = match.groups()
    # Six digits work on the older Python runtime used in EMR as well as locally.
    microseconds = (fraction or '').ljust(6, '0')[:6]
    offset = '+00:00' if zone.lower() == 'z' else zone
    return datetime.fromisoformat(f'{date}T{time}.{microseconds}{offset}')


def _clickstream_v13_error(event: dict, properties: dict, customer: str | None) -> str | None:
    instance = event.get('session_instance_id')
    if not isinstance(instance, str) or not instance.strip():
        return 'missing_session_instance_id'
    if event['event_type'] in ('login', 'logout') and customer is None:
        return event['event_type'] + '_missing_customer_id'
    if 'loyalty_id' in properties or 'loyalty_link_verified' in properties:
        loyalty = properties.get('loyalty_id')
        if (event['event_type'] != 'login' or not isinstance(loyalty, str) or not loyalty.strip()
                or not isinstance(properties.get('loyalty_link_verified'), bool)):
            return 'invalid_loyalty_link'
    if any(flag in properties for flag in CONSENT_FLAGS):
        source = properties.get('consent_source')
        if (customer is None or not isinstance(source, str) or not source.strip()
                or any(not isinstance(properties[f], bool) for f in CONSENT_FLAGS if f in properties)):
            return 'invalid_consent'
    return None


def _object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('duplicate JSON key')
        result[key] = value
    return result


def _reject_constant(value):
    raise ValueError(f'Non-finite JSON number: {value}')


def _finite_float(value):
    number = float(value)
    if not math.isfinite(number):
        raise ValueError('JSON number exceeds finite range')
    return number


def parse_event(payload: bytes | None, stream: str) -> dict:
    if stream not in {'clickstream', 'inventory'}:
        raise ValueError(f'Unknown stream: {stream}')

    def invalid(reason):
        return {'error_reason': reason}

    if payload is None:
        return invalid('tombstone')
    try:
        text = bytes(payload).decode('utf-8', errors='strict')
    except UnicodeDecodeError:
        return invalid('invalid_utf8')
    try:
        if stream == 'inventory':
            event = json.loads(text, object_pairs_hook=_object, parse_constant=_reject_constant,
                               parse_float=_finite_float)
        else:
            event = json.loads(text)
    except (ValueError, RecursionError):
        return invalid('invalid_json')
    if not isinstance(event, dict):
        return invalid('invalid_envelope')

    required = ['event_id', 'event_type', 'schema_version']
    required += ['session_id', 'client_id', 'platform', 'app_version'] if stream == 'clickstream' else ['store_id', 'product_id', 'scanner_id']
    for field in required:
        if not isinstance(event.get(field), str) or not event[field].strip():
            return invalid('missing_' + field)
    allowed = CLICKSTREAM_TYPES if stream == 'clickstream' else INVENTORY_TYPES
    if event['event_type'] not in allowed:
        return invalid('invalid_event_type')
    if stream == 'inventory':
        if not INVENTORY_VERSION.fullmatch(event['schema_version']):
            return invalid('invalid_schema_version')
        for field, pattern in INVENTORY_ID_PATTERNS.items():
            if not pattern.fullmatch(event[field]):
                return invalid('invalid_' + field)
    elif not re.fullmatch(r'\d+\.\d+\.\d+', event['schema_version']):
        return invalid('invalid_schema_version')
    try:
        timestamp = (_inventory_timestamp(event['event_time']) if stream == 'inventory'
                     else datetime.fromisoformat(event['event_time'].replace('Z', '+00:00')))
        if timestamp.tzinfo is None:
            return invalid('invalid_event_time')
        timestamp = timestamp.astimezone(timezone.utc)
    except (KeyError, AttributeError, ValueError, TypeError, OverflowError):
        return invalid('invalid_event_time')

    result = {field: event[field] for field in required}
    result.update(event_time=timestamp.replace(tzinfo=None).isoformat(timespec='microseconds'),
                  event_date=timestamp.date().isoformat(), error_reason=None)
    if stream == 'clickstream':
        if event['platform'] not in {'web', 'ios', 'android'}:
            return invalid('invalid_platform')
        if not re.fullmatch(r'\d+\.\d+\.\d+', event['app_version']):
            return invalid('invalid_app_version')
        properties = event.get('properties')
        if not isinstance(properties, dict):
            return invalid('invalid_properties')
        customer = event.get('customer_id')
        if customer is not None and not isinstance(customer, str):
            return invalid('invalid_customer_id')
        if event['event_type'] == 'checkout':
            order = properties.get('order_id')
            if not isinstance(order, str) or not re.fullmatch(r'ORDER-[A-Z0-9]{12}', order):
                return invalid('checkout_invalid_order_id')
            cart = properties.get('cart_value')
            if type(cart) not in (float, int) or not 0 <= cart <= 1e308 or not math.isfinite(cart):
                return invalid('checkout_invalid_cart_value')
        customer = customer.strip() or None if customer is not None else None
        instance = None
        if tuple(int(part) for part in event['schema_version'].split('.')) >= CLICKSTREAM_V13:
            error = _clickstream_v13_error(event, properties, customer)
            if error:
                return invalid(error)
            instance = event['session_instance_id'].strip()
        result.update(customer_id=customer, session_instance_id=instance,
                      client_id=event['client_id'].strip(),
                      properties=json.dumps(properties, separators=(',', ':'), sort_keys=True))
    else:
        delta = event.get('qty_delta')
        if type(delta) is not int or not -(2**31) <= delta < 2**31:
            return invalid('invalid_qty_delta')
        late = event.get('is_late', False)
        if not isinstance(late, bool):
            return invalid('invalid_is_late')
        result.update(qty_delta=delta, is_late=late)
    return result

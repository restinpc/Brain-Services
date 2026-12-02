"""Exercise actual AIS parser methods without credentials, network or a database."""
import ast
import contextlib
import copy
from datetime import datetime, timezone
import io
import json
import math
from pathlib import Path
import unittest
from unittest.mock import Mock
from urllib.parse import urlsplit


def load_methods():
    path = Path(__file__).resolve().parents[1] / 'parser/WorldMonitor_ais_maritime.py'
    source = ast.parse(path.read_text(encoding='utf-8'))
    names = {'_si', '_json_limit', '_extract_vessels_from_any',
             '_worldmonitor_snapshot_payload', '_fetch_worldmonitor_snapshot',
             '_fetch_custom_snapshot', '_fetch_aishub_vessels', 'AISCollector'}
    tree = ast.Module(body=[node for node in source.body if isinstance(
        node, (ast.FunctionDef, ast.ClassDef)) and node.name in names], type_ignores=[])
    ns = dict(datetime=datetime, timezone=timezone, json=json, math=math,
              urlsplit=urlsplit, build_session=lambda: object(), WM_API_KEY='fixture',
              WM_AIS_API_URLS=['https://www.worldmonitor.app/api/maritime/v1/get-vessel-snapshot'],
              WM_TRY_LEGACY=False, WM_LEGACY_URLS=['https://example.invalid/api/ais-snapshot'],
              AIS_SNAPSHOT_URL='', AISHUB_USERNAME='', AISHUB_API_URL='https://example.invalid/',
              AIS_INTERVAL_MIN='60', AIS_LATMIN='-90', AIS_LATMAX='90', AIS_LONMIN='-180', AIS_LONMAX='180',
              _request_json=Mock(return_value=None),
              _fetch_aisstream_vessels=Mock(return_value=(None, {}, 'error')))
    exec(compile(tree, str(path), 'exec'), ns)
    return ns


def envelope(vessels=3):
    return {'dataAvailable': True, 'fetchedAt': 1796217600123,
            'snapshot': {'snapshotAt': 1796217600123, 'sequence': 9007199254740993,
                         'status': {'connected': True, 'vessels': vessels, 'messages': 5},
                         'densityZones': [{'id': 'fixture-density', 'shipsPerDay': 2.5}],
                         'disruptions': [{'id': 'fixture-gap', 'vesselCount': 3}],
                         'candidateReports': [{'mmsi': '123456789', 'lat': 1.25, 'lon': 2.5}]}}


class AISContractTests(unittest.TestCase):
    def setUp(self):
        self.ns = load_methods()
        self.out = contextlib.redirect_stdout(io.StringIO())
        self.out.__enter__()
        self.addCleanup(self.out.__exit__, None, None, None)

    def collector(self):
        collector = self.ns['AISCollector']('vlad_wm_ais_snapshot')
        collector.ensure_table = Mock()
        collector.get_db_connection = Mock()
        return collector

    def test_current_envelope_uses_canonical_header_and_saves_source_fields_exactly(self):
        payload = envelope()
        original = copy.deepcopy(payload)
        self.ns['_request_json'].return_value = payload
        collector = self.collector()
        collector.process()
        request = self.ns['_request_json'].call_args
        self.assertEqual(request.kwargs['headers'], {'X-WorldMonitor-Key': 'fixture', 'Accept': 'application/json'})
        conn = collector.get_db_connection.return_value
        row = conn.cursor.return_value.execute.call_args.args[1]
        self.assertEqual(row[:4], (9007199254740993, '1796217600123', 'connected', 1))
        self.assertEqual(json.loads(row[4]), payload['snapshot']['disruptions'])
        self.assertEqual(json.loads(row[5]), payload['snapshot']['densityZones'])
        self.assertEqual(json.loads(row[7]), payload['snapshot']['candidateReports'])
        self.assertEqual(row[8], 3)
        self.assertEqual(row[9:], ('2026-12-02 13:00:00', '2026-12-02 13:20:00'))
        conn.commit.assert_called_once()
        self.assertEqual(payload, original)

    def test_truthful_zero_vessels_is_saved_as_zero(self):
        payload = envelope(0)
        payload['snapshot'].update(densityZones=[], disruptions=[], candidateReports=[])
        self.ns['_request_json'].return_value = payload
        collector = self.collector()
        collector.process()
        row = collector.get_db_connection.return_value.cursor.return_value.execute.call_args.args[1]
        self.assertEqual((row[2], row[3], row[6], row[8]), ('connected', 0, 0, 0))

    def test_proto_decimal_strings_preserve_integer_precision(self):
        payload = envelope()
        for field in ('snapshotAt', 'sequence'):
            payload['snapshot'][field] = str(payload['snapshot'][field])
        payload['fetchedAt'] = str(payload['fetchedAt'])
        payload['snapshot']['status']['vessels'] = '3'
        result = self.ns['_worldmonitor_snapshot_payload'](payload)
        self.assertEqual(result['sequence'], 9007199254740993)
        self.assertEqual(result['totalVessels'], 3)

    def test_repeated_cached_snapshot_keeps_original_hour_and_observation_time(self):
        self.ns['_request_json'].return_value = envelope()
        collector = self.collector()
        collector.process()
        collector.process()
        cursor = collector.get_db_connection.return_value.cursor.return_value
        rows = [call.args[1] for call in cursor.execute.call_args_list]
        self.assertEqual(rows[0], rows[1])
        self.assertEqual(rows[0][9:], ('2026-12-02 13:00:00', '2026-12-02 13:20:00'))
        self.assertIn('ON DUPLICATE KEY UPDATE', cursor.execute.call_args.args[0])

    def test_disconnected_provider_status_is_not_relabelled_connected(self):
        payload = envelope()
        payload['snapshot']['status']['connected'] = False
        self.assertEqual(self.ns['_worldmonitor_snapshot_payload'](payload)['status'], 'offline')

    def test_unavailable_missing_and_malformed_envelopes_never_save(self):
        bad = [None, [], {}, {'error': 'access denied'}]
        for field, value in [('dataAvailable', False), ('dataAvailable', 'true'), ('fetchedAt', 0),
                             ('fetchedAt', float('nan')), ('snapshot', {}), ('snapshot', [])]:
            payload = envelope()
            payload[field] = value
            bad.append(payload)
        for field, value in [('status', {}), ('densityZones', {}), ('disruptions', None),
                             ('candidateReports', {}), ('snapshotAt', 0), ('sequence', -1),
                             ('sequence', True), ('sequence', 1.5), ('sequence', 9223372036854775808),
                             ('sequence', float(9007199254740993)),
                             ('snapshotAt', 10**25), ('disruptions', ['bad-row']),
                             ('densityZones', [None]), ('candidateReports', ['bad-row'])]:
            payload = envelope()
            payload['snapshot'][field] = value
            bad.append(payload)
        for field in ('snapshotAt', 'sequence', 'densityZones', 'disruptions', 'status'):
            payload = envelope()
            del payload['snapshot'][field]
            bad.append(payload)
        for value in (None, True, -1, 0.5, 'not-a-count', 2147483648):
            payload = envelope()
            payload['snapshot']['status']['vessels'] = value
            bad.append(payload)
        for payload in bad:
            with self.subTest(payload=payload):
                self.ns['_request_json'].return_value = payload
                collector = self.collector()
                with self.assertRaises(SystemExit) as caught:
                    collector.process()
                self.assertEqual(caught.exception.code, 2)
                collector.get_db_connection.assert_not_called()

    def test_unavailable_worldmonitor_falls_through_to_existing_custom_snapshot(self):
        self.ns['AIS_SNAPSHOT_URL'] = 'https://example.invalid/snapshot'
        legacy = {'source': 'owned-feed', 'sequence': 7, 'timestamp': 'source-time',
                  'status': 'connected', 'density': {}, 'disruptions': [], 'totalVessels': 2}
        self.ns['_request_json'].side_effect = [{'dataAvailable': False, 'fetchedAt': 0}, legacy]
        self.assertEqual(self.collector().fetch_snapshot(), legacy)
        self.assertEqual(self.ns['_request_json'].call_count, 2)

    def test_opt_in_legacy_worldmonitor_remains_compatible(self):
        self.ns['WM_TRY_LEGACY'] = True
        legacy = {'sequence': 7, 'timestamp': 'source-time', 'status': 'connected',
                  'density': {}, 'disruptions': [], 'candidateReports': [], 'totalVessels': 2}
        self.ns['_request_json'].side_effect = [None, legacy]
        result = self.collector().fetch_snapshot()
        self.assertEqual(result, dict(legacy, source='worldmonitor'))
        self.assertEqual(result['timestamp'], 'source-time')

    def test_legacy_flat_fetched_at_does_not_trigger_envelope_unwrap(self):
        self.ns['WM_AIS_API_URLS'] = ['https://example.invalid/api/ais-snapshot']
        legacy = {'fetchedAt': 'source-time', 'status': 'connected', 'totalVessels': 2}
        self.ns['_request_json'].return_value = legacy
        self.assertEqual(self.collector().fetch_snapshot(), dict(legacy, source='worldmonitor'))

    def test_legacy_custom_keeps_collection_clock_for_deduplication(self):
        collector = self.collector()
        collector.fetch_snapshot = Mock(return_value={'timestamp': 'legacy-source-time', 'totalVessels': 2})
        before = datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)
        collector.process()
        after = datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)
        row = collector.get_db_connection.return_value.cursor.return_value.execute.call_args.args[1]
        observed = datetime.strptime(row[10], '%Y-%m-%d %H:%M:%S')
        self.assertLessEqual(before, observed)
        self.assertLessEqual(observed, after)
        self.assertEqual(row[1], 'legacy-source-time')

    def test_existing_aishub_extract_and_error_contract_remain_compatible(self):
        self.ns['AISHUB_USERNAME'] = 'fixture'
        vessels = [{'MMSI': 123456789, 'LATITUDE': 1.25, 'LONGITUDE': 2.5, 'SOG': 3.5}]
        self.ns['_request_json'].return_value = [{'ERROR': False, 'FORMAT': 'HUMAN'}, vessels]
        result = self.ns['_fetch_aishub_vessels'](object())
        self.assertEqual(result, (vessels, {'ERROR': False, 'FORMAT': 'HUMAN'}, 'ok'))
        self.assertEqual(self.ns['_request_json'].call_args.kwargs['params']['format'], 1)
        self.ns['_request_json'].return_value = [{'ERROR': True, 'ERROR_MESSAGE': 'Invalid username'}]
        self.assertEqual(self.ns['_fetch_aishub_vessels'](object())[2], 'error')


if __name__ == '__main__':
    unittest.main()

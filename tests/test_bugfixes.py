"""Regression tests for critical bugfixes and Raspberry Pi 5 stability hardening."""
import json
import time
from datetime import datetime, timedelta
from unittest.mock import MagicMock, patch

import pytest


class TestBrokersBugfixes:
    """Regression tests for Brokers API and BrokerManager."""

    def test_create_broker_returns_201_valid_json(self, auth_client, app):
        """POST /api/v1/brokers/ must return 201 (not 500 from double tuple)."""
        with patch('mqttui.routes.brokers.get_broker_manager') as mock_mgr_fn:
            mock_mgr = MagicMock()
            mock_mgr_fn.return_value = mock_mgr
            resp = auth_client.post('/api/v1/brokers/', json={
                'name': 'RPi Broker',
                'host': 'mqtt',
                'port': 1883,
                'username': 'iot',
                'password': 'secret-password',
                'topics': '#',
            })
            assert resp.status_code == 201
            body = resp.get_json()
            assert body['status'] == 'success'
            assert body['data']['broker']['name'] == 'RPi Broker'
            assert body['data']['broker']['host'] == 'mqtt'
            assert body['data']['broker']['has_password'] is True

    def test_update_broker_blank_password_preserves_existing(self, auth_client, app):
        """PUT /api/v1/brokers/<id> with empty password must not wipe saved password."""
        from mqttui.models import Broker
        from mqttui.extensions import sa

        with patch('mqttui.routes.brokers.get_broker_manager', return_value=MagicMock()):
            cr = auth_client.post('/api/v1/brokers/', json={
                'name': 'Auth Broker',
                'host': 'mqtt',
                'port': 1883,
                'username': 'iot',
                'password': 'keep-this-password',
            })
            assert cr.status_code == 201
            broker_id = cr.get_json()['data']['broker']['id']

            ur = auth_client.put(f'/api/v1/brokers/{broker_id}', json={
                'name': 'Auth Broker Renamed',
                'host': 'mqtt',
                'port': 1883,
                'username': 'iot',
                'password': '',
            })
            assert ur.status_code == 200
            assert ur.get_json()['data']['broker']['name'] == 'Auth Broker Renamed'

        with app.app_context():
            broker = sa.session.get(Broker, broker_id)
            assert broker.password == 'keep-this-password'

    def test_managed_connection_uses_connect_async_and_keepalive(self):
        """ManagedConnection.start() should use connect_async + loop_start for auto-reconnect."""
        from mqttui.broker_manager import ManagedConnection

        conn = ManagedConnection(
            broker_id=1, name='Default', host='mqtt', port=1883, keepalive=45
        )
        conn.client = MagicMock()
        conn.start()
        conn.client.connect_async.assert_called_once_with('mqtt', 1883, keepalive=45)
        conn.client.loop_start.assert_called_once()


class TestSQLiteRetentionAndCleanup:
    """Regression tests for SQLite limits, retention, and WAL maintenance."""

    def test_max_messages_small_cap_does_not_wipe_table(self, tmp_path):
        """When max_messages <= 1000, cleanup must keep messages instead of deleting all."""
        from mqttui.database import MessageDatabase

        db_path = str(tmp_path / 'sub' / 'messages.db')
        db = MessageDatabase(db_path, max_messages=20)
        try:
            now = datetime.now()
            for i in range(35):
                topic = 'old/topic' if i < 15 else 'active/topic'
                db.store_message(topic=topic, payload=f'msg-{i}', timestamp=now + timedelta(seconds=i))

            # Force a check to guarantee deterministic bound
            db._cleanup_old_messages(force=True)
            remaining = db.get_message_count()
            assert 0 < remaining <= 20

            # Orphaned topic with 0 messages should be removed
            topics = {t['topic'] for t in db.get_topics()}
            assert 'active/topic' in topics
            assert 'old/topic' not in topics
        finally:
            db.close()

    def test_cleanup_old_data_and_size_stats(self, tmp_path):
        """cleanup_old_data removes expired rows, keeps fresh ones, and reports WAL size."""
        from mqttui.database import MessageDatabase

        db_path = str(tmp_path / 'retention.db')
        db = MessageDatabase(db_path, max_messages=500)
        try:
            old_ts = datetime.now() - timedelta(days=45)
            recent_ts = datetime.now() - timedelta(hours=1)
            db.store_message(topic='stale/sensor', payload='old', timestamp=old_ts)
            db.store_message(topic='fresh/sensor', payload='new', timestamp=recent_ts)

            deleted = db.cleanup_old_data(days=30)
            assert deleted == 1
            assert db.get_message_count() == 1

            topics = [t['topic'] for t in db.get_topics()]
            assert topics == ['fresh/sensor']

            stats = db.get_database_size()
            assert 'wal_bytes' in stats
            assert stats['size_bytes'] > 0
            assert stats['message_count'] == 1
        finally:
            db.close()

    def test_run_db_maintenance_prunes_messages_and_alerts(self, app):
        """run_db_maintenance enforces DB_CLEANUP_DAYS and DB_MAX_ALERTS."""
        from mqttui.app import run_db_maintenance
        from mqttui.rules.models import AlertHistory
        from mqttui.extensions import sa
        import mqttui.extensions as ext

        app.config['DB_CLEANUP_DAYS'] = 7
        app.config['DB_MAX_ALERTS'] = 5

        ext.db.store_message('old/t', 'p', timestamp=datetime.now() - timedelta(days=10))
        ext.db.store_message('new/t', 'p', timestamp=datetime.now())

        with app.app_context():
            for i in range(10):
                sa.session.add(AlertHistory(
                    rule_id=1, rule_name='R', topic='t', severity='info',
                    message=f'alert-{i}', fired_at=datetime.utcnow(),
                ))
            sa.session.commit()

        run_db_maintenance(app)

        assert ext.db.get_message_count() == 1
        with app.app_context():
            assert AlertHistory.query.count() == 5


class TestRulesAndAlertsBugfixes:
    """Regression tests for Rules UI/engine and Alerts."""

    def test_rule_form_has_conditional_required_and_raw_placeholders(self, auth_client):
        """Hidden Telegram/Slack inputs must use :required, not static required."""
        resp = auth_client.get('/partials/rules/form')
        assert resp.status_code == 200
        html = resp.data.decode()
        assert ":required=\"form.action_type === 'telegram'\"" in html
        assert ":required=\"form.action_type === 'slack'\"" in html
        assert '{{topic}}' in html
        assert '{{payload}}' in html
        assert 'data-rule=' in html

    def test_rule_engine_persists_fire_count_and_handles_type_mismatch(self, app):
        """Firing a rule must persist fire_count in SQLite and not crash on TypeError."""
        from mqttui.rules.models import Rule
        from mqttui.rules.engine import RuleEngine
        from mqttui.rules.evaluator import evaluate
        from mqttui.extensions import sa
        from mqttui.events import mqtt_message_received

        # Evaluator should safely return False on incompatible comparison types
        assert evaluate({'path': 'temp', 'op': 'gt', 'value': 30}, {'temp': 'not-a-number'}) is False
        assert evaluate({'path': 'temp', 'op': 'gt', 'value': 30}, {'temp': None}) is False

        with app.app_context():
            rule = Rule(
                name='Persist Count Rule',
                trigger_topic='sensors/+/temp',
                condition_json=json.dumps({'path': 'temp', 'op': 'gt', 'value': 20}),
                action_json=json.dumps({'type': 'log', 'severity': 'info', 'message': 'hi'}),
                enabled=True,
                rate_limit_per_min=10,
                schedule_cron='*/5 * * * *',
            )
            sa.session.add(rule)
            sa.session.commit()
            rule_id = rule.id

        engine = RuleEngine(app)
        engine._scheduler = MagicMock()
        engine._scheduler.get_jobs.return_value = []
        engine.connect()
        try:
            # Verify scheduled job args contain only picklable rule_id (no Flask app)
            add_call = engine._scheduler.add_job.call_args
            assert add_call[1]['args'] == [rule_id]

            mqtt_message_received.send(
                'test',
                topic='sensors/room1/temp',
                payload=json.dumps({'temp': 25}),
                timestamp=datetime.utcnow(),
                qos=0,
                retain=False,
            )

            with app.app_context():
                refreshed = sa.session.get(Rule, rule_id)
                assert refreshed.fire_count == 1
                assert refreshed.last_fired is not None
        finally:
            engine.disconnect()

    def test_slack_ssrf_blocked(self, auth_client):
        """Creating a Slack rule pointing to localhost must be rejected by SSRF filter."""
        resp = auth_client.post('/api/v1/rules/', json={
            'name': 'Bad Slack',
            'trigger_topic': 'test/#',
            'action': {'type': 'slack', 'webhook_url': 'http://127.0.0.1:8080/hook'},
        })
        assert resp.status_code == 400
        assert resp.get_json()['error']['code'] == 'SSRF_BLOCKED'

    def test_alerts_partial_includes_error_severity_option(self, auth_client):
        """Alerts filter dropdown must include error severity for failed webhooks."""
        resp = auth_client.get('/partials/alerts')
        assert resp.status_code == 200
        assert b'value="error"' in resp.data


class TestAnalyticsAndFrontendBugfixes:
    """Regression tests for Analytics window/bounds and Message Flow Reset/Clear."""

    def test_analytics_respects_window_and_max_topics(self, auth_client):
        """TopicAnalytics respects max_topics bound and window sorting."""
        from mqttui.analytics import TopicAnalytics

        a = TopicAnalytics(max_topics=3)
        now = time.time()
        for i in range(5):
            a.record(f'topic/{i}', '{"v": 1}', now + i)
        assert len(a._timestamps) == 3

        # Topic with 2 recent msgs within 10s vs topic with 5 older msgs (30s ago)
        b = TopicAnalytics()
        for i in range(5):
            b.record('older/topic', '{"v": 1}', now - 30)
        for i in range(2):
            b.record('recent/topic', '{"v": 1}', now - 2)
        stats_10s = b.get_all_stats(limit=10, window=10)
        assert stats_10s[0]['topic'] == 'recent/topic'
        assert stats_10s[0]['rate_in_window'] == 2.0

    def test_index_has_clear_and_node_inspector_without_reset(self, auth_client):
        """Dashboard includes Fullscreen, Clear, and Node Inspector, without Reset button."""
        resp = auth_client.get('/')
        assert resp.status_code == 200
        html = resp.data.decode()
        assert 'id="fullscreen-btn"' in html
        assert 'id="clear-nodes-btn"' in html
        assert 'id="reset-nodes-btn"' not in html
        assert 'id="network-stage"' in html
        assert 'id="node-inspector"' in html

        js_resp = auth_client.get('/static/script.js')
        assert js_resp.status_code == 200
        js = js_resp.data.decode()
        assert 'resetNetworkLayout' not in js
        assert 'reset-nodes-btn' not in js
        assert 'nodeMetaMap' in js
        assert 'openNodeInspector' in js
        assert 'detectNodeKind' in js
        assert 'recordNodeMetadata' in js
        assert 'filterMessagesByTopic' in js
        assert 'parseUtcTimestamp' in js
        assert 'resizeNetworkCanvas' in js
        assert "network.setSize('100%', '100%')" in js

        css_resp = auth_client.get('/static/styles.css')
        assert css_resp.status_code == 200
        css = css_resp.data.decode()
        assert '#network-stage' in css
        assert 'overflow: hidden' in css

    def test_utc_timestamps_have_explicit_z_suffix(self, auth_client, app):
        """Backend APIs and WebSocket payloads emit explicit UTC ISO-8601 timestamps ending with Z."""
        from datetime import timezone
        from mqttui.helpers import format_utc_iso
        from mqttui.app import _on_mqtt_message
        import mqttui.extensions as ext

        # Unit checks on helper
        tz_mx = timezone(timedelta(hours=-6))
        dt_mx = datetime(2026, 12, 12, 0, 44, 0, tzinfo=tz_mx)
        assert format_utc_iso(dt_mx) == '2026-12-12T06:44:00.000000Z'
        assert format_utc_iso('2026-12-12 06:44:00.123456') == '2026-12-12T06:44:00.123456Z'
        assert format_utc_iso('2026-12-12T06:44:00') == '2026-12-12T06:44:00Z'

        # WebSocket + DB persistence path
        captured = []
        mock_emitter = MagicMock()
        mock_emitter.enqueue.side_effect = captured.append
        with patch('mqttui.socketio_batch.get_batch_emitter', return_value=mock_emitter):
            _on_mqtt_message(
                'test',
                topic='tz/test',
                payload='{"ok": true}',
                timestamp=datetime(2026, 12, 12, 6, 44, 0, tzinfo=timezone.utc),
                qos=0,
                retain=False,
            )

        assert len(captured) == 1
        assert captured[0]['timestamp'].endswith('Z')

        # API v1 messages response
        r1 = auth_client.get('/api/v1/messages?topic=tz/test')
        assert r1.status_code == 200
        msgs_v1 = r1.get_json()['data']['messages']
        assert len(msgs_v1) == 1
        assert msgs_v1[0]['timestamp'].endswith('Z')

        # Legacy API messages response
        r2 = auth_client.get('/api/messages?topic=tz/test')
        assert r2.status_code == 200
        msgs_legacy = r2.get_json()['messages']
        assert len(msgs_legacy) == 1
        assert msgs_legacy[0]['timestamp'].endswith('Z')

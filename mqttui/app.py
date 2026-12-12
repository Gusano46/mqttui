import os
from datetime import datetime, timedelta

import structlog
from flask import Flask

from mqttui.extensions import socketio, sa, login_manager
from mqttui.events import mqtt_message_received, rule_fired, alert_triggered
from mqttui.helpers import format_utc_iso
from mqttui.logging_config import configure_logging
import mqttui.state as state

_active_app = None
_socketio_handlers_registered = False


def _register_socketio_handlers():
    """Register WebSocket connect/disconnect handlers once to track active clients."""
    global _socketio_handlers_registered
    if _socketio_handlers_registered:
        return
    _socketio_handlers_registered = True

    @socketio.on('connect')
    def _handle_ws_connect():
        state.active_websockets += 1
        try:
            from debug_bar import debug_bar
            debug_bar.record('performance', 'active_websockets', state.active_websockets)
        except Exception:
            pass

    @socketio.on('disconnect')
    def _handle_ws_disconnect():
        state.active_websockets = max(0, state.active_websockets - 1)
        try:
            from debug_bar import debug_bar
            debug_bar.record('performance', 'active_websockets', state.active_websockets)
        except Exception:
            pass


def run_db_maintenance(app=None):
    """Enforce DB_CLEANUP_DAYS, max message cap, AlertHistory cap, and WAL checkpoint."""
    target_app = app or _active_app
    if target_app is None:
        return

    log = structlog.get_logger(__name__)
    import mqttui.extensions as ext

    days = int(target_app.config.get('DB_CLEANUP_DAYS', 30))
    max_alerts = int(target_app.config.get('DB_MAX_ALERTS', 2000))

    # 1. Clean up old MQTT messages and reclaim WAL/free pages
    if ext.db:
        try:
            deleted_old = ext.db.cleanup_old_data(days)
            ext.db._cleanup_old_messages(force=True)
            log.info("Scheduled SQLite message maintenance completed",
                     deleted_by_age=deleted_old, retention_days=days)
        except Exception as e:
            log.error("Scheduled message DB maintenance failed", error=str(e))

    # 2. Prune AlertHistory by age and max row count
    try:
        with target_app.app_context():
            from mqttui.rules.models import AlertHistory
            cutoff = datetime.utcnow() - timedelta(days=days)
            deleted_alerts = AlertHistory.query.filter(
                AlertHistory.fired_at < cutoff
            ).delete(synchronize_session=False)

            total_alerts = AlertHistory.query.count()
            if total_alerts > max_alerts:
                excess = total_alerts - max_alerts
                old_ids = [
                    row[0] for row in sa.session.query(AlertHistory.id)
                    .order_by(AlertHistory.id.asc())
                    .limit(excess)
                    .all()
                ]
                if old_ids:
                    deleted_alerts += AlertHistory.query.filter(
                        AlertHistory.id.in_(old_ids)
                    ).delete(synchronize_session=False)

            if deleted_alerts:
                sa.session.commit()
                log.info("Pruned AlertHistory records", deleted=deleted_alerts)
    except Exception as e:
        log.error("Scheduled AlertHistory maintenance failed", error=str(e))
        try:
            with target_app.app_context():
                sa.session.rollback()
        except Exception:
            pass


def _on_mqtt_message(sender, **kwargs):
    """Forward MQTT messages to WebSocket clients and persist to database."""
    topic = kwargs['topic']
    payload = kwargs['payload']
    timestamp = kwargs['timestamp']
    qos = kwargs.get('qos', 0)
    retain = kwargs.get('retain', False)

    # Emit to connected browsers via batch emitter (100ms batching)
    from mqttui.socketio_batch import get_batch_emitter
    emitter = get_batch_emitter()
    msg_data = {
        'topic': topic,
        'payload': payload,
        'timestamp': format_utc_iso(timestamp),
        'retain': retain,
        'broker_id': kwargs.get('broker_id'),
        'broker_name': kwargs.get('broker_name'),
    }
    if emitter:
        emitter.enqueue(msg_data)
    else:
        socketio.emit('mqtt_message', msg_data)

    # Persist to database
    import mqttui.extensions as ext
    if ext.db:
        try:
            ext.db.store_message(
                topic=topic, payload=payload,
                timestamp=timestamp, qos=qos, retain=retain,
            )
        except Exception as e:
            structlog.get_logger(__name__).error("Failed to store message", error=str(e))


def create_app(config=None):
    """Application factory for mqttui."""
    app = Flask(
        __name__,
        static_folder='../static',
        template_folder='../templates'
    )

    # Load config from environment variables
    app.config['SECRET_KEY'] = os.getenv('SECRET_KEY', 'your-secret-key')
    app.config['DEBUG'] = os.getenv('DEBUG', 'False').lower() in ('true', '1', 't')
    app.config['HOST'] = os.getenv('HOST', '0.0.0.0')
    app.config['PORT'] = int(os.getenv('PORT', 5000))
    app.config['MQTT_BROKER'] = os.getenv('MQTT_BROKER', 'localhost')
    app.config['MQTT_PORT'] = int(os.getenv('MQTT_PORT', 1883))
    app.config['MQTT_USERNAME'] = os.getenv('MQTT_USERNAME')
    app.config['MQTT_PASSWORD'] = os.getenv('MQTT_PASSWORD')
    app.config['MQTT_KEEPALIVE'] = int(os.getenv('MQTT_KEEPALIVE', 60))
    app.config['MQTT_VERSION'] = os.getenv('MQTT_VERSION', '3.1.1')
    app.config['MQTT_TOPICS'] = os.getenv('MQTT_TOPICS', '#')
    app.config['MQTT_TLS'] = os.getenv('MQTT_TLS', 'false')
    app.config['MQTT_TLS_CA_CERTS'] = os.getenv('MQTT_TLS_CA_CERTS', '')
    app.config['MQTT_TLS_CERTFILE'] = os.getenv('MQTT_TLS_CERTFILE', '')
    app.config['MQTT_TLS_KEYFILE'] = os.getenv('MQTT_TLS_KEYFILE', '')
    app.config['MQTT_TLS_INSECURE'] = os.getenv('MQTT_TLS_INSECURE', 'false')
    app.config['DB_ENABLED'] = os.getenv('DB_ENABLED', 'True').lower() in ('true', '1', 't')
    app.config['DB_PATH'] = os.getenv('DB_PATH', 'mqtt_messages.db')
    app.config['DB_MAX_MESSAGES'] = int(os.getenv('DB_MAX_MESSAGES', 10000))
    app.config['DB_CLEANUP_DAYS'] = int(os.getenv('DB_CLEANUP_DAYS', 30))
    app.config['DB_MAX_ALERTS'] = int(os.getenv('DB_MAX_ALERTS', 2000))
    app.config['DB_CLEANUP_INTERVAL_HOURS'] = int(os.getenv('DB_CLEANUP_INTERVAL_HOURS', 6))

    # Override with passed config dict
    if config:
        app.config.update(config)

    global _active_app
    _active_app = app

    # Set up structured logging via structlog
    log_level_name = os.getenv('LOG_LEVEL', 'DEBUG' if app.config['DEBUG'] else 'INFO').upper()
    configure_logging(debug=app.config['DEBUG'], log_level=log_level_name)

    # SECRET_KEY production guard
    flask_env = os.getenv('FLASK_ENV', 'development')
    insecure_keys = {'dev', 'change-me', 'your-secret-key'}
    if flask_env == 'production' and app.config['SECRET_KEY'] in insecure_keys:
        raise RuntimeError(
            "SECRET_KEY is insecure. Set a strong SECRET_KEY environment variable for production."
        )

    # Initialize SocketIO with gevent async mode and track active WS clients
    socketio.init_app(app, async_mode='gevent')
    _register_socketio_handlers()

    # Initialize batch emitter for Socket.IO message batching (100ms windows)
    from mqttui.socketio_batch import init_batch_emitter
    init_batch_emitter(socketio, interval_ms=100)

    # Enable CORS for API endpoints
    from flask_cors import CORS
    CORS(app, resources={r"/api/*": {"origins": "*"}})

    # Configure and initialize SQLAlchemy for user database
    db_dir = os.path.dirname(os.path.abspath(app.config.get('DB_PATH', 'mqtt_messages.db')))
    if db_dir:
        os.makedirs(db_dir, exist_ok=True)
    app.config.setdefault('SQLALCHEMY_DATABASE_URI', f"sqlite:///{os.path.join(db_dir, 'mqttui_users.db')}")
    app.config.setdefault('SQLALCHEMY_TRACK_MODIFICATIONS', False)
    sa.init_app(app)
    login_manager.init_app(app)

    # Initialize rate limiter
    from mqttui.extensions import limiter
    rate_limit = os.getenv('MQTTUI_RATE_LIMIT', '30/minute')
    app.config['RATELIMIT_DEFAULT'] = rate_limit
    limiter.init_app(app)

    with app.app_context():
        from mqttui.models import User  # noqa: F811
        from mqttui.rules.models import Rule, AlertHistory  # noqa: F401
        from mqttui.plugins.models import PluginConfig  # noqa: F401
        sa.create_all()

    # Initialize database if enabled
    if app.config['DB_ENABLED']:
        try:
            from mqttui.database import MessageDatabase
            import mqttui.extensions as ext
            db_instance = MessageDatabase(
                app.config['DB_PATH'],
                app.config['DB_MAX_MESSAGES']
            )
            ext.db = db_instance
            structlog.get_logger(__name__).info("Database initialized", path=app.config['DB_PATH'])
        except Exception as e:
            structlog.get_logger(__name__).error("Failed to initialize database", error=str(e))

    # Register blueprints
    from mqttui.routes.main import bp as main_bp
    from mqttui.routes.api import bp as api_bp  # TODO: Remove legacy /api/ routes in Phase 5 after frontend migrates to /api/v1/
    from mqttui.routes.debug import bp as debug_bp
    from mqttui.routes.api_v1 import api_v1_bp
    from mqttui.routes.rules import rules_bp
    from mqttui.routes.alerts import alerts_bp
    from mqttui.routes.metrics import metrics_bp
    from mqttui.routes.analytics import analytics_bp
    from mqttui.routes.plugins import plugins_bp
    from mqttui.routes.brokers import brokers_bp

    app.register_blueprint(main_bp)
    app.register_blueprint(api_bp)
    app.register_blueprint(debug_bp)
    app.register_blueprint(api_v1_bp)
    app.register_blueprint(rules_bp)
    app.register_blueprint(alerts_bp)
    app.register_blueprint(metrics_bp)
    app.register_blueprint(analytics_bp)
    app.register_blueprint(plugins_bp)
    app.register_blueprint(brokers_bp)

    # Register auth blueprint and seed admin user
    from mqttui.auth import auth_bp, seed_admin_user
    app.register_blueprint(auth_bp)
    seed_admin_user(app)

    # Initialize MQTT client (paho-mqtt 2.x with event bus)
    from mqttui.mqtt_client import init_mqtt
    init_mqtt(app)

    # Wire event bus: forward MQTT messages to SocketIO and database
    mqtt_message_received.connect(_on_mqtt_message)

    # Wire analytics subscriber to track per-topic rates and histograms
    from mqttui.analytics import _on_mqtt_message as _on_analytics_message
    mqtt_message_received.connect(_on_analytics_message)

    # Wire Prometheus metric signal subscribers
    from mqttui.routes.metrics import (
        _on_message_for_metrics, _on_rule_fired_for_metrics, _on_alert_for_metrics
    )
    mqtt_message_received.connect(_on_message_for_metrics)
    rule_fired.connect(_on_rule_fired_for_metrics)
    alert_triggered.connect(_on_alert_for_metrics)

    # Initialize rules engine (Phase 3)
    from mqttui.rules.engine import RuleEngine
    rule_engine = RuleEngine(app=app)
    rule_engine.connect()

    # Schedule periodic SQLite cleanup/checkpoint using the running scheduler
    if rule_engine._scheduler is not None and not app.config.get('TESTING'):
        try:
            from apscheduler.triggers.interval import IntervalTrigger
            interval_hours = max(1, int(app.config.get('DB_CLEANUP_INTERVAL_HOURS', 6)))
            rule_engine._scheduler.add_job(
                run_db_maintenance,
                trigger=IntervalTrigger(hours=interval_hours),
                id='db_maintenance',
                replace_existing=True,
            )
            structlog.get_logger(__name__).info(
                "Scheduled DB maintenance job",
                interval_hours=interval_hours,
                retention_days=app.config['DB_CLEANUP_DAYS'],
                max_messages=app.config['DB_MAX_MESSAGES'],
                max_alerts=app.config['DB_MAX_ALERTS'],
            )
        except Exception as e:
            structlog.get_logger(__name__).warning("Failed to schedule DB maintenance job", error=str(e))

    # Initialize plugin registry (Phase 7)
    from mqttui.plugins.registry import init_plugin_registry
    init_plugin_registry(app)

    # Initialize plugin runner and wire to event bus (Phase 7)
    from mqttui.plugins.runner import init_plugin_runner
    plugin_runner = init_plugin_runner(app)
    mqtt_message_received.connect(plugin_runner.on_mqtt_message)
    rule_fired.connect(plugin_runner.on_rule_trigger)

    return app

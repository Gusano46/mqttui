import logging
import threading
from flask_socketio import SocketIO

logger = logging.getLogger(__name__)


class BatchEmitter:
    """Collects MQTT messages and emits them in batches every 100ms.

    Uses a single SocketIO background task loop (gevent-compatible) instead of
    spawning a new Timer thread every 100ms.
    """

    def __init__(self, socketio: SocketIO, interval_ms: int = 100, max_buffer: int = 500):
        self._socketio = socketio
        self._interval = interval_ms / 1000.0
        self._max_buffer = max_buffer
        self._buffer = []
        self._lock = threading.Lock()
        self._running = False
        self._task = None

    def start(self):
        """Start the single periodic flush background loop."""
        if self._running:
            return
        self._running = True
        self._task = self._socketio.start_background_task(self._run_loop)

    def stop(self):
        """Stop the periodic flush loop."""
        self._running = False

    def enqueue(self, message: dict):
        """Add a message to the batch buffer (thread-safe, bounded)."""
        with self._lock:
            if len(self._buffer) >= self._max_buffer:
                self._buffer.pop(0)
            self._buffer.append(message)

    def _run_loop(self):
        """Single background loop that flushes buffered messages periodically."""
        while self._running:
            self._socketio.sleep(self._interval)
            if not self._running:
                break
            try:
                self._flush()
            except Exception as e:
                logger.error(f"BatchEmitter flush error: {e}")

    def _flush(self):
        """Emit buffered messages as a batch and clear buffer."""
        with self._lock:
            batch = self._buffer
            self._buffer = []
        if batch:
            self._socketio.emit('mqtt_messages_batch', batch)


_batch_emitter = None


def init_batch_emitter(socketio: SocketIO, interval_ms: int = 100):
    """Initialize and start the global batch emitter.

    Called once in create_app after socketio.init_app().
    Stops any previous emitter to avoid leaking tasks across reloads/tests.
    """
    global _batch_emitter
    if _batch_emitter is not None:
        _batch_emitter.stop()
    _batch_emitter = BatchEmitter(socketio, interval_ms)
    _batch_emitter.start()
    return _batch_emitter


def get_batch_emitter():
    """Return the global batch emitter instance."""
    return _batch_emitter

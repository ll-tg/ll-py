from __future__ import annotations

import hmac
import json
import logging
import os
import ssl
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Lock, Thread


_TLS_RELOAD_INTERVAL_SECONDS = 1.0
_LOG = logging.getLogger(__name__)


def _secret_matches(provided: str | None, expected: str | None) -> bool:
    """Compare configured webhook secrets without a content-dependent early exit."""
    if expected is None:
        return True
    return provided is not None and hmac.compare_digest(provided, expected)


def _create_tls_context(tls: dict) -> ssl.SSLContext:
    context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    context.load_cert_chain(tls["certfile"], tls["keyfile"])
    if tls.get("cafile"):
        context.load_verify_locations(tls["cafile"])
        if tls.get("require_client_cert"):
            context.verify_mode = ssl.CERT_REQUIRED
    return context


def _tls_file_signature(tls: dict) -> tuple:
    """Return metadata for TLS files, including atomic-renaming replacements."""
    signature = []
    for name in ("certfile", "keyfile", "cafile"):
        path = tls.get(name)
        if not path:
            continue
        try:
            stat = os.stat(path)
            identity = (
                stat.st_dev,
                stat.st_ino,
                stat.st_size,
                stat.st_mtime_ns,
                stat.st_ctime_ns,
            )
        except OSError:
            identity = None
        signature.append((name, os.fspath(path), identity))
    return tuple(signature)


class _WebhookHTTPServer(ThreadingHTTPServer):
    def __init__(self, server_address, handler_class, tls_context=None):
        self.tls_context = tls_context
        super().__init__(server_address, handler_class)

    def get_request(self):
        request, client_address = super().get_request()
        context = self.tls_context
        if context is None:
            return request, client_address
        try:
            request = context.wrap_socket(request, server_side=True)
        except BaseException:
            request.close()
            raise
        return request, client_address


class WebhookServer:
    def __init__(self, bot, host, port, path, secret=None, tls=None):
        self.bot = bot
        self.host = host
        self.port = port
        self.path = path
        self.secret = secret or bot.webhook_secret
        self.tls = tls
        self.httpd = None
        self.thread = None
        self._tls_context = None
        self._tls_signature = None
        self._tls_failed_signature = None
        self._tls_lock = Lock()
        self._tls_reload_stop = Event()
        self._tls_reload_thread = None

    def _is_ready(self) -> bool:
        """Require every worker and the active update transport to be alive."""
        bot = self.bot
        if bot._stop.is_set() or not bot._tasks:
            return False
        if any(task.done() for task in bot._tasks):
            return False
        mode = getattr(bot, "_runtime_mode", "webhook")
        if mode == "polling":
            task = bot._poll_task
            return task is not None and not task.done()
        if mode == "webhook":
            return self.thread is not None and self.thread.is_alive()
        return False

    async def start(self):
        bot, path, secret = self.bot, self.path, self.secret
        metrics_path = bot.metrics_path

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path == "/healthz":
                    self._send(200, b"ok\n")
                elif self.path == "/readyz":
                    ready = self._is_ready()
                    self._send(200 if ready else 503, b"ready\n")
                elif self.path == metrics_path:
                    self._send(
                        200,
                        bot.metrics.render().encode(),
                        "text/plain; version=0.0.4",
                    )
                else:
                    self._send(404, b"not found\n")

            def do_POST(self):
                if self.path != path:
                    return self._send(404, b"not found\n")
                if not _secret_matches(
                    self.headers.get("X-Telegram-Bot-Api-Secret-Token"), secret
                ):
                    return self._send(403, b"forbidden\n")
                try:
                    raw_length = self.headers.get("Content-Length")
                    if raw_length is None:
                        return self._send(411, b"content length required\n")
                    length = int(raw_length)
                    if length < 1:
                        return self._send(400, b"invalid content length\n")
                    if length > 2 * 1024 * 1024:
                        return self._send(413, b"payload too large\n")
                    body = self.rfile.read(length)
                    if len(body) != length:
                        return self._send(400, b"incomplete request body\n")
                    update = json.loads(body)
                    if not isinstance(update, dict):
                        return self._send(400, b"update must be a JSON object\n")
                    if not bot.valid_update(update):
                        return self._send(400, b"invalid update\n")
                    ok = bot.admit(update)
                    self._send(202 if ok else 503, b"accepted\n" if ok else b"queue full\n")
                except (ValueError, UnicodeDecodeError, json.JSONDecodeError):
                    self._send(400, b"invalid json or content length\n")

            def _send(self, code, body, content_type="text/plain"):
                self.send_response(code)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_):
                pass

        context = None
        signature = None
        if self.tls:
            # Take a stable snapshot so a concurrent atomic certificate replacement
            # cannot make us record metadata for files that were not actually loaded.
            for _ in range(3):
                before = _tls_file_signature(self.tls)
                context = _create_tls_context(self.tls)
                signature = _tls_file_signature(self.tls)
                if before == signature:
                    break
            else:
                raise RuntimeError("TLS certificate files changed repeatedly during startup")

        httpd = _WebhookHTTPServer(
            (self.host, self.port), Handler, tls_context=context
        )

        self.httpd = httpd
        self._tls_context = context
        self._tls_signature = signature
        self.thread = Thread(target=httpd.serve_forever, daemon=True)
        self.thread.start()
        if self.tls:
            self._tls_reload_stop.clear()
            self._tls_reload_thread = Thread(
                target=self._watch_tls_files,
                name="ll-py-tls-reload",
                daemon=True,
            )
            self._tls_reload_thread.start()
        return self

    def _watch_tls_files(self):
        while not self._tls_reload_stop.wait(_TLS_RELOAD_INTERVAL_SECONDS):
            try:
                self._reload_tls_if_changed()
            except Exception:
                _LOG.exception("Unexpected error while checking webhook TLS files")

    def _reload_tls_if_changed(self, *, force=False) -> bool:
        """Install a fresh TLS context for new handshakes when configured files change."""
        if not self.tls or self.httpd is None:
            return False

        with self._tls_lock:
            signature = _tls_file_signature(self.tls)
            if not force and signature == self._tls_signature:
                return False
            if not force and signature == self._tls_failed_signature:
                return False

            try:
                context = _create_tls_context(self.tls)
            except (OSError, ssl.SSLError, ValueError) as exc:
                # Do not disturb the last working context; a subsequent file change
                # will be retried by the watcher.
                self._tls_failed_signature = signature
                _LOG.warning("Keeping existing webhook TLS context after reload failure: %s", exc)
                return False

            if _tls_file_signature(self.tls) != signature:
                # Files changed while OpenSSL was reading them. Try again on the
                # next poll rather than pairing a context with the wrong snapshot.
                return False

            try:
                # The listener wraps each accepted socket with this context. A
                # reference swap affects future handshakes only; already accepted
                # TLS connections retain their existing SSL objects.
                self.httpd.tls_context = context
            except (OSError, ssl.SSLError, ValueError) as exc:
                self._tls_failed_signature = signature
                _LOG.warning("Keeping existing webhook TLS context after reload failure: %s", exc)
                return False

            self._tls_context = context
            self._tls_signature = signature
            self._tls_failed_signature = None
            return True

    def reload_tls(self) -> bool:
        """Force-load configured TLS files; return False if TLS is disabled or invalid."""
        return self._reload_tls_if_changed(force=True)

    def shutdown(self):
        self._tls_reload_stop.set()
        if self._tls_reload_thread is not None:
            self._tls_reload_thread.join(timeout=5)
            self._tls_reload_thread = None
        self.httpd.shutdown()
        self.thread.join(timeout=5)
        self.httpd.server_close()

"""lazygram: a standard-library-first Telegram bot runtime."""

from .api import TelegramAPIError, TelegramClient, fetch_schema, inline_keyboard, media_group, poll_options
from .bot import Bot, UpdateContext
from .storage import Store
from .security import ACL, AuditLog
from .coordination import FileLeaseBackend, LeaseBackend, LeaseCoordinator
from .queue import FileSharedQueueBackend, SharedQueueBackend, SharedQueueCoordinator
from .scheduler import IntervalScheduler

__all__ = [
    "ACL",
    "AuditLog",
    "Bot",
    "FileLeaseBackend",
    "FileSharedQueueBackend",
    "IntervalScheduler",
    "LeaseBackend",
    "LeaseCoordinator",
    "SharedQueueBackend",
    "SharedQueueCoordinator",
    "Store",
    "TelegramAPIError",
    "TelegramClient",
    "UpdateContext",
    "fetch_schema",
    "inline_keyboard",
    "media_group",
    "poll_options",
]
__version__ = "0.3.3"

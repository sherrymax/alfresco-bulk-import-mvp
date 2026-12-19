"""Error taxonomy (spec FR-4.1): every failure is classified so the engine
knows whether to retry, fail the item, or pause the whole job."""


class ItemError(Exception):
    """A failure for one item. `category` drives retry behaviour and reports."""

    category = "unknown"


class TransientError(ItemError):
    """Network, lock, timeout, dependency down. Retried with backoff."""

    category = "transient"


class DataError(ItemError):
    """Invalid name, corrupt or unreadable file, rejected metadata. Not retried."""

    category = "data"


class SecurityError(ItemError):
    """Unknown authority, permission denied. Not retried."""

    category = "security"


class PolicyError(ItemError):
    """Duplicate conflict, licence, rule rejection. Not retried."""

    category = "policy"


class ResourceExhausted(PolicyError):
    """Disk full or quota exceeded. Pauses the job instead of failing items."""

    pause_job = True


class PauseJob(Exception):
    """Raised inside the engine to stop the run and mark the job PAUSED."""


class JobConflict(Exception):
    """Another active job already uses the same source and target (FR-8.1)."""


class InvalidState(Exception):
    """The requested action is not valid for the job's current state."""


SUGGESTED_FIX = {
    "transient": "Check connectivity and that Alfresco, the database and search are healthy, then Retry failed.",
    "data": "Fix or rename the source file (see message), then Retry failed.",
    "security": "Create the missing user or group, or grant the import account access, then Retry failed.",
    "policy": "Resolve the conflict (rename, change the duplicate policy, free space or quota), then Retry failed.",
    "unknown": "See the message; if it is repeatable, report it with the job ID.",
}

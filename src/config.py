import os

from dotenv import load_dotenv

load_dotenv()


class Settings:
    DATABASE_URL: str = os.getenv(
        "DATABASE_URL", "postgresql+asyncpg://postgres:postgres@localhost:5432/voicebot"
    )
    REDIS_URL: str = os.getenv("REDIS_URL", "redis://localhost:6379/0")

    CELERY_BROKER_URL: str = os.getenv("CELERY_BROKER_URL", "redis://localhost:6379/1")
    CELERY_RESULT_BACKEND: str = os.getenv(
        "CELERY_RESULT_BACKEND", "redis://localhost:6379/2"
    )

    # ── LLM ───────────────────────────────────────────────────────────────────
    # One provider, one model, one key. Everyone shares it.
    # These limits come straight from the provider's dashboard — they are HARD
    # limits that result in 429 errors when exceeded, not soft suggestions.
    #
    # At 100K calls/campaign: if even 10% hit the LLM concurrently that's
    # 10,000 requests fighting for 500 slots/min. You do the math.
    #
    # Worth noting: LLM_TOKENS_PER_MINUTE and LLM_REQUESTS_PER_MINUTE are
    # defined here but grep the codebase — nothing actually reads them before
    # firing a request. They exist as documentation, not enforcement.
    LLM_PROVIDER: str = os.getenv("LLM_PROVIDER", "openai")
    LLM_MODEL: str = os.getenv("LLM_MODEL", "gpt-4o")
    LLM_API_KEY: str = os.getenv("LLM_API_KEY", "sk-mock-key-for-assessment")
    LLM_TOKENS_PER_MINUTE: int = int(os.getenv("LLM_TOKENS_PER_MINUTE", "90000"))
    LLM_REQUESTS_PER_MINUTE: int = int(os.getenv("LLM_REQUESTS_PER_MINUTE", "500"))

    # Average tokens consumed per post-call analysis (measured from prod logs).
    # Useful if you're trying to estimate how many calls can be processed per
    # minute before hitting LLM_TOKENS_PER_MINUTE.
    LLM_AVG_TOKENS_PER_CALL: int = int(os.getenv("LLM_AVG_TOKENS_PER_CALL", "1500"))

    # ── Rate limiting ─────────────────────────────────────────────────────────
    # Pre-call cost estimate: prompt chars/4 plus this completion allowance.
    # The TPM margin keeps reservations below the hard limit so estimate
    # error absorbed between acquire and settle can't provoke a 429.
    LLM_COMPLETION_TOKEN_ALLOWANCE: int = int(os.getenv("LLM_COMPLETION_TOKEN_ALLOWANCE", "500"))
    RATE_LIMIT_TPM_MARGIN: float = float(os.getenv("RATE_LIMIT_TPM_MARGIN", "0.9"))
    HOT_LANE_MAX_UTIL: float = 1.0
    COLD_LANE_MAX_UTIL: float = float(os.getenv("COLD_LANE_MAX_UTIL", "0.7"))

    # ── Recording ─────────────────────────────────────────────────────────────
    # Recording retries ride the step machine's backoff (STEP_BACKOFF_*):
    # polls at ~30s/90s/210s/450s/930s after intake cover Exotel's 10-120s
    # delivery window with margin. No fixed wait.
    S3_BUCKET: str = os.getenv("S3_BUCKET", "voicebot-recordings")

    # ── Circuit breaker ───────────────────────────────────────────────────────
    # When LLM usage hits 90% of capacity, the circuit breaker trips and the
    # dialler freezes for 30 minutes. This was meant to prevent 429s.
    # In practice it just means the dialler stops making calls while the LLM
    # queue drains — business impact: zero new calls for half an hour.
    #
    # 1800 seconds = 30 minutes. The sales team noticed before the engineers did.
    CIRCUIT_BREAKER_CAPACITY_THRESHOLD: float = 0.90
    CIRCUIT_BREAKER_FREEZE_SECONDS: int = 1800

    # ── Post-call processing ──────────────────────────────────────────────────
    # Single queue. Everything goes here. A "not interested" 10-second call
    # and a confirmed rebook sit in the same line at the same priority.
    POSTCALL_CELERY_QUEUE: str = "postcall_processing"
    POSTCALL_MAX_RETRIES: int = 3
    POSTCALL_RETRY_DELAY: int = 60  # Fixed delay — not exponential backoff

    # Lane-routed queues: hot and cold analyses never share a line, and
    # recordings never compete with either. Workers scale per queue.
    CELERY_QUEUE_HOT: str = "postcall_hot"
    CELERY_QUEUE_COLD: str = "postcall_cold"
    CELERY_QUEUE_RECORDINGS: str = "recordings"
    CELERY_QUEUE_SIGNALS: str = "signals"

    # ── Durable pipeline steps ────────────────────────────────────────────────
    # A running step holds a lease; if the worker dies, the lease expires and
    # the reconciler re-enqueues. Failures back off exponentially: 30s doubling
    # per attempt, capped at 15 min, dead-lettered after max attempts.
    STEP_LEASE_SECONDS: int = int(os.getenv("STEP_LEASE_SECONDS", "120"))
    STEP_MAX_ATTEMPTS: int = int(os.getenv("STEP_MAX_ATTEMPTS", "6"))
    STEP_BACKOFF_BASE_SECONDS: int = 30
    STEP_BACKOFF_CAP_SECONDS: int = 900
    # An 'enqueued' step older than this with no claim means Celery lost the
    # message; the reconciler re-enqueues it.
    STEP_ENQUEUE_STALE_SECONDS: int = int(os.getenv("STEP_ENQUEUE_STALE_SECONDS", "300"))
    RECONCILE_INTERVAL_SECONDS: int = int(os.getenv("RECONCILE_INTERVAL_SECONDS", "30"))

    # ── Security ──────────────────────────────────────────────────────────────
    # Fernet key for transcript encryption at rest. Never committed: comes
    # from the environment or .env (see .env.example). Tests generate an
    # ephemeral key in conftest.py.
    ENCRYPTION_KEY: str = os.getenv("ENCRYPTION_KEY", "")

    # ── Alerts ────────────────────────────────────────────────────────────────
    # Hot backlog threshold tracks A1's ~2 minute urgent-result target.
    ALERT_UTILISATION_THRESHOLD: float = float(os.getenv("ALERT_UTILISATION_THRESHOLD", "0.8"))
    ALERT_HOT_BACKLOG_AGE_SECONDS: int = int(os.getenv("ALERT_HOT_BACKLOG_AGE_SECONDS", "120"))
    ALERT_DEAD_LETTER_WINDOW_SECONDS: int = 300
    ALERT_REPEAT_SECONDS: int = int(os.getenv("ALERT_REPEAT_SECONDS", "300"))
    ALERT_INTERVAL_SECONDS: int = int(os.getenv("ALERT_INTERVAL_SECONDS", "30"))


settings = Settings()

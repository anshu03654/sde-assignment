"""
Encryption at rest for transcript data in pipeline payloads. Transcripts
carry lead PII (names, phone numbers, appointments, complaints — A8);
encrypting them inside pipeline_steps/dead_letters payloads means a dump of
those tables leaks no conversation content. Decryption passes plaintext
payloads through untouched, so pre-encryption rows remain readable.
"""

import json

from cryptography.fernet import Fernet

from src.config import settings

SENSITIVE_FIELDS = ("transcript_text", "conversation_data")
_SUFFIX = "_enc"


def _fernet() -> Fernet:
    if not settings.ENCRYPTION_KEY:
        raise RuntimeError(
            "ENCRYPTION_KEY is not set. Generate one with:\n"
            '  python -c "from cryptography.fernet import Fernet; '
            'print(Fernet.generate_key().decode())"\n'
            "and put it in .env (see .env.example)."
        )
    return Fernet(settings.ENCRYPTION_KEY.encode())


def encrypt_payload(payload: dict) -> dict:
    out = dict(payload)
    f = _fernet()
    for field in SENSITIVE_FIELDS:
        if field in out:
            out[field + _SUFFIX] = f.encrypt(
                json.dumps(out.pop(field)).encode()
            ).decode()
    return out


def decrypt_payload(payload: dict) -> dict:
    out = dict(payload)
    f = _fernet()
    for field in SENSITIVE_FIELDS:
        token = out.pop(field + _SUFFIX, None)
        if token is not None:
            out[field] = json.loads(f.decrypt(token.encode()).decode())
    return out

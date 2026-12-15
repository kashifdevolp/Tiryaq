"""Local accounts and roles for the dashboard. Replace with company single sign-on in production."""
import hashlib
import hmac
import json
import os
import secrets
from pathlib import Path

ROLES = {
    "viewer": set(),
    "engineer": {"detect", "preview", "heal", "prove"},
    "approver": {"approve", "dismiss"},
    "admin": {"detect", "preview", "heal", "prove", "approve", "dismiss", "users"},
}
# Lower this only for a demo on your own machine.
MIN_PASSWORD = int(os.environ.get("TIRYAQ_MIN_PASSWORD", "10"))


def _digest(password, salt):
    return hashlib.scrypt(password.encode(), salt=bytes.fromhex(salt), n=2**14, r=8, p=1).hex()


class Users:
    def __init__(self, path):
        self.path = Path(path)

    def all(self):
        return json.loads(self.path.read_text()) if self.path.exists() else {}

    def _save(self, users):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w") as f:
            json.dump(users, f, indent=2)
        tmp.replace(self.path)

    def put(self, name, role, password):
        if not name.isidentifier():
            raise ValueError("use letters, digits and underscores for the name")
        if role not in ROLES:
            raise ValueError(f"role must be one of {', '.join(ROLES)}")
        if len(password) < MIN_PASSWORD:
            raise ValueError(f"password needs at least {MIN_PASSWORD} characters")
        salt = secrets.token_hex(16)
        self._save({**self.all(), name: {"role": role, "salt": salt, "hash": _digest(password, salt)}})

    def login(self, name, password):
        """The role, or None. Unknown names cost the same time as wrong passwords."""
        u = self.all().get(name) or {"salt": "00" * 16, "hash": "", "role": None}
        return u["role"] if hmac.compare_digest(_digest(password, u["salt"]), u["hash"]) else None

    def role(self, name):
        return self.all().get(name, {}).get("role")


def can(role, action):
    return action in ROLES.get(role, set())


def require(role, action):
    if not can(role, action):
        raise PermissionError(f"the {role} role cannot {action}")

import stat

import pytest

from tiryaq.app import auth


def test_login_roles_and_storage(tmp_path):
    users = auth.Users(tmp_path / "users.json")
    users.put("ayesha", "engineer", "correct horse")
    assert users.login("ayesha", "correct horse") == "engineer"
    assert users.login("ayesha", "wrong horse") is None
    assert users.login("nobody", "correct horse") is None
    assert "correct horse" not in users.path.read_text()
    assert stat.S_IMODE(users.path.stat().st_mode) == 0o600


def test_weak_password_and_unknown_role_are_refused(tmp_path):
    users = auth.Users(tmp_path / "users.json")
    for args in (("a", "engineer", "short"), ("a", "king", "correct horse"), ("../a", "viewer", "correct horse")):
        with pytest.raises(ValueError):
            users.put(*args)


def test_only_approvers_approve():
    assert {r for r in auth.ROLES if auth.can(r, "approve")} == {"approver", "admin"}
    with pytest.raises(PermissionError):
        auth.require("viewer", "heal")

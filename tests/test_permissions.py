"""The access rules themselves, with no database in sight.

Every rule here is one the JS stack already applies, and the point of pinning them is that the same
call must answer the same way in both languages: a user who may write a state from admin must be
able to write it through a Python adapter, and a user who may not must be refused by both.
"""

from __future__ import annotations

import pytest

from iobroker.permissions import (
    ACCESS_CREATE,
    ACCESS_DELETE,
    ACCESS_LIST,
    ACCESS_READ,
    ACCESS_WRITE,
    PermissionDenied,
    SYSTEM_ADMIN_GROUP,
    SYSTEM_ADMIN_USER,
    UserContext,
    admin_context,
    calculate_permissions,
    check_file,
    check_file_rights,
    check_object,
    check_object_rights,
    check_state,
)

#: Rights a plain group grants: everything except deleting.
READ_WRITE = {
    "object": {"read": True, "write": True, "list": True, "create": True, "delete": False},
    "state": {"read": True, "write": True, "list": True, "create": True, "delete": False},
    "file": {"read": True, "write": True, "list": True, "create": True, "delete": False},
    "users": {"read": True, "write": False, "list": True, "create": False, "delete": False},
}


def group(id: str, members: list[str], acl: dict | None = None) -> dict:
    return {"_id": id, "type": "group", "common": {"members": members, "acl": acl or READ_WRITE}}


def state_object(acl: dict | None) -> dict:
    return {"_id": "hue.0.lamp", "type": "state", "common": {"name": "lamp"}, "native": {}, "acl": acl}


class TestResolvingAUser:
    def test_the_admin_user_may_everything(self) -> None:
        context = calculate_permissions(SYSTEM_ADMIN_USER, [])

        assert context.is_admin
        assert context.may("state", "write")

    def test_membership_comes_from_the_group_objects(self) -> None:
        groups = [group("system.group.user", ["system.user.tom"]), group("system.group.other", [])]

        context = calculate_permissions("system.user.tom", groups)

        assert context.groups == ["system.group.user"]
        assert context.may("state", "write")
        assert not context.may("state", "delete")

    def test_the_most_permissive_group_wins(self) -> None:
        # OR, not AND: ioBroker has always read group rights that way, and a second group is how a
        # user is given more, never less.
        strict = group("system.group.strict", ["system.user.tom"], {"state": {"write": False}})
        loose = group("system.group.loose", ["system.user.tom"], {"state": {"write": True}})

        assert calculate_permissions("system.user.tom", [strict, loose]).may("state", "write")

    def test_the_administrator_group_is_not_restricted(self) -> None:
        # The rule js-controller 7.2.3 had to fix for states: objects and files already let members
        # of this group through, states only let `system.user.admin` through.
        groups = [group(SYSTEM_ADMIN_GROUP, ["system.user.queen"], {"state": {"write": False}})]

        context = calculate_permissions("system.user.queen", groups)

        assert context.is_admin
        assert context.may("state", "write")

    def test_a_group_spelling_user_instead_of_users_still_counts(self) -> None:
        # An old spelling in the JS stack that its own code compensates for; so does this one.
        groups = [group("system.group.g", ["system.user.tom"], {"user": {"write": True}})]

        assert calculate_permissions("system.user.tom", groups).may("users", "write")

    def test_an_unknown_user_gets_nothing(self) -> None:
        context = calculate_permissions("system.user.ghost", [group("system.group.g", [])])

        assert context.groups == []
        assert not context.may("state", "read")


class TestStates:
    def _context(self, user: str = "system.user.tom", groups: list[str] | None = None) -> UserContext:
        return UserContext(
            user=user,
            groups=groups if groups is not None else ["system.group.user"],
            acl={"state": {"read": True, "write": True, "delete": True}},
        )

    def test_without_an_acl_everyone_may_read_and_write(self) -> None:
        assert check_state(state_object(None), self._context(), "getState")
        assert check_state(state_object(None), self._context(), "setState")

    def test_the_owner_is_checked_against_the_owner_bits(self) -> None:
        acl = {"owner": "system.user.tom", "ownerGroup": "system.group.other", "state": 0x600}

        assert check_state(state_object(acl), self._context(), "setState")
        assert check_state(state_object(acl), self._context(), "getState")

    def test_a_foreign_user_without_everyone_bits_is_refused(self) -> None:
        # 0x600 is owner read+write and nothing for anybody else -- the shape the js-controller
        # test uses for exactly this case.
        acl = {"owner": "system.user.owner", "ownerGroup": "system.group.owners", "state": 0x600}

        assert not check_state(state_object(acl), self._context(), "getState")
        assert not check_state(state_object(acl), self._context(), "setState")

    def test_a_member_of_the_owner_group_uses_the_group_bits(self) -> None:
        acl = {"owner": "system.user.owner", "ownerGroup": "system.group.user", "state": 0x660}

        assert check_state(state_object(acl), self._context(), "getState")
        assert check_state(state_object(acl), self._context(), "setState")

    def test_everyone_bits_apply_to_everybody_else(self) -> None:
        acl = {"owner": "system.user.owner", "ownerGroup": "system.group.owners", "state": 0x664}

        assert check_state(state_object(acl), self._context(), "getState")
        assert not check_state(state_object(acl), self._context(), "setState")

    def test_the_state_bits_fall_back_to_the_object_bits(self) -> None:
        # Objects written before states had bits of their own carry only `object`.
        acl = {"owner": "system.user.owner", "ownerGroup": "system.group.owners", "object": 0x664}

        assert check_state(state_object(acl), self._context(), "getState")
        assert not check_state(state_object(acl), self._context(), "setState")

    def test_the_users_own_rights_are_the_other_half(self) -> None:
        # The bits allow it, the user's groups do not: both have to agree.
        acl = {"owner": "system.user.owner", "ownerGroup": "system.group.owners", "state": 0x666}
        context = UserContext(user="system.user.tom", groups=[], acl={"state": {"read": True}})

        assert check_state(state_object(acl), context, "getState")
        assert not check_state(state_object(acl), context, "setState")

    def test_deleting_needs_the_write_bit_and_the_delete_right(self) -> None:
        acl = {"owner": "system.user.tom", "ownerGroup": "system.group.user", "state": 0x600}
        allowed = self._context()
        refused = UserContext(user="system.user.tom", groups=[], acl={"state": {"write": True}})

        assert check_state(state_object(acl), allowed, "delState")
        assert not check_state(state_object(acl), refused, "delState")

    def test_limit_to_owner_rights_allows_nobody_else(self) -> None:
        acl = {"owner": "system.user.owner", "ownerGroup": "system.group.user", "state": 0x666}

        assert not check_state(state_object(acl), self._context(), "getState", limit_to_owner_rights=True)

    def test_an_unknown_command_is_refused(self) -> None:
        acl = {"owner": "system.user.tom", "ownerGroup": "system.group.user", "state": 0x600}

        assert not check_state(state_object(acl), self._context(), "renameState")

    def test_the_administrator_group_passes_regardless(self) -> None:
        acl = {"owner": "system.user.owner", "ownerGroup": "system.group.owners", "state": 0x600}
        context = admin_context("system.user.queen", [SYSTEM_ADMIN_GROUP])

        assert check_state(state_object(acl), context, "setState")
        assert check_state(state_object(acl), context, "getState")


class TestObjects:
    def _context(self) -> UserContext:
        return UserContext(
            user="system.user.tom",
            groups=["system.group.user"],
            acl={"object": {"read": True, "write": True, "list": True}, "users": {"read": True}},
        )

    def test_an_object_without_an_acl_is_open(self) -> None:
        assert check_object({"common": {}, "acl": None}, self._context(), ACCESS_WRITE)

    def test_listing_is_never_refused_by_the_object(self) -> None:
        obj = {"common": {}, "acl": {"owner": "system.user.other", "object": 0x600}}

        assert check_object(obj, self._context(), ACCESS_LIST)

    def test_owner_group_and_everybody_use_their_own_block(self) -> None:
        mine = {"common": {}, "acl": {"owner": "system.user.tom", "ownerGroup": "x", "object": 0x600}}
        ours = {
            "common": {},
            "acl": {"owner": "system.user.other", "ownerGroup": "system.group.user", "object": 0x060},
        }
        theirs = {"common": {}, "acl": {"owner": "system.user.other", "ownerGroup": "x", "object": 0x006}}

        for obj in (mine, ours, theirs):
            assert check_object(obj, self._context(), ACCESS_READ)
            assert check_object(obj, self._context(), ACCESS_WRITE)

    def test_creating_and_deleting_have_no_bit_and_are_refused(self) -> None:
        # Reproduced from the JS stack, which carries a FIXME on it. Diverging would let Python
        # delete objects JavaScript refuses to delete.
        obj = {"common": {}, "acl": {"owner": "system.user.tom", "object": 0x600}}

        assert not check_object(obj, self._context(), ACCESS_DELETE)
        assert not check_object(obj, self._context(), ACCESS_CREATE)

    def test_rights_are_checked_before_the_object(self) -> None:
        context = UserContext(user="system.user.tom", groups=[], acl={"object": {"read": True}})

        with pytest.raises(PermissionDenied) as refused:
            check_object_rights("hue.0.lamp", None, context, ACCESS_WRITE)

        assert "permissionError" in str(refused.value)
        assert refused.value.user == "system.user.tom"

    def test_user_objects_are_guarded_by_the_users_rights(self) -> None:
        # Handing out group membership is a different power from editing a lamp.
        context = self._context()

        with pytest.raises(PermissionDenied):
            check_object_rights("system.user.someone", None, context, ACCESS_WRITE)

        check_object_rights("hue.0.lamp", None, context, ACCESS_WRITE)

    def test_the_admin_user_is_never_refused(self) -> None:
        obj = {"common": {}, "acl": {"owner": "system.user.other", "ownerGroup": "x", "object": 0x600}}

        check_object_rights("hue.0.lamp", obj, admin_context(), ACCESS_WRITE)


class TestFiles:
    def _context(self, groups: list[str] | None = None) -> UserContext:
        return UserContext(
            user="system.user.tom",
            groups=groups if groups is not None else ["system.group.user"],
            acl={"file": {"read": True, "write": True, "list": True}},
        )

    def test_a_file_without_an_acl_is_0644(self) -> None:
        # Unlike an object without an ACL, which is open: a file falls back to owner read+write,
        # everybody read. So a foreign user may read it and may not write it.
        assert check_file(None, self._context(), ACCESS_READ)
        assert not check_file(None, self._context(), ACCESS_WRITE)

    def test_the_owner_writes_and_everybody_else_reads(self) -> None:
        acl = {"owner": "system.user.tom", "ownerGroup": "system.group.other", "permissions": 0x644}

        assert check_file(acl, self._context(), ACCESS_WRITE)
        assert check_file(acl, self._context(), ACCESS_READ)

    def test_the_owner_group_uses_the_group_bits(self) -> None:
        acl = {"owner": "system.user.other", "ownerGroup": "system.group.user", "permissions": 0x660}

        assert check_file(acl, self._context(), ACCESS_WRITE)
        assert not check_file(acl, self._context(groups=[]), ACCESS_WRITE)

    def test_the_default_acl_supplies_what_the_file_lacks(self) -> None:
        default = {"owner": "system.user.tom", "ownerGroup": "system.group.user", "file": 0x600}

        assert check_file(None, self._context(), ACCESS_WRITE, default)
        assert not check_file(None, self._context(groups=[]), ACCESS_READ, {"file": 0x600})

    def test_deleting_has_no_bit_and_is_refused(self) -> None:
        # As in the JS stack: only an administrator deletes files.
        acl = {"owner": "system.user.tom", "ownerGroup": "system.group.user", "permissions": 0x777}

        assert not check_file(acl, self._context(), ACCESS_DELETE)
        assert check_file(acl, admin_context(), ACCESS_DELETE)

    def test_the_users_own_file_rights_are_checked_first(self) -> None:
        context = UserContext(user="system.user.tom", groups=[], acl={"file": {"read": True}})

        with pytest.raises(PermissionDenied) as refused:
            check_file_rights("hue.0", "icons/lamp.png", None, context, ACCESS_WRITE)

        assert refused.value.id == "hue.0/icons/lamp.png"

        check_file_rights("hue.0", "icons/lamp.png", None, context, ACCESS_READ)

"""Permission checks against a real database -- the wiring, not the rules.

``test_permissions.py`` pins the rules themselves and needs nothing but Python. These tests pin the
other half: that the commands actually apply them, read the right object to apply them to, and let
the adapter's own calls through untouched.

The cases mirror js-controller's ``testStates.ts``: a state whose ACL is ``0x600`` -- owner read and
write, nobody else anything -- and users who are and are not entitled to it.
"""

from __future__ import annotations

import json

import pytest
from support import write_object

from iobroker import PermissionDenied
from iobroker.connection import FILES_PREFIX
from iobroker.files import file_key

TOM = "system.user.tom"
QUEEN = "system.user.queen"
GHOST = "system.user.ghost"
OWNER = "system.user.owner"

USERS_GROUP = "system.group.user"
ADMIN_GROUP = "system.group.administrator"
LAMP = "pytest.0.lamp"

#: Everything a group can grant except deleting files, which is what admin's own group looks like.
RIGHTS = {
    "object": {"read": True, "write": True, "list": True, "delete": True, "create": True},
    "state": {"read": True, "write": True, "list": True, "delete": True, "create": True},
    "file": {"read": True, "write": True, "list": True, "delete": False, "create": True},
}

#: Owner read and write, and nothing at all for anybody else.
OWNER_ONLY = {"owner": OWNER, "ownerGroup": "system.group.owners", "object": 0x600, "state": 0x600}
#: The same, plus read and write for everyone.
EVERYBODY = {"owner": OWNER, "ownerGroup": "system.group.owners", "object": 0x666, "state": 0x666}


async def install(raw_objects, acl: dict) -> None:
    """Two users, two groups and one state to argue about."""
    for user in (TOM, QUEEN, OWNER):
        await write_object(raw_objects, user, {"_id": user, "type": "user", "common": {"name": user}})

    await write_object(
        raw_objects,
        USERS_GROUP,
        {"_id": USERS_GROUP, "type": "group", "common": {"members": [TOM], "acl": RIGHTS}},
    )
    # Queen is in the administrator group but is not `system.user.admin` -- the case js-controller
    # 7.2.3 had to fix for states, and the one an SDK must not get wrong either.
    await write_object(
        raw_objects,
        ADMIN_GROUP,
        {"_id": ADMIN_GROUP, "type": "group", "common": {"members": [QUEEN], "acl": RIGHTS}},
    )
    await write_object(
        raw_objects,
        LAMP,
        {
            "_id": LAMP,
            "type": "state",
            "common": {"name": "lamp", "type": "number", "role": "level", "read": True, "write": True},
            "native": {},
            "acl": acl,
        },
    )


async def hide(adapter, id: str, name: str) -> None:
    """Give one file an ACL only its owner can read.

    Straight into the metadata: ``write_file`` keeps the ACL of the file it overwrites and has no
    way to set one, which is the JS behaviour too -- an ACL is put on a file by admin, not by the
    adapter writing it.
    """
    key = file_key(FILES_PREFIX, id, name, "meta")
    meta = json.loads(await adapter._objects.get(key))
    meta["acl"] = {"owner": OWNER, "ownerGroup": "system.group.owners", "permissions": 0x600}

    await adapter._objects.set(key, json.dumps(meta))


class TestStates:
    async def test_a_state_of_somebody_else_is_refused(self, adapter, raw_objects) -> None:
        await install(raw_objects, OWNER_ONLY)

        with pytest.raises(PermissionDenied):
            await adapter.set_foreign_state(LAMP, 7, user=TOM)

        with pytest.raises(PermissionDenied):
            await adapter.get_foreign_state(LAMP, user=TOM)

    async def test_the_everyone_bits_let_the_same_user_through(self, adapter, raw_objects) -> None:
        await install(raw_objects, EVERYBODY)

        await adapter.set_foreign_state(LAMP, 7, ack=True, user=TOM)
        state = await adapter.get_foreign_state(LAMP, user=TOM)

        assert state is not None
        assert state.val == 7

    async def test_a_member_of_the_administrator_group_is_not_restricted(
        self, adapter, raw_objects
    ) -> None:
        await install(raw_objects, OWNER_ONLY)

        await adapter.set_foreign_state(LAMP, 7, ack=True, user=QUEEN)
        state = await adapter.get_foreign_state(LAMP, user=QUEEN)

        assert state is not None
        assert state.val == 7

    async def test_the_adapter_itself_is_checked_against_nothing(self, adapter, raw_objects) -> None:
        # No user, no check and no extra read: the process holds the credentials either way.
        await install(raw_objects, OWNER_ONLY)

        await adapter.set_foreign_state(LAMP, 7, ack=True)

        assert (await adapter.get_foreign_state(LAMP)).val == 7

    async def test_a_user_nobody_knows_gets_nothing(self, adapter, raw_objects) -> None:
        await install(raw_objects, EVERYBODY)

        with pytest.raises(PermissionDenied):
            await adapter.get_foreign_state(LAMP, user=GHOST)

    async def test_deleting_needs_the_right_as_well(self, adapter, raw_objects) -> None:
        await install(raw_objects, EVERYBODY)
        await adapter.set_foreign_state(LAMP, 7, ack=True)

        await adapter.delete_foreign_state(LAMP, user=TOM)

        assert await adapter.get_foreign_state(LAMP) is None

    async def test_a_membership_taken_away_takes_effect(self, adapter, raw_objects) -> None:
        # The resolved rights are cached; a change to a group object drops the cache, which is what
        # `on_object_change` does in a running adapter and what is done by hand here, since this
        # fixture has no pumps.
        await install(raw_objects, EVERYBODY)
        await adapter.get_foreign_state(LAMP, user=TOM)

        await write_object(
            raw_objects,
            USERS_GROUP,
            {"_id": USERS_GROUP, "type": "group", "common": {"members": [], "acl": RIGHTS}},
        )
        adapter._invalidate_user_context(USERS_GROUP)

        with pytest.raises(PermissionDenied):
            await adapter.set_foreign_state(LAMP, 8, user=TOM)


class TestSubscriptions:
    async def test_subscribing_to_a_state_the_user_may_not_read_is_refused(
        self, adapter, raw_objects
    ) -> None:
        # The JS stack does not check this at all -- `SubscriptionManager` carries a TODO where the
        # check belongs. Being told every change of a state is most of what reading it would say.
        await install(raw_objects, OWNER_ONLY)

        with pytest.raises(PermissionDenied):
            await adapter.subscribe_foreign_states(LAMP, user=TOM)

    async def test_a_wildcard_is_checked_against_the_users_own_rights(
        self, adapter, raw_objects
    ) -> None:
        # A pattern matches ids that do not exist yet, so there is no ACL to check it against.
        await install(raw_objects, EVERYBODY)
        await write_object(
            raw_objects,
            USERS_GROUP,
            {
                "_id": USERS_GROUP,
                "type": "group",
                "common": {"members": [TOM], "acl": {"state": {"read": False, "list": False}}},
            },
        )
        adapter._invalidate_user_context(USERS_GROUP)

        with pytest.raises(PermissionDenied):
            await adapter.subscribe_foreign_states("pytest.0.*", user=TOM)


class TestMessages:
    async def test_sending_needs_the_sendto_right(self, adapter, raw_objects) -> None:
        # `commandsPermissions` assigns `other.sendto` to sendTo; adapter-core leaves testing it to
        # the caller, this SDK does it here.
        await install(raw_objects, EVERYBODY)

        with pytest.raises(PermissionDenied):
            await adapter.send_to("telegram.0", "send", {"text": "hi"}, user=TOM)

        await adapter.send_to("telegram.0", "send", {"text": "hi"}, user=QUEEN)


class TestObjects:
    async def test_reading_a_foreign_object_is_refused(self, adapter, raw_objects) -> None:
        await install(raw_objects, OWNER_ONLY)

        with pytest.raises(PermissionDenied):
            await adapter.get_foreign_object(LAMP, user=TOM)

        assert await adapter.get_foreign_object(LAMP, user=QUEEN) is not None

    async def test_writing_is_checked_against_what_is_there(self, adapter, raw_objects) -> None:
        await install(raw_objects, OWNER_ONLY)

        with pytest.raises(PermissionDenied):
            await adapter.set_foreign_object(LAMP, {"type": "state", "common": {"name": "hijacked"}}, user=TOM)

        stored = await adapter.get_foreign_object(LAMP)
        assert stored["common"]["name"] == "lamp"

    async def test_a_listing_leaves_out_what_the_user_may_not_see(self, adapter, raw_objects) -> None:
        await install(raw_objects, OWNER_ONLY)
        open_id = "pytest.0.open"
        await write_object(
            raw_objects,
            open_id,
            {"_id": open_id, "type": "state", "common": {"name": "open"}, "native": {}, "acl": EVERYBODY},
        )

        listed = await adapter.get_adapter_objects(user=TOM)

        assert open_id in listed
        assert LAMP not in listed


class TestFiles:
    async def test_only_an_administrator_deletes_a_file(self, adapter, raw_objects) -> None:
        # Mirrors the JS client: a file's permissions have no delete bit, so `unlink` refuses for
        # everybody else -- including the user who wrote the file.
        await install(raw_objects, EVERYBODY)
        await adapter.write_file("pytest.0", "notes.txt", "hello")

        with pytest.raises(PermissionDenied):
            await adapter.unlink("pytest.0", "notes.txt", user=TOM)

        await adapter.unlink("pytest.0", "notes.txt", user=QUEEN)

        assert await adapter.read_file("pytest.0", "notes.txt") is None

    async def test_a_listing_hides_what_the_user_may_not_read(self, adapter, raw_objects) -> None:
        # Stricter than the JS client, which checks the directory and then hands over everything in
        # it. Here each file is checked against its own ACL.
        await install(raw_objects, EVERYBODY)
        await adapter.write_file("pytest.0", "open.txt", "public")
        await adapter.write_file("pytest.0", "secret.txt", "private")
        await hide(adapter, "pytest.0", "secret.txt")

        # By name, not by the whole list: the namespace holds whatever else the suite wrote.
        own = {entry["file"] for entry in await adapter.read_dir("pytest.0")}
        tom = {entry["file"] for entry in await adapter.read_dir("pytest.0", user=TOM)}

        assert {"open.txt", "secret.txt"} <= own
        assert "open.txt" in tom
        assert "secret.txt" not in tom

    async def test_reading_follows_the_default_acl(self, adapter, raw_objects) -> None:
        # A file with no ACL of its own is 0644: readable by everybody, writable by its owner, who
        # here is the installation default -- not Tom.
        await install(raw_objects, EVERYBODY)
        await adapter.write_file("pytest.0", "notes.txt", "hello")

        assert await adapter.read_file("pytest.0", "notes.txt", user=TOM) == b"hello"

        with pytest.raises(PermissionDenied):
            await adapter.write_file("pytest.0", "notes.txt", "changed", user=TOM)

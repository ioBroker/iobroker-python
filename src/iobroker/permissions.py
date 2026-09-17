"""Access control, the way ioBroker applies it: in the client, not in the database.

The databases answer whoever holds their credentials, and every adapter holds them. What keeps one
user's states out of another user's reach is the client library, which resolves the user's groups
and compares the requested operation against the object's ACL before touching anything. An adapter
that talks to the databases directly -- which is what this SDK does -- therefore owes the rest of
the system the same checks, or a Python adapter acting for a web user would be the one hole in an
otherwise enforced system.

The rules below mirror `@iobroker/js-controller-adapter` and the JS objects client rather than
inventing anything: `calculate_permissions` follows `getUserGroups`, :func:`check_state` follows
`_checkState`, and :func:`check_object` follows `objectsUtils.checkObject`. Where the JS code has a
quirk, it is reproduced and marked, because the alternative is the same call answering differently
depending on which language asked -- a far worse outcome than an odd rule applied consistently.

Nothing here restricts the adapter itself. Without a user there is nothing to check, the adapter
acts as itself and holds full rights, exactly as a Node.js adapter does.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

__all__ = [
    "ACCESS_CREATE",
    "ACCESS_DELETE",
    "ACCESS_EVERY_EXEC",
    "ACCESS_EVERY_READ",
    "ACCESS_EVERY_WRITE",
    "ACCESS_GROUP_EXEC",
    "ACCESS_GROUP_READ",
    "ACCESS_GROUP_WRITE",
    "ACCESS_LIST",
    "ACCESS_READ",
    "ACCESS_USER_EXEC",
    "ACCESS_USER_READ",
    "ACCESS_USER_WRITE",
    "ACCESS_WRITE",
    "GROUP_PREFIX",
    "PermissionDenied",
    "SYSTEM_ADMIN_GROUP",
    "SYSTEM_ADMIN_USER",
    "USER_PREFIX",
    "UserContext",
    "admin_context",
    "calculate_permissions",
    "check_file",
    "check_file_rights",
    "check_object",
    "check_object_rights",
    "check_state",
    "DEFAULT_FILE_PERMISSIONS",
]

#: The user every adapter acts as when no user was named, and the group that carries the same
#: privilege. Both short-circuit every check below.
SYSTEM_ADMIN_USER = "system.user.admin"
SYSTEM_ADMIN_GROUP = "system.group.administrator"

USER_PREFIX = "system.user."
GROUP_PREFIX = "system.group."

# The bits of an ACL, as ioBroker stores them in `acl.object`, `acl.state` and `acl.file`. Three
# blocks of the same three rights: what everybody may do, what the owning group may do, and what the
# owner may do. A generic flag is written for "everybody" and shifted left by 4 for the group and by
# 8 for the owner, which is why the checks below shift rather than name each constant.
ACCESS_EVERY_EXEC = 0x1
ACCESS_EVERY_WRITE = 0x2
ACCESS_EVERY_READ = 0x4

ACCESS_GROUP_EXEC = 0x10
ACCESS_GROUP_WRITE = 0x20
ACCESS_GROUP_READ = 0x40

ACCESS_USER_EXEC = 0x100
ACCESS_USER_WRITE = 0x200
ACCESS_USER_READ = 0x400

#: The generic flags a caller asks with. The two numbers are the "everybody" bits, shifted by the
#: check; the three strings are operations that have no bit of their own.
ACCESS_WRITE = 0x2
ACCESS_READ = 0x4
ACCESS_LIST = "list"
ACCESS_DELETE = "delete"
ACCESS_CREATE = "create"

#: The rights a group object can grant, by kind. `users` is spelled `user` in some installations --
#: an old bug in the JS stack that its own code still compensates for, so this does too.
_KINDS = ("file", "object", "state", "users", "other")

#: What a file without an ACL of its own is treated as: owner read and write, group read,
#: everybody read -- ``0644`` in the notation the JS stack uses in its own comment.
DEFAULT_FILE_PERMISSIONS = ACCESS_USER_WRITE | ACCESS_USER_READ | ACCESS_GROUP_READ | ACCESS_EVERY_READ

_FULL_RIGHTS: dict[str, dict[str, bool]] = {
    "file": {"list": True, "read": True, "write": True, "create": True, "delete": True},
    "object": {"list": True, "read": True, "write": True, "create": True, "delete": True},
    "state": {"list": True, "read": True, "write": True, "create": True, "delete": True},
    "users": {"list": True, "read": True, "write": True, "create": True, "delete": True},
    "other": {"execute": True, "http": True, "sendto": True},
}


class PermissionDenied(Exception):
    """A user was not allowed to do what was asked.

    Raised instead of returning an error value, because a refused write that is not noticed is
    worse than one that stops the caller: the JS stack rejects with ``permissionError`` for the same
    reason, and that string is kept in the message so code matching on it keeps working.
    """

    #: What js-controller puts in its error message; kept for code that compares on it.
    code = "permissionError"

    def __init__(self, user: str, id: str, command: str) -> None:
        """Say who was refused what.

        :param user: the user the operation ran for
        :param id: the object, state or file the operation was about
        :param command: what was attempted, e.g. ``setState`` or ``write``
        """
        super().__init__(f"permissionError: {user} may not {command} {id}")
        self.user = user
        self.id = id
        self.command = command


@dataclass
class UserContext:
    """Who is acting, which groups they are in, and what those groups allow them.

    :attr:`acl` is the union of the groups' own permissions -- what the user may do *at all* --
    while the ACL on an object says what may be done *to that object*. Both have to allow an
    operation; this is the half that does not depend on which object is touched.
    """

    #: The user id, e.g. ``system.user.tom``.
    user: str
    #: Every group the user belongs to, by id.
    groups: list[str] = field(default_factory=list)
    #: Rights by kind (``file``, ``object``, ``state``, ``users``, ``other``), merged from the
    #: groups. Empty for a user nobody knows, which refuses everything -- as in the JS stack.
    acl: dict[str, dict[str, bool]] = field(default_factory=dict)

    @property
    def is_admin(self) -> bool:
        """Whether this context passes every check: the admin user, or the administrator group."""
        return self.user == SYSTEM_ADMIN_USER or SYSTEM_ADMIN_GROUP in self.groups

    def may(self, kind: str, operation: str) -> bool:
        """Whether the groups allow this operation at all.

        :param kind: ``file``, ``object``, ``state``, ``users`` or ``other``
        :param operation: ``read``, ``write``, ``delete``, ``list``, ``create``
        """
        return bool(self.acl.get(kind, {}).get(operation))


def admin_context(user: str = SYSTEM_ADMIN_USER, groups: list[str] | None = None) -> UserContext:
    """A context that may do everything -- what "no user given" and the admin group both mean.

    :param user: the user id to record; the rights are the same either way
    :param groups: the groups the user is in, recorded as they are
    """
    return UserContext(
        user=user,
        groups=list(groups if groups is not None else [SYSTEM_ADMIN_GROUP]),
        acl={kind: dict(rights) for kind, rights in _FULL_RIGHTS.items()},
    )


def calculate_permissions(
    user: str,
    groups: list[dict[str, Any]],
) -> UserContext:
    """Resolve a user to the rights their groups give them -- the SDK's ``calculatePermissions``.

    A user is in a group when the group's ``common.members`` lists them; the rights of every such
    group are OR-ed together, so the most permissive group wins, which is how ioBroker has always
    read them.

    A user nobody knows is not an error here. They end up with no rights at all and every check
    refuses them, which is what the JS stack does after logging the unknown user.

    :param user: the user id to resolve
    :param groups: every ``system.group.*`` object, as read from the objects database
    :returns: the context to pass to the checks below
    """
    if user == SYSTEM_ADMIN_USER:
        return admin_context(user)

    member_of = [
        group["_id"]
        for group in groups
        if user in ((group.get("common") or {}).get("members") or [])
    ]

    if SYSTEM_ADMIN_GROUP in member_of:
        # Members of the administrator group are not restricted, the same as the admin user. States
        # used to be the exception in the JS stack; js-controller 7.2.3 made them agree.
        return admin_context(user, member_of)

    acl: dict[str, dict[str, bool]] = {}
    for group in groups:
        if group["_id"] not in member_of:
            continue

        for kind, rights in ((group.get("common") or {}).get("acl") or {}).items():
            if not isinstance(rights, dict):
                continue
            # Some installations spell it `user`; the JS stack carries the same compensation.
            target = "users" if kind == "user" else kind
            if target not in _KINDS:
                continue
            merged = acl.setdefault(target, {})
            for operation, allowed in rights.items():
                merged[operation] = bool(merged.get(operation)) or bool(allowed)

    return UserContext(user=user, groups=member_of, acl=acl)


def check_object(obj: dict[str, Any] | None, context: UserContext, flag: Any) -> bool:
    """Whether the object's own ACL lets this user perform ``flag`` on it.

    Mirrors ``objectsUtils.checkObject``, including two rules that look wrong and are not: an object
    without an ``acl`` is open to everyone, and ``list`` is never refused here -- what a user may
    list is decided by their own rights, not by each object.

    :param obj: the object, or ``None``
    :param context: who is acting
    :param flag: :data:`ACCESS_READ`, :data:`ACCESS_WRITE`, :data:`ACCESS_LIST`,
        :data:`ACCESS_DELETE` or :data:`ACCESS_CREATE`
    """
    if not obj or "common" not in obj or not obj.get("acl") or flag == ACCESS_LIST:
        return True

    if context.is_admin:
        return True

    if flag in (ACCESS_DELETE, ACCESS_CREATE):
        # Reproduced from the JS stack, which carries a FIXME here: neither has a bit of its own,
        # and both end up refused. Diverging would let Python delete what JavaScript may not.
        return False

    acl = obj["acl"]
    bits = acl.get("object") or 0

    if acl.get("owner") != context.user:
        if acl.get("ownerGroup") in context.groups:
            return bool(bits & (flag << 4))
        return bool(bits & flag)

    return bool(bits & (flag << 8))


def check_object_rights(
    id: str | None,
    obj: dict[str, Any] | None,
    context: UserContext,
    flag: Any,
) -> None:
    """Check a user against both halves for an object operation, or raise.

    The two halves are the user's own rights -- may they write objects at all -- and the ACL of the
    object in question. User and group objects are guarded by ``acl.users`` instead of
    ``acl.object``, because handing out group membership is a different power from editing a lamp.

    Mirrors ``objectsUtils.checkObjectRightsAsync``, down to the last step: ``delete`` becomes
    ``write`` before the object's own ACL is consulted, since no ACL has a delete bit.

    :param id: the object's id, or ``None`` when there is no single one
    :param obj: the object, or ``None``
    :param context: who is acting
    :param flag: the operation, as in :func:`check_object`
    :raises PermissionDenied: when either half refuses
    """
    if context.is_admin:
        return

    operation = flag if isinstance(flag, str) else ("write" if flag == ACCESS_WRITE else "read")
    kind = "users" if id and (id.startswith(USER_PREFIX) or id.startswith(GROUP_PREFIX)) else "object"

    if not context.may(kind, operation):
        raise PermissionDenied(context.user, id or "*", operation)

    if kind == "users" and not context.may("object", operation):
        raise PermissionDenied(context.user, id or "*", operation)

    if flag == ACCESS_DELETE:
        flag = ACCESS_WRITE

    if id and not check_object(obj, context, flag):
        raise PermissionDenied(context.user, id, operation)


def check_file(
    acl: dict[str, Any] | None,
    context: UserContext,
    flag: Any,
    default_new_acl: dict[str, Any] | None = None,
) -> bool:
    """Whether a file's own ACL lets this user perform ``flag`` on it.

    Mirrors ``objectsUtils.checkFile``. A file that carries no ACL is not open to everyone the way
    an object without one is: it is treated as :data:`DEFAULT_FILE_PERMISSIONS`, owned by the
    installation's default owner, which is the JS behaviour and the safer of the two.

    Note what this refuses: ``delete``, ``list`` and ``create`` have no bit in a file's permissions,
    so for anyone but an administrator they end up refused. That is what the JS stack does today,
    and diverging would let a Python adapter delete files that admin will not.

    :param acl: the file's ``acl``, or ``None``
    :param context: who is acting
    :param flag: :data:`ACCESS_READ` or :data:`ACCESS_WRITE`
    :param default_new_acl: ``system.config.common.defaultNewAcl``, for the owner and the bits of a
        file that has none of its own
    """
    if context.is_admin:
        return True

    default_new_acl = default_new_acl or {}
    acl = acl or {}

    owner = acl.get("owner") or default_new_acl.get("owner") or SYSTEM_ADMIN_USER
    owner_group = acl.get("ownerGroup") or default_new_acl.get("ownerGroup") or SYSTEM_ADMIN_GROUP
    permissions = acl.get("permissions") or default_new_acl.get("file") or DEFAULT_FILE_PERMISSIONS

    # A string flag has no bit; in JS the shift produces 0 and the check fails. Same here, rather
    # than inventing a right the other half of the system does not grant.
    bits = flag if isinstance(flag, int) else 0

    if owner != context.user:
        if owner_group in context.groups:
            return bool(permissions & (bits << 4))
        return bool(permissions & bits)

    return bool(permissions & (bits << 8))


def check_file_rights(
    id: str,
    name: str | None,
    acl: dict[str, Any] | None,
    context: UserContext,
    flag: Any,
    default_new_acl: dict[str, Any] | None = None,
) -> None:
    """Check a user against both halves for a file operation, or raise.

    Mirrors ``objectsUtils.checkFileRightsAsync``: the user's own ``acl.file`` rights first -- and
    only for reading and writing, which is all the JS stack gates there -- then the file's own ACL.

    :param id: the id owning the file, e.g. an adapter namespace
    :param name: the file's path within that id, or ``None`` for the whole namespace
    :param acl: the file's ``acl``, or ``None`` when it has none yet
    :param context: who is acting
    :param flag: the operation, as in :func:`check_file`
    :param default_new_acl: ``system.config.common.defaultNewAcl``
    :raises PermissionDenied: when either half refuses
    """
    if context.is_admin:
        return

    target = f"{id}/{name}" if name else id

    if flag == ACCESS_WRITE and not context.may("file", "write"):
        raise PermissionDenied(context.user, target, "write")

    if flag == ACCESS_READ and not context.may("file", "read"):
        raise PermissionDenied(context.user, target, "read")

    if not check_file(acl, context, flag, default_new_acl):
        operation = flag if isinstance(flag, str) else ("write" if flag == ACCESS_WRITE else "read")
        raise PermissionDenied(context.user, target, operation)


def check_state(
    obj: dict[str, Any] | None,
    context: UserContext,
    command: str,
    limit_to_owner_rights: bool = False,
) -> bool:
    """Whether this user may run ``command`` on the state described by ``obj``.

    Mirrors ``_checkState``. The state's own bits live in ``acl.state``, falling back to
    ``acl.object`` for objects written before states had bits of their own.

    :param obj: the state's object, or ``None``
    :param context: who is acting
    :param command: ``getState``, ``setState`` or ``delState``
    :param limit_to_owner_rights: allow the owner and nobody else, whatever the bits say
    """
    if context.is_admin:
        return True

    acl = (obj or {}).get("acl") or {}
    bits = acl.get("state") or acl.get("object") or 0

    if not bits:
        # No bits to check against: open, unless the caller asked for owner-only.
        return not limit_to_owner_rights

    if not context.acl:
        # A user nobody knows, or one whose groups grant nothing.
        return False

    if context.user == acl.get("owner"):
        shift = 8
    elif acl.get("ownerGroup") in context.groups and not limit_to_owner_rights:
        shift = 4
    elif not limit_to_owner_rights:
        shift = 0
    else:
        return False

    if command == "getState":
        return bool(bits & (ACCESS_EVERY_READ << shift)) and context.may("state", "read")

    if command == "setState":
        return bool(bits & (ACCESS_EVERY_WRITE << shift)) and context.may("state", "write")

    if command == "delState":
        # Deleting is checked against the write bit -- there is no delete bit -- plus the user's own
        # right to delete states, which is the part that tells the two commands apart.
        return bool(bits & (ACCESS_EVERY_WRITE << shift)) and context.may("state", "delete")

    return False

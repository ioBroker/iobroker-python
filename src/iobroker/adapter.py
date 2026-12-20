"""The adapter base class.

Deliberately close to ``@iobroker/adapter-core``: same vocabulary, same
lifecycle hooks, same ``ack`` semantics. Anyone who knows ioBroker adapters
should have nothing new to learn but the language.

    from iobroker import Adapter

    class MyAdapter(Adapter):
        async def on_ready(self):
            await self.set_object_not_exists("temperature", {...})
            await self.subscribe_states("*")

        async def on_state_change(self, id, state):
            ...

    MyAdapter("myadapter").run()
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import copy
import json
import logging
import math
import os
import signal
import sys
import time
import traceback
from typing import Any

from .connection import (
    FILES_PREFIX,
    LOG_PREFIX,
    MESSAGE_PREFIX,
    OBJECTS_PREFIX,
    SETS_PREFIX,
    STATES_PREFIX,
    check_protocol,
    connect_async,
    load_db_config,
)
from .permissions import (
    ACCESS_DELETE,
    ACCESS_LIST,
    ACCESS_READ,
    ACCESS_WRITE,
    GROUP_PREFIX,
    USER_PREFIX,
    PermissionDenied,
    UserContext,
    admin_context,
    calculate_permissions,
    check_file,
    check_file_rights,
    check_object,
    check_object_rights,
    check_state,
)
from .protection import strip_protected
from .files import (
    FILE_SEPARATOR,
    FileMeta,
    file_key,
    guess_mime_type,
    normalize_name,
    split_file_key,
)
from .crypto import decrypt, decrypt_native
from .exit_codes import ExitCode
from .types import Message, State, now_ms

__all__ = ["Adapter"]

_LEVELS = {"silly": 10, "debug": 10, "info": 20, "warn": 30, "error": 40}

#: How long the states the heartbeat refreshes stay valid, in seconds.
#: adapter-core uses ``statisticsInterval / 1000 + 10``, and that interval defaults to 15 s --
#: the same 15 s this SDK's heartbeat runs at. The expiry is what makes a process that was
#: killed outright stop claiming to be alive, instead of leaving the state true forever.
_STATUS_EXPIRE_SECONDS = 25

#: One measuring step of the heartbeat. The event-loop lag is sampled once per step, at the same
#: one-second interval js-controller samples its own with.
_HEARTBEAT_STEP_SECONDS = 1.0

#: Steps per report -- 15 s, adapter-core's ``statisticsInterval``.
_HEARTBEAT_STEPS = 15

#: Bytes in a megabyte, the unit the memory states are read in.
_MB = 1024 * 1024

#: Where every instance object lives. Also the prefix of the ``.logging`` states that say which
#: instances want to be sent the log.
_INSTANCE_PREFIX = "system.adapter."

#: The state an instance sets to ``true`` to ask every adapter for its log.
_LOGGING_SUFFIX = ".logging"


class Adapter:
    """Base class for a Python adapter.

    Subclass it, override the hooks that interest you, call :meth:`run`::

        class MyAdapter(Adapter):
            async def on_ready(self) -> None:
                await self.set_object_not_exists("temperature", {...})
                await self.subscribe_states("*")

            async def on_state_change(self, id: str, state: State | None) -> None:
                ...

        MyAdapter("myadapter").run()

    **What an instance carries**

    * ``config`` -- the instance's ``native`` section, with everything listed in
      ``common.encryptedNative`` already decrypted; an adapter reads a password the way it reads
      a hostname.
    * ``log`` -- ``silly`` / ``debug`` / ``info`` / ``warn`` / ``error``. Goes to stdout *and* to
      the ``log.`` channel, so both the controller and any log transporter see it.
    * ``namespace`` -- ``<name>.<instance>``, the prefix of everything this adapter owns.
    * ``instance_id`` -- ``system.adapter.<namespace>``, the id of the instance object itself.
    * ``connected`` -- whether the link to the databases is up.
    * ``input_count`` / ``output_count`` -- states received and written since the last status
      report, reported as ``inputCount`` and ``outputCount`` and reset every fifteen seconds.

    **Own ids versus foreign ones**

    Nearly every method comes in two forms, as in ``@iobroker/adapter-core``: the short one takes
    an id relative to :attr:`namespace` (``"temperature"`` becomes ``"myadapter.0.temperature"``),
    the ``*_foreign_*`` one takes an absolute id and reaches anywhere in the system. Prefer the
    short form for the adapter's own data -- it keeps the instance number out of the code, so the
    same adapter works as ``.0`` and as ``.3``.

    **Everything is one loop**

    All hooks and all methods run in a single asyncio event loop. Nothing here is thread-safe, and
    nothing needs to be as long as blocking work stays out of the loop: a synchronous library call
    that takes a second stops the heartbeat, the messagebox and every subscription for that second.
    Such calls belong in ``asyncio.to_thread``.

    **What the base class does on its own**

    Reads the instance configuration and decrypts it, stamps new objects with the installation's
    default ACL, answers the controller's ``sigKill``, keeps ``alive`` / ``connected`` / ``uptime``
    / ``memRss`` current, restores subscriptions after a database outage, and exits with the code
    the controller expects. None of that has to be repeated in an adapter.
    """

    def __init__(self, name: str, instance: int | None = None) -> None:
        """Set the adapter's identity; nothing is connected yet.

        Construction is deliberately cheap and offline -- the databases are opened in :meth:`run`.
        That is what lets an adapter be constructed in a test without an ioBroker installation
        anywhere near it.

        :param name: adapter name without instance number, exactly as in io-package.json
            (``common.name``). It decides the namespace, and therefore every id the adapter owns.
        :param instance: instance number. Normally omitted: the controller passes it in
            ``IOB_INSTANCE`` (or ``--instance``), and reading it from there is what makes one code
            base serve ``myadapter.0`` and ``myadapter.1`` at the same time. Pass it only in tests,
            or in a script that deliberately impersonates a given instance.
        """
        self.name = name
        self.instance = instance if instance is not None else _read_instance()
        self.namespace = f"{name}.{self.instance}"
        self.instance_id = f"system.adapter.{self.namespace}"

        self.config: dict[str, Any] = {}
        self.log = _Log(self)

        self._states: Any = None
        self._objects: Any = None
        self._sub: Any = None
        self._pump: asyncio.Task | None = None
        self._alive: asyncio.Task | None = None
        self._stopping = asyncio.Event()
        self._started = time.time()
        #: States this adapter received in the current reporting period, reported as
        #: ``inputCount``. Every message any subscription delivered counts: states, objects,
        #: files, log lines, messagebox.
        self.input_count = 0
        #: States this adapter wrote in the current reporting period, reported as ``outputCount``.
        self.output_count = 0
        #: The instances that have asked to be sent this adapter's log, by instance id. Kept
        #: current from the ``system.adapter.*.logging`` states, which is how ioBroker does it:
        #: a log transporter -- admin, while its log tab is open -- sets its own flag, and every
        #: adapter then pushes each record to that instance's channel.
        self._log_targets: set[str] = set()
        #: Sequence number on each record. ioBroker's own client numbers them, and a receiver has
        #: nothing else to tell two identical lines apart with.
        self._log_id = 0
        #: Wall clock and CPU time at the last report, which is what turns ``time.process_time()``
        #: into the percentage `cpu` wants. Taken here rather than at the first beat so the first
        #: report covers the startup too, where an adapter usually does its most expensive work.
        #:
        #: ``perf_counter`` rather than ``monotonic``: on Windows before Python 3.13 the latter
        #: ticks every 15.6 ms, and two reads inside one tick are equal. A startup that finished
        #: within a tick then divided by zero elapsed time and reported no CPU at all -- which is
        #: how CI caught this, on exactly those Python versions and no others.
        self._cpu_mark = (time.perf_counter(), time.process_time())
        self._exit_code = int(ExitCode.NO_ERROR)
        self._loglevel = os.environ.get("IOB_LOGLEVEL") or _read_loglevel()

        self._builtin_states = True
        #: Whether the link to the databases is up. Reported as
        #: ``system.adapter.<ns>.connected``, which is a different thing from the adapter's own
        #: ``info.connection`` -- that one says whether it reached the device or service it
        #: talks to, this one whether ioBroker can reach the adapter at all.
        self.connected = False
        self._secret: str | None = None
        # The installation's default ACL, applied to objects created without one -- exactly what the
        # JS objects client does. Loaded at startup and kept current through the system.config
        # subscription below. ``None`` means "not configured" (older installs); then nothing is
        # stamped, matching JS.
        self._default_new_acl: dict[str, Any] | None = None
        #: Resolved rights per user, for the commands that name one. Filled on first use and
        #: dropped whenever a user or group object changes, so a membership taken away in admin
        #: takes effect without a restart -- the JS client caches the same thing, but for the life
        #: of the process.
        self._user_contexts: dict[str, UserContext] = {}

        # Kept so subscriptions can be restored after a reconnect. redis-py restores its own
        # record, but the built-in server echoes patterns back in a different form than it was
        # given, so relying on that bookkeeping is not safe here.
        self._state_patterns: set[str] = set()
        self._object_patterns: set[str] = set()
        # The patterns the adapter needs for itself: its messagebox, the controller's stop signal,
        # ``system.config``. They live in the two sets above so a reconnect restores them, and are
        # listed here so ``unsubscribe_*`` will not take them away -- an adapter that has
        # unsubscribed its own sigKill can no longer be stopped, and nothing about that symptom
        # would point back at the call that caused it.
        self._internal_patterns: set[str] = set()
        self._osub: Any = None
        self._opump: asyncio.Task | None = None
        # Opened on first use: file content must not be decoded as text.
        self._files: Any = None
        self._objects_cfg: Any = None

    # -- Lifecycle hooks, meant to be overridden --------------------------

    async def on_ready(self) -> None:
        """Connection is up and the configuration has been loaded.

        Where an adapter sets itself up: create the objects it owns, subscribe to what it wants to
        hear about, open the connection to the device or service it talks to. By the time this is
        called, :attr:`config` is filled and decrypted and both databases answer.

        It is awaited, and startup is not finished until it returns -- so a hook that never returns
        is a hook that never lets the adapter start. Anything that runs for as long as the adapter
        does belongs in a task started here, not in the body::

            async def on_ready(self) -> None:
                await self.subscribe_states("*")
                self._poller = asyncio.create_task(self._poll())

        An exception escaping this hook ends the process with
        :attr:`~iobroker.ExitCode.UNCAUGHT_EXCEPTION`, which the controller counts towards
        restart-loop detection. Stopping on purpose is better said with :meth:`terminate`, which
        is not counted.
        """

    async def on_state_change(self, id: str, state: State | None) -> None:
        """A subscribed state changed. ``None`` means deleted or expired.

        Only states matching a pattern given to :meth:`subscribe_states` or
        :meth:`subscribe_foreign_states` arrive here; an adapter that subscribed to nothing never
        sees this hook at all.

        The first thing to look at is ``state.ack``, because it says what the value *is*:

        * ``ack=False`` -- a command. Something (a script, admin, a visualisation) wants this value
          put on the device. Act on it, then write the result back with ``ack=True``.
        * ``ack=True`` -- a confirmation, most often the adapter's own write coming back.

        Reacting to ``ack=True`` is how feedback loops get built: the adapter answers its own
        confirmation, writes again, and the two chase each other for as long as the instance runs.

        Exceptions are caught and logged rather than fatal -- one malformed value must not take the
        adapter down with it.

        :param id: absolute id of the state, e.g. ``hue.0.lamp.level``
        :param state: the new value, or ``None`` when the state was deleted or its expiry lapsed
        """

    async def on_object_change(self, id: str, obj: dict[str, Any] | None) -> None:
        """A subscribed object changed.

        Needs :meth:`subscribe_objects` or :meth:`subscribe_foreign_objects` first. Two things
        usually motivate it: noticing that a user renamed or reconfigured something in admin while
        the adapter runs, and following the structure another adapter creates.

        :param id: absolute id of the object, e.g. ``hue.0.lamp``
        :param obj: the object as it is now, or ``None`` when it was deleted
        """

    async def on_message(self, msg: Message) -> None:
        """A message arrived through the messagebox.

        This is how ioBroker adapters talk to each other -- admin's configuration pages use it
        (``sendTo`` in jsonConfig), and so does every adapter that offers another one a service. No
        subscription is needed: this instance's messagebox is watched from the start.

        Answer with :meth:`reply` whenever ``msg.wants_reply`` is true. A sender that is waiting
        sits in its timeout otherwise, and a timeout says nothing about what went wrong::

            async def on_message(self, msg: Message) -> None:
                if msg.command == "getDevices":
                    await self.reply(msg, await self._scan())

        :param msg: the command, its payload, the sender, and the callback that says whether an
            answer is expected
        """

    async def on_file_change(self, id: str, name: str, size: int | None) -> None:
        """A subscribed file changed. ``size`` is its new length; ``None`` means deleted.

        ``id`` owns the file and ``name`` is the path within it -- the same split
        :meth:`write_file` takes, not the ``id$%$name`` key the database stores it under.

        The content is deliberately not carried: ioBroker publishes only the size, so a handler
        that wants the file reads it with :meth:`read_file`. That keeps a large file out of every
        subscriber's socket when most of them only need to know that it moved.

        :param id: the object that owns the file, e.g. ``vis-2.0``
        :param name: path within that id, e.g. ``main/view.json``
        :param size: the file's new length in bytes, or ``None`` when it was deleted
        """

    async def on_log(self, entry: dict[str, Any]) -> None:
        """A log line from somewhere else in the system.

        Only reaches an adapter that called :meth:`subscribe_logs`. In ioBroker this is what a log
        transporter does -- an adapter that collects the log rather than writing to it.

        Do not log from this hook without a very good reason. An adapter's own records are not sent
        to itself, so the obvious loop is closed, but two collectors that both log what they
        receive will happily feed each other.

        :param entry: the record as it travelled: ``message``, ``severity``, ``ts``, ``from`` (the
            sender's namespace, ``hue.0``, not its instance id) and ``_id``, the sender's sequence
            number
        """

    async def on_unload(self) -> None:
        """Last chance to clean up before the process ends.

        Reached on every orderly stop -- :meth:`stop`, :meth:`terminate`, the controller's
        ``sigKill``, Ctrl-C -- but not, of course, on a crash or a ``kill -9``. Close here what has
        to be closed: device connections, sockets, and the tasks started in :meth:`on_ready`.

        Exceptions are caught and ignored, because a failure while cleaning up must not stop the
        process from exiting. That also means a write that matters belongs early in the hook rather
        than after something that might throw.

        The database connections are still open at this point and are closed afterwards, so a last
        state can still be written from here.
        """

    # -- Startup ----------------------------------------------------------

    def run(self) -> None:
        """Start the adapter and block until it stops, then exit with the code the controller
        understands (see ``doc/PYTHON.md``): ``0`` on a clean stop, ``11`` when the adapter asked
        to terminate, ``6`` on an exception it did not handle.

        The entry point of every Python adapter, and the last line of its ``__main__``::

            if __name__ == "__main__":
                MyAdapter("myadapter").run()

        It owns the event loop -- ``asyncio.run`` happens here -- so there is nothing to await and
        nothing to start beforehand. It returns only once the adapter has stopped, and usually it
        does not return at all but ends the process with the code above.
        """
        try:
            asyncio.run(self._main())
        except KeyboardInterrupt:
            # Ctrl-C / SIGINT is a graceful stop, same as the controller's sigKill -1.
            return
        except Exception:
            # The controller restarts on this and counts it towards restart-loop detection. The
            # traceback goes to stderr, which the controller forwards to its log at error level --
            # writing it through the (now torn-down) states connection is no longer possible here.
            traceback.print_exc()
            sys.exit(int(ExitCode.UNCAUGHT_EXCEPTION))

        if self._exit_code:
            sys.exit(self._exit_code)

    async def _main(self) -> None:
        """The whole life of the adapter, from connecting to the last cleanup.

        The order is not arbitrary, and it is the one adapter-core follows: connect and verify the
        protocol, read the configuration (which needs that connection), install the signal
        handlers, register the internal subscriptions, start the pumps, create the objects of
        ``instanceObjects``, report ``alive``, and only then hand over to :meth:`on_ready`.
        Reporting alive any earlier would announce an adapter that cannot yet be stopped, since
        ``sigKill`` arrives through one of those pumps.
        """
        states_cfg = load_db_config("states")
        objects_cfg = load_db_config("objects")
        self._builtin_states = states_cfg.is_builtin

        self._objects_cfg = objects_cfg
        self._states = connect_async(states_cfg)
        self._objects = connect_async(objects_cfg)
        await check_protocol(self._states, "states")
        await check_protocol(self._objects, "objects")

        await self._load_config()
        await self._load_default_acl()
        self._install_signal_handlers()

        # Our own messagebox and the controller's stop signal.
        self._state_patterns.add(f"{MESSAGE_PREFIX}{self.instance_id}")
        self._state_patterns.add(f"{STATES_PREFIX}{self.instance_id}.sigKill")

        # Who wants to be sent our log. Watched rather than read once: admin sets its flag when a
        # user opens the log tab and clears it again afterwards, so the answer changes while the
        # adapter runs.
        self._state_patterns.add(f"{STATES_PREFIX}{_INSTANCE_PREFIX}*{_LOGGING_SUFFIX}")

        # Watch system.config so a change to defaultNewAcl made in admin takes effect without a
        # restart -- the JS objects client subscribes to the very same object for the very same
        # reason.
        self._object_patterns.add(f"{OBJECTS_PREFIX}system.config")

        self._internal_patterns = self._state_patterns | self._object_patterns

        self._sub = await self._open_subscription(self._states, self._state_patterns)
        self._pump = self._supervised_task(self._run_pump("states"), "The states pump")

        # After the subscription, never before: a flag set in between would otherwise be missed,
        # and the adapter would stay silent in admin until something changed it again.
        await self._load_log_targets()

        self._osub = await self._open_subscription(self._objects, self._object_patterns)
        self._opump = self._supervised_task(self._run_pump("objects"), "The objects pump")

        # Before the first state is written: info.connection is one of these objects.
        await self._create_instance_objects()

        await self.set_state("info.connection", False, ack=True)
        # Never true for a Python adapter: compact mode loads an adapter into the controller's own
        # Node.js process, and the controller refuses the combination outright. Written once rather
        # than left empty, because an empty indicator in admin reads as "unknown", not as "no".
        await self.set_foreign_state(f"{self.instance_id}.compactMode", False, ack=True)
        await self._set_alive(True)
        await self._set_connected(True)
        self._alive = self._supervised_task(self._heartbeat(), "The heartbeat")

        self.log.info(f"Adapter {self.namespace} started (PID {os.getpid()})")
        try:
            await self.on_ready()
            await self._stopping.wait()
        finally:
            await self._shutdown()

    async def _load_config(self) -> None:
        """Read ``native`` from the instance object into ``self.config``.

        Entries listed in ``common.encryptedNative`` arrive decrypted, so an adapter reads a
        password the same way it reads a hostname. Doing it here rather than leaving it to every
        adapter is what keeps credentials from being used in their encrypted form by accident.
        """
        obj = await self.get_foreign_object(self.instance_id)

        if not obj:
            return

        self.config = obj.get("native") or {}
        common = obj.get("common") or {}

        if common.get("loglevel"):
            self._loglevel = common["loglevel"]

        encrypted = common.get("encryptedNative")

        if encrypted:
            secret = await self.get_system_secret()
            for key in encrypted:
                # One attribute at a time, the way js-controller does it: a value that cannot be
                # read -- corrupted, or written under a different secret -- must not leave every
                # other password encrypted as well. Carrying on with an encrypted value would fail
                # later at the device, far from the cause, so each one says so here.
                try:
                    self.config = decrypt_native(secret, self.config, [key])
                except Exception as exc:  # noqa: BLE001
                    self.log.error(f"Cannot decrypt the configuration attribute {key}: {exc}")

    async def _create_instance_objects(self) -> None:
        """Create the objects that io-package.json declares in ``instanceObjects``.

        adapter-core does this on every start (``_createInstancesObjects``), and this SDK has to do
        it as well, because js-controller creates them only once, when the instance is added. An
        update copies the new list into the instance object and creates nothing, so an object that
        a new version declares would never appear in an instance that is older than that version.

        One entry that cannot be written costs only itself and is named in the log; the adapter
        starts anyway, as in JavaScript.
        """
        instance_obj = await self.get_foreign_object(self.instance_id)
        declared = (instance_obj or {}).get("instanceObjects")

        if not isinstance(declared, list):
            return

        for entry in declared:
            try:
                await self._create_instance_object(entry)
            except Exception as exc:  # noqa: BLE001
                self.log.warn(f"Cannot create the instance object {json.dumps(entry)}: {exc}")

    async def _create_instance_object(self, entry: Any) -> None:
        """Merge one entry of ``instanceObjects`` into the object that is stored.

        The merge is the one adapter-core makes: a name that the object already has and the whole
        ``native`` of an existing object are kept, so what a user renamed or configured survives a
        restart; every other attribute comes from io-package.json, dictionaries merged key by key
        at any depth. A state whose object did not exist yet gets ``common.def`` as its value.

        An object that the merge would not change is not written again. adapter-core rewrites it
        on every start; skipping that saves every subscriber an object change that is none.

        :param entry: the entry as io-package.json declares it, with an id relative to the
            namespace, or ``""`` for the namespace object itself
        """
        if (
            not isinstance(entry, dict)
            or not isinstance(entry.get("_id"), str)
            or not isinstance(entry.get("type"), str)
            or (entry["_id"] == "" and entry["type"] not in ("meta", "device"))
        ):
            self.log.error(f"{self.namespace} invalid instance object: {json.dumps(entry)}")
            return

        obj = copy.deepcopy(entry)
        rel = obj["_id"]

        if rel == self.namespace or rel.startswith(f"{self.namespace}."):
            id = rel
        else:
            id = f"{self.namespace}.{rel}" if rel else self.namespace

        obj["_id"] = id
        common = obj.get("common")

        if isinstance(common, dict):
            for key in ("name", "desc"):
                if key in common:
                    common[key] = _with_instance(common[key], self.instance)

        raw = await self._objects.get(f"{OBJECTS_PREFIX}{id}")
        existing = json.loads(raw) if raw else None

        if existing is None:
            merged = obj
        else:
            old_common = existing.get("common")
            if isinstance(common, dict) and isinstance(old_common, dict) and "name" in old_common:
                common.pop("name", None)
            if "native" in existing:
                obj.pop("native", None)
            merged = _merge_deep(existing, obj)
            if _without_stamps(merged) == _without_stamps(existing):
                return

        await self.set_foreign_object(id, merged)

        is_new_state = existing is None and obj["type"] == "state"
        if is_new_state and isinstance(common, dict) and "def" in common:
            await self.set_foreign_state(id, common["def"], ack=True)

    async def _load_log_targets(self) -> None:
        """Find the instances that already want the log, before anything is written.

        A transporter that was started first has its flag set long before this adapter existed, and
        a subscription only reports changes. Without this pass an adapter would reach admin's log
        tab only after the user closed and reopened it.
        """
        pattern = f"{STATES_PREFIX}{_INSTANCE_PREFIX}*{_LOGGING_SUFFIX}"

        with contextlib.suppress(Exception):
            keys = await self._states.keys(pattern)
            if not keys:
                return
            for key, raw in zip(keys, await self._states.mget(keys)):
                id = key[len(STATES_PREFIX) :] if key.startswith(STATES_PREFIX) else key
                self._note_log_target(id, raw)

    def _note_log_target(self, id: str, data: Any) -> None:
        """Add or drop one receiver, from the value of its ``.logging`` state.

        ``"true"`` as a string counts as well: the flag has been written by many versions of many
        adapters, and the JS client accepts both spellings for exactly that reason.

        Our own flag is ignored. An adapter that collects the log and also writes it would
        otherwise send every record to itself, log whatever the handler logs, and so on -- a loop
        bounded only by how fast the database is.

        :param id: the state's id, ``system.adapter.<namespace>.logging``
        :param data: the state as stored, or ``None``/``"null"`` when it was deleted
        """
        target = id[: -len(_LOGGING_SUFFIX)]

        if target == self.instance_id:
            return

        wants = False
        if data and data != "null":
            with contextlib.suppress(Exception):
                value = json.loads(data).get("val")
                wants = value is True or value == "true"

        if wants:
            self._log_targets.add(target)
        else:
            self._log_targets.discard(target)

    async def get_system_secret(self) -> str:
        """Read the system secret used to encrypt configuration values.

        Cached after the first read: it lives in ``system.config`` and does not change while an
        installation runs.

        Rarely needed directly -- :meth:`get_encrypted_config` and the automatic decryption of
        ``common.encryptedNative`` both go through it. Reach for it only when decrypting something
        this SDK does not decrypt for you.

        :returns: the secret, or ``''`` when the installation has none
        """
        if self._secret is None:
            obj = await self.get_foreign_object("system.config")
            self._secret = ((obj or {}).get("native") or {}).get("secret") or ""

        return self._secret

    async def get_encrypted_config(self, key: str) -> str | None:
        """Read a single encrypted value from the configuration.

        Only needed for values not listed in ``common.encryptedNative``; everything listed there is
        already decrypted in :attr:`config` by the time :meth:`on_ready` runs. Calling this on an
        entry that *is* listed would decrypt an already decrypted value and return rubbish.

        :param key: name of the entry in ``native``
        :returns: the plain text, or ``None`` when the entry is missing or not a non-empty string
        """
        value = self.config.get(key)

        if not isinstance(value, str) or not value:
            return None

        return decrypt(await self.get_system_secret(), value)

    async def _load_default_acl(self) -> None:
        """Read ``system.config.common.defaultNewAcl`` once at startup.

        An installation that has never configured it leaves ``self._default_new_acl`` at ``None``,
        and then no acl is stamped -- the same behaviour the JS client shows on such installs.
        """
        obj = await self.get_foreign_object("system.config")
        acl = ((obj or {}).get("common") or {}).get("defaultNewAcl")
        if acl:
            self._default_new_acl = acl

    def _default_acl_for(self, obj_type: str | None) -> dict[str, Any]:
        """The acl to stamp on a new object of ``obj_type`` from ``defaultNewAcl``.

        Mirrors the JS objects client: ``file`` is dropped (it is the default for files, not for
        the object itself) and ``state`` is kept only for states.
        """
        acl = dict(self._default_new_acl or {})
        acl.pop("file", None)
        if obj_type != "state":
            acl.pop("state", None)
        return acl

    # -- States -----------------------------------------------------------

    def _abs(self, id: str) -> str:
        """Prepend our own namespace unless the id is already absolute.

        Two things count as absolute: an id that already starts with this adapter's namespace, and
        anything below ``system.`` -- an adapter has to be able to reach ``system.adapter.…`` and
        ``system.config`` through the short methods as well.

        Note what this does *not* do: ``hue.0.lamp`` passed to :meth:`set_state` becomes
        ``myadapter.0.hue.0.lamp``, because a foreign namespace is indistinguishable from a local
        branch called ``hue``. Foreign ids belong in the ``*_foreign_*`` methods.
        """
        if id.startswith(f"{self.namespace}.") or id.startswith("system."):
            return id
        return f"{self.namespace}.{id}"

    async def set_state(
        self, id: str, val: Any, ack: bool = False, expire: int | None = None, user: str | None = None
    ) -> None:
        """Write one of our own states.

        The everyday way an adapter publishes a reading::

            await self.set_state("temperature", 21.5, ack=True)

        :param id: id relative to :attr:`namespace`; an absolute id is taken as it is
        :param val: the value, or a whole :class:`~iobroker.State` when ``q``, ``c`` or a pinned
            ``lc`` matter
        :param ack: ``True`` for a confirmed reading, ``False`` for a command towards a device. An
            adapter reporting what it measured always means ``True``; the default is ``False``
            only because that is ioBroker's own default.
        :param expire: seconds after which the state disappears by itself. Right for anything that
            is only true while something keeps refreshing it, wrong for a measurement that should
            still be readable tomorrow.
        """
        await self.set_foreign_state(self._abs(id), val, ack=ack, expire=expire, user=user)

    async def set_foreign_state(
        self, id: str, val: Any, ack: bool = False, expire: int | None = None, user: str | None = None
    ) -> None:
        """Write an arbitrary state.

        Writing and publishing go into a single MULTI -- the JS client does the
        same, and setState is the hottest path in the system.

        ``lc`` ("last change") only moves when the value actually changed; an unchanged write keeps
        the previous one. That distinction is what tells an adapter or a script that a reading is
        new rather than merely refreshed, so a sensor polled every 30 seconds does not look like it
        changes every 30 seconds. Reading the previous state for it is what the JS client does too,
        so the extra round-trip is part of the contract rather than an addition.

        :param id: absolute id, anywhere in the system
        :param val: the value, or a ready-made :class:`~iobroker.State`
        :param ack: ``True`` for a confirmed reading, ``False`` for a command
        :param expire: seconds until the state expires; omit for one that stays
        """
        await self._check_state(id, user, "setState")

        state = val if isinstance(val, State) else State(val=val, ack=ack)
        state.from_ = state.from_ or self.instance_id
        key = f"{STATES_PREFIX}{id}"

        wire = state.to_wire()

        # Only when the caller did not pin lc itself. The result goes into `wire`, never back onto
        # `state`: a caller reusing one State object for repeated writes would otherwise carry a
        # pinned lc forward for good.
        if state.lc is None:
            previous = None
            with contextlib.suppress(Exception):
                raw = await self._states.get(key)
                if raw:
                    previous = json.loads(raw)
            if previous and previous.get("lc") and _same_value(previous.get("val"), state.val):
                wire["lc"] = previous["lc"]

        payload = json.dumps(wire)

        # Counted here rather than in `set_state`, so the two forms and everything inside the SDK
        # that writes a state -- the status report included -- land in the same number.
        self.output_count += 1

        pipe = self._states.pipeline(transaction=True)
        if expire:
            pipe.setex(key, int(expire), payload)
        else:
            pipe.set(key, payload)
        pipe.publish(key, payload)
        await pipe.execute()

    # -- Acting for a user ------------------------------------------------

    async def _user_context(self, user: str | None) -> UserContext:
        """Resolve who an operation runs for, and what they are allowed.

        ``None`` -- the default everywhere -- means the adapter itself, which holds full rights and
        is checked against nothing. That is not laxness: the process holds the database credentials
        either way, so a check against itself would only be a check it could skip. The checks exist
        for the other case, where an adapter carries out what a *user* asked, the way web, admin or
        a REST adapter do.

        :param user: the user id, e.g. ``system.user.tom``, or ``None`` for the adapter itself
        :returns: the context the checks in :mod:`iobroker.permissions` take
        """
        if not user:
            return admin_context()

        cached = self._user_contexts.get(user)
        if cached is not None:
            return cached

        known = await self.get_foreign_object(user)

        if known is None:
            # Not an exception: the JS stack logs the unknown user and carries on with no rights,
            # so every check below refuses. Raising here instead would turn a typo in a request
            # into something that looks like a database failure.
            self.log.error(f"Unknown user {user}")
            context = UserContext(user=user)
        else:
            context = calculate_permissions(user, await self.get_object_view("system", "group"))

        self._user_contexts[user] = context

        return context

    def _invalidate_user_context(self, id: str) -> None:
        """Forget the cached rights when the objects they were computed from change.

        Everything, not just the one user: a group's membership list decides several users' rights
        at once, and recomputing on next use costs one read.

        :param id: the object that changed
        """
        if id.startswith(USER_PREFIX) or id.startswith(GROUP_PREFIX):
            self._user_contexts.clear()

    async def _check_state(self, id: str, user: str | None, command: str) -> None:
        """Refuse a state operation this user is not allowed -- the SDK's ``_checkStates``.

        The rights of a state live on its *object*, not on the value, so this reads the object
        first. Only when a user is named: without one there is nothing to check, and the read does
        not happen either, which keeps the adapter's own path exactly as fast as it was.

        :param id: absolute id of the state
        :param user: the user the operation runs for, or ``None`` for the adapter itself
        :param command: ``getState``, ``setState`` or ``delState``
        :raises PermissionDenied: when the user may not do this
        """
        if not user:
            return

        context = await self._user_context(user)

        if context.is_admin:
            return

        if not check_state(await self.get_foreign_object(id), context, command):
            raise PermissionDenied(user, id, command)

    async def _check_object(
        self, id: str, user: str | None, flag: Any, obj: dict[str, Any] | None = None
    ) -> None:
        """Refuse an object operation this user is not allowed -- the SDK's ``checkObjectRights``.

        Both halves are checked: what the user may do at all, and what the object's own ACL allows.
        Nothing happens without a user, and the extra read below only happens then.

        :param id: absolute id of the object
        :param user: the user the operation runs for, or ``None`` for the adapter itself
        :param flag: :data:`~iobroker.permissions.ACCESS_READ`, ``ACCESS_WRITE``, ``ACCESS_DELETE``,
            ``ACCESS_LIST`` or ``ACCESS_CREATE``
        :param obj: the object, when the caller has it already; read here otherwise
        :raises PermissionDenied: when the user may not do this
        """
        if not user:
            return

        context = await self._user_context(user)

        if context.is_admin:
            return

        if obj is None:
            raw = await self._objects.get(f"{OBJECTS_PREFIX}{id}")
            obj = json.loads(raw) if raw else None

        check_object_rights(id, obj, context, flag)

    async def _check_file(
        self, id: str, name: str | None, user: str | None, flag: Any, also: str | None = None
    ) -> None:
        """Refuse a file operation this user is not allowed -- the SDK's ``checkFileRights``.

        The file's own ACL sits in its metadata, so that is read first. ``also`` is the second right
        the JS client tests separately for two operations: listing a directory needs ``file.list``
        on top of read, and deleting needs ``file.delete`` on top of the delete flag.

        :param id: the id owning the file
        :param name: the file's path within that id, or ``None`` for the whole namespace
        :param user: the user the operation runs for, or ``None`` for the adapter itself
        :param flag: :data:`~iobroker.permissions.ACCESS_READ`, ``ACCESS_WRITE`` or ``ACCESS_DELETE``
        :param also: an additional right the user's groups must grant
        :raises PermissionDenied: when the user may not do this
        """
        if not user:
            return

        context = await self._user_context(user)

        if context.is_admin:
            return

        meta = await self.read_file_meta(id, name) if name else None

        check_file_rights(id, name, meta.acl if meta else None, context, flag, self._default_new_acl)

        if also and not context.may("file", also):
            raise PermissionDenied(user, f"{id}/{name}" if name else id, also)

    async def _check_subscribe(self, pattern: str, user: str | None, kind: str) -> None:
        """Refuse a subscription this user is not entitled to.

        Stricter than the JS stack, deliberately. ``SubscriptionManager.subscribeForeignStates``
        carries the comment ``// Todo check rights for options`` and subscribes whatever it is
        given, so a user who may not read a state can still be told every time it changes -- which
        is most of what reading it would have told them. Since no adapter uses this SDK yet, there
        is nothing to keep compatible with, and the safer behaviour is the one worth having.

        What can be checked depends on the pattern. A single id is checked against that object's
        own ACL. A wildcard cannot be: it matches ids that do not exist yet, so what is checked is
        the user's own right to read and list that kind at all.

        :param pattern: the pattern being subscribed, as absolute ids
        :param user: the user the subscription runs for, or ``None`` for the adapter itself
        :param kind: ``state``, ``object`` or ``file``
        :raises PermissionDenied: when the user may not receive this
        """
        if not user:
            return

        context = await self._user_context(user)

        if context.is_admin:
            return

        if "*" in pattern or "?" in pattern:
            for operation in ("read", "list"):
                if not context.may(kind, operation):
                    raise PermissionDenied(user, pattern, operation)
            return

        if kind == "state":
            if not check_state(await self.get_foreign_object(pattern), context, "getState"):
                raise PermissionDenied(user, pattern, "getState")
            return

        if kind == "object":
            await self._check_object(pattern, user, ACCESS_READ)
            return

        if not context.may("file", "read"):
            raise PermissionDenied(user, pattern, "read")

    async def get_state(self, id: str, user: str | None = None) -> State | None:
        """Read one of our own states.

        :param id: id relative to :attr:`namespace`
        :param user: read on behalf of this user, e.g. ``system.user.tom``, and refuse what they
            may not read. Omit it to read as the adapter, which is unrestricted.
        :returns: the state, or ``None`` when it has no value
        :raises PermissionDenied: when ``user`` may not read this state
        """
        return await self.get_foreign_state(self._abs(id), user=user)

    async def get_foreign_state(self, id: str, user: str | None = None) -> State | None:
        """Read an arbitrary state.

        This reads the value, not the object. Whether an id exists as an object and whether it
        carries a value are two separate questions, and this answers the second one: ``None`` means
        "no value", never "no such state".

        :param id: absolute id, e.g. ``hue.0.lamp.level``
        :param user: read on behalf of this user and refuse what they may not read. Omit it to read
            as the adapter, which is unrestricted.
        :returns: the state, or ``None`` when there is no value
        :raises PermissionDenied: when ``user`` may not read this state
        """
        await self._check_state(id, user, "getState")

        raw = await self._states.get(f"{STATES_PREFIX}{id}")
        if not raw:
            return None
        return State.from_wire(json.loads(raw))

    async def subscribe_states(self, pattern: str = "*", *, user: str | None = None) -> None:
        """Subscribe to our own states, delivered to :meth:`on_state_change`.

        :param pattern: glob relative to :attr:`namespace`. ``"*"`` is everything the adapter owns,
            ``"lamp.*"`` one branch of it.
        :param user: subscribe on behalf of this user and refuse what they may not read
        :raises PermissionDenied: when ``user`` may not receive these changes
        """
        await self.subscribe_foreign_states(f"{self.namespace}.{pattern}", user=user)

    async def subscribe_foreign_states(self, pattern: str, *, user: str | None = None) -> None:
        """Subscribe to arbitrary states, delivered to :meth:`on_state_change`.

        The pattern is a glob over absolute ids -- ``hue.0.*``, ``*.alive``, or a single id with no
        wildcard at all. ``"*"`` works and delivers every state change in the installation, which
        on a real system is a great deal of traffic for very little benefit; narrow it where you
        can.

        Subscribing twice to the same pattern is harmless, and one unsubscribe undoes it: what is
        recorded is the pattern, not how often it was asked for. Anything handing out subscriptions
        to several owners -- a script engine, say -- has to count them itself.

        The recorded patterns are replayed after a database outage, so a subscription survives the
        database going away and coming back without the adapter noticing.

        :param pattern: glob over absolute state ids
        :param user: subscribe on behalf of this user and refuse what they may not read. A single
            id is checked against its own ACL; a wildcard against the user's own right to read and
            list states, since the ids it will match are not known yet.
        :raises PermissionDenied: when ``user`` may not receive these changes
        """
        await self._check_subscribe(pattern, user, "state")

        full = f"{STATES_PREFIX}{pattern}"
        self._state_patterns.add(full)
        await self._sub.psubscribe(full)

    async def subscribe_objects(self, pattern: str = "*", *, user: str | None = None) -> None:
        """Subscribe to changes of our own objects, delivered to :meth:`on_object_change`.

        :param pattern: glob relative to :attr:`namespace`
        :param user: subscribe on behalf of this user and refuse what they may not read
        :raises PermissionDenied: when ``user`` may not receive these changes
        """
        await self.subscribe_foreign_objects(f"{self.namespace}.{pattern}", user=user)

    async def subscribe_foreign_objects(self, pattern: str, *, user: str | None = None) -> None:
        """Subscribe to changes of arbitrary objects.

        Needed to notice configuration changes made in the admin UI while the adapter runs, and to
        follow structure another adapter creates.

        Objects and states are two databases and two subscriptions: watching ``hue.0.lamp`` as an
        object says nothing about its value changing.

        :param pattern: glob over absolute object ids
        :param user: subscribe on behalf of this user and refuse what they may not read
        :raises PermissionDenied: when ``user`` may not receive these changes
        """
        await self._check_subscribe(pattern, user, "object")

        full = f"{OBJECTS_PREFIX}{pattern}"
        self._object_patterns.add(full)
        await self._osub.psubscribe(full)

    async def unsubscribe_states(self, pattern: str = "*") -> None:
        """Stop receiving changes of our own states.

        :param pattern: the pattern that was subscribed, relative to :attr:`namespace`
        """
        await self.unsubscribe_foreign_states(f"{self.namespace}.{pattern}")

    async def unsubscribe_foreign_states(self, pattern: str) -> None:
        """Stop receiving changes matching ``pattern``.

        The pattern has to be the one that was subscribed, character for character: this removes a
        subscription, it does not cancel every subscription a pattern would overlap. Unsubscribing
        ``hue.0.*`` leaves ``hue.0.lamp.level`` in place, exactly as it does in the JS adapter and
        in Redis itself.

        Unknown patterns are ignored rather than reported. Removing a subscription that is not
        there is what the caller wanted either way, and a script engine tearing down a script
        should not have to know whether a neighbour still holds the same pattern.

        The patterns the adapter needs for itself -- its messagebox, the controller's ``sigKill``,
        ``system.config`` -- are refused with a warning instead of being removed. An adapter that
        unsubscribed its own ``sigKill`` could no longer be stopped, and nothing about that symptom
        would point back at the call that caused it.

        :param pattern: the pattern as it was subscribed, character for character
        """
        await self._unsubscribe(f"{STATES_PREFIX}{pattern}", self._state_patterns, self._sub)

    async def unsubscribe_objects(self, pattern: str = "*") -> None:
        """Stop receiving changes of our own objects.

        :param pattern: the pattern that was subscribed, relative to :attr:`namespace`
        """
        await self.unsubscribe_foreign_objects(f"{self.namespace}.{pattern}")

    async def unsubscribe_foreign_objects(self, pattern: str) -> None:
        """Stop receiving object changes matching ``pattern``.

        The same rules as :meth:`unsubscribe_foreign_states`: the pattern has to match the
        subscribed one exactly, unknown ones are ignored, and the adapter's own ``system.config``
        subscription is refused.

        :param pattern: the pattern as it was subscribed
        """
        await self._unsubscribe(f"{OBJECTS_PREFIX}{pattern}", self._object_patterns, self._osub)

    async def subscribe_files(self, pattern: str = "*", *, user: str | None = None) -> None:
        """Watch files below our own namespace, delivered to :meth:`on_file_change`.

        :param pattern: glob over the paths inside the adapter's own id
        :param user: subscribe on behalf of this user and refuse what they may not read
        :raises PermissionDenied: when ``user`` may not receive these changes
        """
        await self.subscribe_foreign_files(self.namespace, pattern, user=user)

    async def subscribe_foreign_files(
        self, id: str, pattern: str = "*", *, user: str | None = None
    ) -> None:
        """Watch files of ``id``, delivered to :meth:`on_file_change`.

        ``id`` is the object that owns the files -- ``vis-2.0``, ``admin.admin`` -- and ``pattern``
        matches the path inside it, so ``subscribe_foreign_files("vis-2.0", "main/*")``.

        Files travel on the objects connection: they live in the objects database, keyed
        ``cfg.f.<id>$%$<name>``. That is why this sits beside the object subscriptions rather than
        the state ones.

        The pattern carries the ``$%$data`` suffix, which is not decoration: it is what the JS
        client subscribes with, and each backend needs it for a different reason. Real Redis
        delivers on the data key itself, so without the suffix nothing matches at all; the built-in
        server strips the suffix again before registering, so it accepts the same string. Leaving
        it off is silent on both -- a subscription that exists and never fires.

        :param id: the object that owns the files
        :param pattern: glob over the paths inside that id, e.g. ``"main/*"``
        :param user: subscribe on behalf of this user, whose groups must grant reading files
        :raises PermissionDenied: when ``user`` may not receive these changes
        """
        await self._check_subscribe(f"{id}/{pattern}", user, "file")

        full = f"{FILES_PREFIX}{id}{FILE_SEPARATOR}{pattern}{FILE_SEPARATOR}data"
        self._object_patterns.add(full)
        await self._osub.psubscribe(full)

    async def unsubscribe_files(self, pattern: str = "*") -> None:
        """Stop watching files below our own namespace.

        :param pattern: the pattern that was subscribed
        """
        await self.unsubscribe_foreign_files(self.namespace, pattern)

    async def unsubscribe_foreign_files(self, id: str, pattern: str = "*") -> None:
        """Stop watching files of ``id`` matching ``pattern``.

        Both halves have to match what was subscribed -- the owning id as well as the pattern.

        :param id: the object that owns the files
        :param pattern: the pattern as it was subscribed
        """
        await self._unsubscribe(
            f"{FILES_PREFIX}{id}{FILE_SEPARATOR}{pattern}{FILE_SEPARATOR}data",
            self._object_patterns,
            self._osub,
        )

    async def subscribe_logs(self) -> None:
        """Collect the whole system's log, delivered to :meth:`on_log`.

        What ioBroker calls a log transporter -- an adapter that collects the log rather than
        writing to it. All of it or none: there is no pattern, because the channel is named after
        the *receiver*, not the sender. Every adapter reads the ``.logging`` flags, sees this one
        set, and pushes each of its records to this instance's channel.

        Two things happen here, and both are needed. The flag is what makes the others send, and
        the subscription is what receives; setting the flag without subscribing is a system busily
        publishing into a channel nobody reads.

        An adapter that means to do this should also declare ``common.logTransporter`` in its
        io-package.json. That is what makes the *host* forward what it captured -- the log of
        adapters that crashed before they could write anything themselves, and the host's own.

        Not called by an ordinary adapter. Writing the log is :attr:`log`; this is for collecting
        everybody else's.
        """
        channel = f"{LOG_PREFIX}{self.instance_id}"
        self._state_patterns.add(channel)
        await self._sub.psubscribe(channel)
        await self.set_foreign_state(f"{self.instance_id}{_LOGGING_SUFFIX}", True, ack=True)

    async def unsubscribe_logs(self) -> None:
        """Stop collecting the log.

        Clears the flag first: the senders stop as soon as they see it, and a record already on its
        way then arrives at a channel that is still subscribed rather than at nobody.
        """
        await self.set_foreign_state(f"{self.instance_id}{_LOGGING_SUFFIX}", False, ack=True)
        await self._unsubscribe(f"{LOG_PREFIX}{self.instance_id}", self._state_patterns, self._sub)

    async def _unsubscribe(self, full: str, patterns: set[str], sub: Any) -> None:
        """Drop one recorded pattern and tell the server, if there is one yet.

        Both halves matter. The set is what a reconnect replays, so a pattern left in it would come
        back on the next outage; the server call is what stops the traffic now. Doing only one of
        them is the kind of bug that shows up hours later as a handler firing for something the
        script no longer watches.
        """
        if full in self._internal_patterns:
            self.log.warn(f"refusing to unsubscribe {full!r}: the adapter needs it to work")
            return

        if full not in patterns:
            return

        patterns.discard(full)

        # Before `run()` there is no connection, and after a reconnect the pattern is simply not
        # replayed. Neither is an error -- the recorded set is the source of truth.
        if sub is not None:
            with contextlib.suppress(Exception):
                await sub.punsubscribe(full)

    # -- Objects ----------------------------------------------------------

    async def get_object(self, id: str, user: str | None = None) -> dict[str, Any] | None:
        """Read one of our own objects.

        :param id: id relative to :attr:`namespace`
        :param user: read on behalf of this user and refuse what they may not read
        :returns: the object, or ``None`` when it does not exist
        :raises PermissionDenied: when ``user`` may not read this object
        """
        return await self.get_foreign_object(self._abs(id), user=user)

    async def get_foreign_object(self, id: str, user: str | None = None) -> dict[str, Any] | None:
        """Read an arbitrary object.

        Entries another adapter listed in ``common.protectedNative`` are removed on the way out.
        ioBroker enforces that in the client, not in the database, and this SDK talks to the
        database directly -- so without doing it here, reading a foreign instance object would hand
        over exactly what the flag exists to withhold.

        :param id: absolute id, e.g. ``hue.0.lamp`` or ``system.adapter.hue.0``
        :returns: the object, or ``None`` when it does not exist
        """
        raw = await self._objects.get(f"{OBJECTS_PREFIX}{id}")

        if not raw:
            return None

        obj = json.loads(raw)
        # After the read, not before: the object's own ACL is what decides, and it is in the object.
        await self._check_object(id, user, ACCESS_READ, obj)

        return strip_protected(self.name, id, obj)

    async def set_object(self, id: str, obj: dict[str, Any], user: str | None = None) -> None:
        """Create or overwrite one of our own objects.

        Overwrites without asking, including whatever a user edited in admin. For anything that
        runs on every start, :meth:`set_object_not_exists` or :meth:`extend_object` is almost
        always what was meant.

        :param id: id relative to :attr:`namespace`
        :param obj: the object; ``_id``, ``from`` and ``ts`` are filled in here
        :param user: write on behalf of this user and refuse what they may not write
        :raises PermissionDenied: when ``user`` may not write this object
        """
        await self.set_foreign_object(self._abs(id), obj, user=user)

    async def set_foreign_object(self, id: str, obj: dict[str, Any], user: str | None = None) -> None:
        """Create or overwrite an object.

        Maintains the index sets when the installation uses them -- otherwise
        the objects would be missing from ``getObjectView`` later on.

        An object arriving without an ``acl`` of its own inherits the installation's default, and
        an existing object keeps the acl it already had: overwriting must never silently reset
        rights somebody set.

        :param id: absolute id
        :param obj: the object. ``_id``, ``from`` and ``ts`` are set here and ``native`` defaults
            to an empty dict, so the caller supplies ``type``, ``common`` and whatever else the
            object needs.
        """
        # Against the object as it is now, not against the one being written: whether a user may
        # overwrite something is decided by what is there, which is also how the JS client reads it.
        await self._check_object(id, user, ACCESS_WRITE)

        obj = dict(obj)
        obj["_id"] = id
        obj.setdefault("native", {})
        obj["from"] = self.instance_id
        obj["ts"] = now_ms()
        key = f"{OBJECTS_PREFIX}{id}"

        # ACL: a new object that carries no acl of its own inherits the installation's default,
        # just like the JS objects client does. An acl already present on the incoming object, or
        # on the object being overwritten, is left untouched -- overwriting must not silently reset
        # rights a user changed. The extra read happens only when there is a default to apply and
        # the caller supplied no acl, so the common create-with-acl path stays a single write.
        if self._default_new_acl and not obj.get("acl"):
            old_acl = None
            existing = await self._objects.get(key)
            if existing:
                with contextlib.suppress(Exception):
                    old_acl = json.loads(existing).get("acl")
            obj["acl"] = old_acl or self._default_acl_for(obj.get("type"))

        payload = json.dumps(obj)

        await self._objects.set(key, payload)
        await self._objects.publish(key, payload)

        if obj.get("type"):
            use_sets = await self._objects.get("meta.objects.features.useSets")
            if use_sets and int(use_sets):
                with contextlib.suppress(Exception):
                    await self._objects.sadd(
                        f"{SETS_PREFIX}object.type.{obj['type']}", key
                    )

    async def set_object_not_exists(
        self, id: str, obj: dict[str, Any], user: str | None = None
    ) -> bool:
        """Create the object only if it does not exist yet.

        Returns whether it was written -- this is what keeps user edits to
        ``common`` from being reset on every start.

        The right way to declare the objects an adapter owns from :meth:`on_ready`: call it every
        time, and from the second start onwards it does nothing.

        :param id: id relative to :attr:`namespace`
        :param obj: the object to create
        :returns: ``True`` when it was created, ``False`` when it was already there
        """
        if await self.get_object(id, user=user) is not None:
            return False
        await self.set_object(id, obj, user=user)
        return True

    async def extend_object(self, id: str, patch: dict[str, Any], user: str | None = None) -> None:
        """Merge a patch into an existing object.

        Shallow per section: ``common`` and ``native`` are merged key by key, everything else is
        replaced. That is what ``extendObject`` does in JavaScript, and adapters rely on it to
        change one field without rewriting an object a user may have edited.

        One level deep only: passing ``{"common": {"custom": {...}}}`` replaces ``common.custom``
        whole rather than merging inside it.

        :param id: id relative to :attr:`namespace`
        :param patch: the fields to change
        """
        current = await self.get_foreign_object(self._abs(id), user=user) or {}
        merged = {**current}

        for key, value in patch.items():
            if key in ("common", "native") and isinstance(value, dict):
                merged[key] = {**(current.get(key) or {}), **value}
            else:
                merged[key] = value

        await self.set_foreign_object(self._abs(id), merged, user=user)

    async def delete_object(self, id: str, user: str | None = None) -> None:
        """Remove one of our own objects.

        Removes the object, not its value: a state's object and its state live in two different
        databases, and :meth:`delete_state` takes care of the other one.

        :param id: id relative to :attr:`namespace`
        :param user: delete on behalf of this user and refuse what they may not delete
        :raises PermissionDenied: when ``user`` may not delete this object
        """
        await self.delete_foreign_object(self._abs(id), user=user)

    async def delete_foreign_object(self, id: str, user: str | None = None) -> None:
        """Remove an arbitrary object, keeping the type index in step.

        Exactly this one object. Children are not followed -- deleting ``hue.0.lamp`` leaves
        ``hue.0.lamp.level`` behind, orphaned but still there, which is how the JS client behaves
        as well.

        :param id: absolute id
        """
        key = f"{OBJECTS_PREFIX}{id}"
        obj = await self.get_foreign_object(id)

        await self._check_object(id, user, ACCESS_DELETE, obj)

        await self._objects.delete(key)
        await self._objects.publish(key, "null")

        # Leaving the id in the type set would make it show up in views pointing at nothing.
        if obj and obj.get("type"):
            with contextlib.suppress(Exception):
                await self._objects.srem(f"{SETS_PREFIX}object.type.{obj['type']}", key)

    async def delete_state(self, id: str, user: str | None = None) -> None:
        """Remove one of our own states, meaning its value.

        Subscribers see this as a change to ``None``.

        :param id: id relative to :attr:`namespace`
        :param user: delete on behalf of this user and refuse what they may not delete
        :raises PermissionDenied: when ``user`` may not delete this state
        """
        await self.delete_foreign_state(self._abs(id), user=user)

    async def delete_foreign_state(self, id: str, user: str | None = None) -> None:
        """Remove an arbitrary state.

        :param id: absolute id
        :param user: delete on behalf of this user and refuse what they may not delete
        :raises PermissionDenied: when ``user`` may not delete this state
        """
        await self._check_state(id, user, "delState")

        self.output_count += 1
        key = f"{STATES_PREFIX}{id}"
        await self._states.delete(key)
        await self._states.publish(key, "null")

    async def get_object_view(
        self,
        design: str,
        view: str,
        startkey: str = "",
        endkey: str = "香",
        user: str | None = None,
    ) -> list[dict[str, Any]]:
        """List objects of one type within an id range.

        Only the ``system`` design is supported, where the view name is the object type -- that is
        what adapters actually use. The JavaScript client runs Lua for this; here the type index
        sets are read instead, because the states database cannot run Lua at all and the objects
        database only sometimes can. Where the sets are switched off it falls back to scanning.

        The range is inclusive on both ends and compares ids as strings, which is what makes
        ``startkey="hue.0."`` with the default ``endkey`` mean "everything below hue.0" -- the
        default is a high code point chosen to sort after any real id.

        :param design: must be ``system``
        :param view: object type, e.g. ``state``, ``channel``, ``device``, ``instance``
        :param startkey: lowest id to include
        :param endkey: highest id to include
        :returns: the matching objects, ordered by id
        :raises ValueError: for any design other than ``system``
        """
        if design != "system":
            raise ValueError(f'Only the "system" design is supported, got "{design}"')

        context = await self._listing_context(user, "object")

        keys = await self._view_keys(view)
        ids = sorted(k[len(OBJECTS_PREFIX) :] for k in keys)
        wanted = [f"{OBJECTS_PREFIX}{i}" for i in ids if startkey <= i <= endkey]

        if not wanted:
            return []

        raw = await self._objects.mget(wanted)
        objects = [json.loads(r) for r in raw if r]

        return [
            stripped
            # Two filters, in this order: what the user may not see leaves the list entirely, and
            # what stays still loses another adapter's protected settings.
            for obj in objects
            if (context is None or check_object(obj, context, ACCESS_READ))
            and (stripped := strip_protected(self.name, obj.get("_id", ""), obj)) is not None
        ]

    async def _view_keys(self, view: str) -> list[str]:
        """Collect the object keys of one type, from the index when there is one."""
        # Never ask the built-in servers: they do not implement smembers, and the attempt is
        # not silent -- the controller logs "smembers NOT SUPPORTED" for every view an adapter
        # opens. Suppressing the exception below still leaves that line in the user's log.
        # (sadd, used when writing objects, *is* supported there, so only this side is gated.)
        use_sets = None
        if not self._objects_cfg.is_builtin:
            use_sets = await self._objects.get("meta.objects.features.useSets")

        if use_sets and int(use_sets):
            with contextlib.suppress(Exception):
                members = await self._objects.smembers(f"{SETS_PREFIX}object.type.{view}")
                if members:
                    return list(members)

        # No index: walk everything and filter. Expensive, but the alternative is returning
        # nothing on an installation that has the sets switched off.
        keys: list[str] = []
        cursor = 0

        while True:
            cursor, batch = await self._objects.scan(cursor=cursor, match=f"{OBJECTS_PREFIX}*", count=500)
            keys.extend(batch)
            if cursor == 0:
                break

        if not keys:
            return []

        raw = await self._objects.mget(keys)

        return [
            key
            for key, value in zip(keys, raw)
            if value and json.loads(value).get("type") == view
        ]

    async def _listing_context(self, user: str | None, kind: str) -> UserContext | None:
        """The context a listing filters with, or ``None`` when there is nothing to filter.

        A listing is two questions, and the JS client asks both: may this user list at all, and
        which of the results may they see. This answers the first and hands back what answers the
        second.

        :param user: the user the listing runs for, or ``None`` for the adapter itself
        :param kind: ``object`` or ``file``
        :returns: the context to filter each entry with, or ``None`` for no filtering
        :raises PermissionDenied: when the user may not list at all
        """
        if not user:
            return None

        context = await self._user_context(user)

        if context.is_admin:
            return None

        if not context.may(kind, "list"):
            raise PermissionDenied(user, "*", ACCESS_LIST)

        return context

    async def get_adapter_objects(self, user: str | None = None) -> dict[str, dict[str, Any]]:
        """Read every object in our own namespace, keyed by id.

        What an adapter uses on startup to find out what it created last time: which devices it
        already knows, and which have since disappeared from the hardware and want cleaning up.

        :returns: every object below ``<namespace>.``, by absolute id. The instance object itself
            (``system.adapter.<namespace>``) is not among them -- it lives elsewhere in the tree.
        """
        context = await self._listing_context(user, "object")
        pattern = f"{OBJECTS_PREFIX}{self.namespace}.*"
        keys = await self._objects.keys(pattern)

        if not keys:
            return {}

        raw = await self._objects.mget(keys)

        return {
            key[len(OBJECTS_PREFIX) :]: json.loads(value)
            for key, value in zip(keys, raw)
            if value and (context is None or check_object(json.loads(value), context, ACCESS_READ))
        }

    async def get_object_list(self, user: str | None = None) -> dict[str, dict[str, Any]]:
        """Read every object in the system, keyed by id -- the counterpart of ``getObjectList``.

        A script engine needs this: resolving an object's name, its channel or the enums it belongs
        to has to answer synchronously while a handler runs, and that is only possible from a cache
        held in the process. The JS script engine loads the same way ("requesting all objects") and
        keeps it current through a subscription.

        Protected native entries are stripped, exactly as in :meth:`get_foreign_object` -- a bulk
        read must not be the loophole around ``protectedNative``.
        """
        context = await self._listing_context(user, "object")
        keys = await self._objects.keys(f"{OBJECTS_PREFIX}*")
        if not keys:
            return {}

        objects: dict[str, dict[str, Any]] = {}
        # In batches: a large installation has tens of thousands of objects, and one mget with all
        # of them builds a single reply big enough to matter on a small machine.
        for start in range(0, len(keys), 1000):
            batch = keys[start : start + 1000]
            for key, value in zip(batch, await self._objects.mget(batch)):
                if not value:
                    continue
                id = key[len(OBJECTS_PREFIX) :]
                obj = json.loads(value)
                if context is not None and not check_object(obj, context, ACCESS_READ):
                    continue
                objects[id] = strip_protected(self.name, id, obj)

        return objects

    # -- Files ------------------------------------------------------------

    def _file_client(self) -> Any:
        """The byte-mode connection used for file content.

        Opened lazily: most adapters never touch files, and a second connection per adapter is not
        free on a small installation.
        """
        if self._files is None:
            self._files = connect_async(self._objects_cfg, decode=False)

        return self._files

    async def write_file(
        self,
        id: str,
        name: str,
        data: bytes | str,
        mime_type: str | None = None,
        user: str | None = None,
    ) -> None:
        """Store a file in the object database.

        Files live in the database rather than on disk, which is what makes them survive a backup
        and reach every host in a multihost setup.

        There are no directories to create first: the path is part of the key, so writing
        ``icons/lamp.png`` is enough for :meth:`read_dir` to report an ``icons`` directory.

        Overwriting keeps the file's ``createdAt`` and its acl, and moves ``modifiedAt`` -- a file
        that is rewritten is the same file, not a new one.

        :param id: owning id; pass the adapter namespace for its own files
        :param name: path within that id, e.g. ``icons/lamp.png``
        :param data: content, as bytes or text. Text is encoded as UTF-8.
        :param mime_type: override the type derived from the extension. Worth passing for an
            extension the table does not know, since admin serves files with this header.
        """
        await self._check_file(id, name, user, ACCESS_WRITE)

        is_text = isinstance(data, str)
        payload = data.encode() if is_text else data
        guessed, binary = guess_mime_type(name, is_text)
        now = now_ms()

        existing = await self.read_file_meta(id, name)
        meta = FileMeta(
            size=len(payload),
            mime_type=mime_type or guessed,
            binary=binary,
            created_at=existing.created_at if existing else now,
            modified_at=now,
            acl=existing.acl if existing else None,
        )

        data_key = file_key(FILES_PREFIX, id, name, "data")
        meta_key = file_key(FILES_PREFIX, id, name, "meta")

        client = self._file_client()
        await client.set(data_key, payload)
        # The JavaScript client publishes the byte length here, not the content.
        await client.publish(data_key, str(len(payload)))
        await self._objects.set(meta_key, json.dumps(meta.to_wire()))

    async def read_file(self, id: str, name: str, user: str | None = None) -> bytes | None:
        """Read a file's content.

        Always bytes, never text: the caller knows whether it stored an image or a JSON document,
        this layer does not, and guessing would corrupt one of the two. Text comes back with
        ``.decode()``.

        :param id: owning id
        :param name: path within that id
        :returns: the content, or ``None`` when there is no such file
        """
        await self._check_file(id, name, user, ACCESS_READ)

        return await self._file_client().get(file_key(FILES_PREFIX, id, name, "data"))

    async def read_file_meta(self, id: str, name: str, user: str | None = None) -> FileMeta | None:
        """Read what is recorded about a file, without its content.

        Size, media type, timestamps and acl. Cheap where :meth:`read_file` is not, which makes it
        the right way to answer "has this changed" or "how big is it" for a large file.

        :param id: owning id
        :param name: path within that id
        :returns: the metadata, or ``None`` when there is no such file
        """
        raw = await self._objects.get(file_key(FILES_PREFIX, id, name, "meta"))
        meta = FileMeta.from_wire(json.loads(raw)) if raw else None

        if user:
            # Not through _check_file: that reads the metadata itself, and this is the read.
            context = await self._user_context(user)
            if not context.is_admin:
                check_file_rights(
                    id, name, meta.acl if meta else None, context, ACCESS_READ, self._default_new_acl
                )

        return meta

    async def unlink(self, id: str, name: str, user: str | None = None) -> None:
        """Delete a file, both its content and its metadata.

        One file, not a directory: there is no recursion here, and a path that names no file is
        not an error.

        :param id: owning id
        :param name: path within that id
        """
        # A file has no delete bit, so for anyone but an administrator this refuses -- which is what
        # the JS client does today, and what admin therefore already behaves like.
        await self._check_file(id, name, user, ACCESS_DELETE, also="delete")

        data_key = file_key(FILES_PREFIX, id, name, "data")

        await self._file_client().delete(data_key)
        # Announce it, exactly as the JS client's `_delBinaryState` does. Without this a subscriber
        # on real Redis never learns the file is gone: a DEL notifies nobody there. The built-in
        # server does publish on the delete itself, which is what makes the omission invisible
        # until an installation moves to Redis.
        await self._file_client().publish(data_key, "null")
        await self._objects.delete(file_key(FILES_PREFIX, id, name, "meta"))

    async def read_dir(self, id: str, path: str = "", user: str | None = None) -> list[dict[str, Any]]:
        """List one level of the file store.

        The built-in server does not glob file keys the way it globs object keys: it treats the
        pattern as a directory and answers with one level of entries. Measured rather than assumed,
        because getting the shape wrong returns an empty list instead of an error --

            keys("cfg.f.<id>$%$*")          -> the top level
            keys("cfg.f.<id>$%$icons/*")    -> inside "icons"
            keys("cfg.f.<id>$%$icons")      -> nothing at all

        Subdirectories come back as a synthetic ``<dir>/_data.json`` entry, which is how they are
        told apart from files here.

        :param id: owning id
        :param path: directory within that id; empty for the top level
        :returns: one entry per name, each with ``file`` and ``is_dir``
        """
        # Read, plus the user's own right to list: the same two the JS client tests here.
        await self._check_file(id, path or None, user, ACCESS_READ, also="list")

        prefix = normalize_name(path)

        if prefix and not prefix.endswith("/"):
            prefix += "/"

        keys = await self._objects.keys(f"{FILES_PREFIX}{id}{FILE_SEPARATOR}{prefix}*")
        entries: dict[str, bool] = {}

        for key in keys:
            parts = split_file_key(FILES_PREFIX, key)

            if not parts:
                continue

            name = parts[1]

            # Only the meta half is listed; data and meta describe the same entry.
            if parts[2] != "meta":
                continue

            relative = name[len(prefix) :] if prefix and name.startswith(prefix) else name

            if relative.endswith("_data.json"):
                directory = relative[: -len("_data.json")].rstrip("/")
                if directory:
                    entries[directory] = True
            elif relative:
                entries[relative] = False

        context = None
        if user:
            resolved = await self._user_context(user)
            context = None if resolved.is_admin else resolved

        listed: list[dict[str, Any]] = []

        for name, is_dir in sorted(entries.items()):
            # Per entry, which the JS client does not do: it checks the directory and hands over
            # everything in it. A listing that names files the user may not read gives away what is
            # there, so each file is checked against its own ACL here. Directories have no metadata
            # of their own and stay, as they do in JavaScript.
            if context is not None and not is_dir:
                meta = await self.read_file_meta(id, f"{prefix}{name}")
                if not check_file(
                    meta.acl if meta else None, context, ACCESS_READ, self._default_new_acl
                ):
                    continue

            listed.append({"file": name, "is_dir": is_dir})

        return listed

    # -- Messages ---------------------------------------------------------

    async def send_to(
        self, target: str, command: str, message: Any = None, *, user: str | None = None
    ) -> None:
        """Send a message to another instance.

        Fire and forget: no callback is attached, so the receiver has nothing to answer to and
        this returns as soon as the message is published. Delivery is not confirmed either -- a
        message to an instance that is not running is simply gone, exactly as in JavaScript.

        :param target: the receiving instance as ``<name>.<instance>``, e.g. ``telegram.0``. Note
            that this is *not* prefixed with ``system.adapter.``; that is added here.
        :param command: what the receiver switches on in its ``on_message``
        :param message: the payload, anything JSON can carry
        :param user: send on behalf of this user, whose groups must grant ``other.sendto``. That is
            the right ioBroker's own ``commandsPermissions`` table assigns to ``sendTo``; unlike
            here, ``adapter-core`` leaves testing it to whoever built the request, so this is
            stricter than JavaScript on purpose.
        :raises PermissionDenied: when ``user`` may not send messages
        """
        if user:
            context = await self._user_context(user)
            if not context.is_admin and not context.may("other", "sendto"):
                raise PermissionDenied(user, f"system.adapter.{target}", "sendto")

        self.output_count += 1
        payload = {
            "command": command,
            "message": message,
            "from": self.instance_id,
            "callback": None,
        }
        await self._states.publish(
            f"{MESSAGE_PREFIX}system.adapter.{target}", json.dumps(payload)
        )

    async def reply(self, msg: Message, result: Any) -> None:
        """Answer a message that expects a reply.

        Answers the sender of ``msg`` on its own messagebox, carrying the callback it sent along --
        which is how the sender's ``sendTo`` finds the answer it was waiting for.

        A message without a callback is silently not answered, so guarding the call is optional::

            await self.reply(msg, {"devices": found})

        :param msg: the message being answered, as it arrived in :meth:`on_message`
        :param result: the payload for the sender
        """
        if not msg.callback:
            return
        self.output_count += 1
        callback = dict(msg.callback)
        callback["ack"] = True
        payload = {
            "command": msg.command,
            "message": result,
            "from": self.instance_id,
            "callback": callback,
        }
        await self._states.publish(f"{MESSAGE_PREFIX}{msg.from_}", json.dumps(payload))

    # -- Event loop -------------------------------------------------------

    async def _open_subscription(self, client: Any, patterns: set[str]) -> Any:
        """Open a pub/sub connection and apply the recorded patterns.

        Used at startup and again after every reconnect, which is why it takes the patterns rather
        than reading them from the adapter: the two callers pass the same set, but replaying it is
        the whole point of keeping it.
        """
        sub = client.pubsub()

        for pattern in patterns:
            await sub.psubscribe(pattern)

        return sub

    async def _run_pump(self, kind: str) -> None:
        """Consume one pub/sub stream for as long as the adapter runs.

        Measured, not assumed: redis-py restores a dropped subscription by itself, and an adapter
        survives the database going away and coming back without any help from here. This loop is
        the backstop for the case where an error does escape ``listen()`` -- previously that ended
        the adapter, which cost a process restart and everything it held in memory.

        The backoff is capped rather than unbounded: an adapter that retries every 30 seconds
        during a long outage is preferable to one that has backed off to an hour and stays dark
        long after the database returned.
        """
        delay = 1.0

        while not self._stopping.is_set():
            sub = self._sub if kind == "states" else self._osub
            patterns = self._state_patterns if kind == "states" else self._object_patterns

            # listen() over a subscription with no patterns returns at once, which would turn this
            # into a busy loop. Most adapters never subscribe to objects, so this is the normal
            # case rather than an edge one.
            if not patterns:
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(self._stopping.wait(), timeout=1.0)
                continue

            try:
                async for raw in sub.listen():
                    if raw.get("type") != "pmessage":
                        continue

                    delay = 1.0  # a message proves the connection works

                    try:
                        await self._dispatch(raw["channel"], raw["data"])
                    except Exception:  # noqa: BLE001
                        self.log.error(f"Failed to handle {raw['channel']}", exc_info=True)

                if self._stopping.is_set():
                    return
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                if self._stopping.is_set():
                    return
                self.log.warn(f"{kind} subscription lost ({exc}); reconnecting in {delay:.0f}s")

            if self._stopping.is_set():
                return

            # Wait, but wake immediately when the adapter is asked to stop -- otherwise a shutdown
            # during an outage would hang for the length of the backoff.
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._stopping.wait(), timeout=delay)

            if self._stopping.is_set():
                return

            delay = min(delay * 2, 30.0)

            try:
                client = self._states if kind == "states" else self._objects

                with contextlib.suppress(Exception):
                    await sub.aclose()

                new_sub = await self._open_subscription(client, patterns)

                if kind == "states":
                    self._sub = new_sub
                else:
                    self._osub = new_sub

                # The backoff is deliberately not reset here. Reopening a subscription succeeds
                # even while the database is still gone, so resetting on that would keep retrying
                # every second for the whole outage. Only a message that actually arrives proves
                # the connection works, and that is where it resets.
                self.log.info(f"{kind} subscription reopened ({len(patterns)} pattern(s))")
            except Exception as exc:  # noqa: BLE001
                self.log.warn(f"Could not reopen the {kind} subscription: {exc}")

    async def _dispatch(self, channel: str, data: str) -> None:
        """Route one published message to the hook it belongs to.

        Everything the adapter ever receives passes through here, from both connections, and the
        channel name is all there is to tell the kinds apart. The order of the tests below is
        therefore load-bearing -- see the comments at each branch. Roughly:

            ``cfg.f.…``      a file      -> :meth:`on_file_change`
            ``cfg.o.…``      an object   -> :meth:`on_object_change`
            ``log.…``        a log line  -> :meth:`on_log`
            ``messagebox.…`` a message   -> :meth:`on_message`
            anything else    a state     -> :meth:`on_state_change`, unless it is our ``sigKill``

        :param channel: the channel the message was published on, prefix and all
        :param data: the payload, JSON in every case except a deletion, which sends ``"null"``
        """
        # Counted before it is routed, and for every kind: `inputCount` answers "how much is this
        # adapter being asked to handle", and a file change or a log line costs the same event loop
        # a state change does.
        self.input_count += 1

        # Files travel on the objects connection as well, under their own prefix. Checked before
        # objects because `cfg.f.` and `cfg.o.` only differ in one character, and getting the order
        # wrong would hand a file change to `on_object_change` as an object that will not parse.
        if channel.startswith(FILES_PREFIX):
            rest = channel[len(FILES_PREFIX) :]
            owner, _, name = rest.partition(FILE_SEPARATOR)
            # The server appends `$%$meta` or `$%$data` to say which half changed; a subscriber
            # wants the file, not the storage detail.
            for suffix in (f"{FILE_SEPARATOR}meta", f"{FILE_SEPARATOR}data"):
                name = name.removesuffix(suffix)
            # The payload is the new byte length, or "null" for a deletion -- not the content.
            size = None if not data or data == "null" else json.loads(data)
            await self.on_file_change(owner, name, size)
            return

        # Object changes arrive on the objects connection and keep their prefix, unlike states.
        if channel.startswith(OBJECTS_PREFIX):
            obj_id = channel[len(OBJECTS_PREFIX) :]
            obj = None if not data or data == "null" else json.loads(data)
            # Keep the cached default ACL current: a change made in admin must reach new objects
            # without a restart, exactly as the JS client keeps it in step.
            if obj_id == "system.config":
                acl = ((obj or {}).get("common") or {}).get("defaultNewAcl")
                if acl:
                    self._default_new_acl = acl
            # A membership or a group's rights changed: what was resolved for a user is stale.
            self._invalidate_user_context(obj_id)
            await self.on_object_change(obj_id, obj)
            return

        # Normalise the channel before deciding what it is. The two servers disagree about the
        # "io." prefix, and in opposite directions:
        #
        #   built-in server   states -> "pyexample.0.temp"     messagebox -> "io.messagebox.…"
        #   real Redis        states -> "io.pyexample.0.temp"  messagebox -> "messagebox.…"
        #
        # Stripping a leading "io." first and only then looking at the prefix covers both. Checking
        # for "messagebox." on the raw channel silently misses every message on the built-in server
        # and routes it into the state branch instead.
        if channel.startswith(STATES_PREFIX):
            channel = channel[len(STATES_PREFIX) :]

        # Someone else's log line. Like the messagebox, this has to be tested after the "io."
        # prefix has been stripped, because the two servers disagree about carrying it.
        if channel.startswith(LOG_PREFIX):
            with contextlib.suppress(json.JSONDecodeError):
                await self.on_log(json.loads(data))
            return

        # Messagebox
        if channel.startswith(MESSAGE_PREFIX):
            payload = json.loads(data)
            await self.on_message(
                Message(
                    command=payload.get("command", ""),
                    message=payload.get("message"),
                    from_=payload.get("from", ""),
                    callback=payload.get("callback"),
                    _id=payload.get("_id", 0),
                )
            )
            return

        # Whatever is left is a state id: the prefix was already removed above.
        state_id = channel

        # Controller stop signal. -1 means "terminate yourself"; any other value
        # is the PID of the process the controller believes it is supervising.
        # When that is not us, another supervisor took over (the instance was
        # started twice) and the stale process -- us -- must go, exactly like
        # adapter-core behaves. Only our own PID means "keep running".
        if state_id == f"{self.instance_id}.sigKill":
            if data and data != "null":
                with contextlib.suppress(Exception):
                    val = int(json.loads(data).get("val", 0))
                    if val == -1:
                        self.log.info("sigKill received -- shutting down")
                        self._stopping.set()
                    elif val not in (os.getpid(), os.getppid()):
                        # The parent counts as us. On Windows a virtual environment built by `uv`
                        # has a trampoline as its `python.exe`: it starts the real interpreter as
                        # a child and waits. The controller spawns the trampoline, so the PID it
                        # supervises -- and writes here -- is our parent's, never ours. Comparing
                        # against our own PID alone shuts down a perfectly healthy adapter.
                        self.log.warn(
                            f"sigKill carries PID {val}, ours is {os.getpid()} "
                            f"and our parent is {os.getppid()} -- "
                            "another process supervises this instance now, shutting down"
                        )
                        self._stopping.set()
            return

        # Somebody's log flag. Consumed rather than passed on, as adapter-core consumes it: it is
        # bookkeeping for this adapter, and a handler that saw it could only be confused by a state
        # it never subscribed to -- the pattern behind it is one of ours.
        if state_id.startswith(_INSTANCE_PREFIX) and state_id.endswith(_LOGGING_SUFFIX):
            self._note_log_target(state_id, data)
            return

        # Expiry: the built-in server publishes "null" on the state channel
        # itself. Real Redis instead reports through __keyevent@<db>__:expired,
        # which would need a separate subscription.
        if not data or data == "null":
            await self.on_state_change(state_id, None)
            return

        await self.on_state_change(state_id, State.from_wire(json.loads(data)))

    # -- Heartbeat --------------------------------------------------------

    async def _set_alive(self, alive: bool) -> None:
        """Report ``system.adapter.<ns>.alive`` -- what admin shows as a running instance.

        Refreshed by the heartbeat while the adapter runs, and written ``False`` on shutdown.
        """
        # Only the "true" carries an expiry, exactly as adapter-core does it: an explicit false
        # written on shutdown has to stay, while a true has to lapse if nothing refreshes it.
        await self.set_foreign_state(
            f"{self.instance_id}.alive",
            alive,
            ack=True,
            expire=_STATUS_EXPIRE_SECONDS if alive else None,
        )

    async def _set_connected(self, connected: bool) -> None:
        """Report the database link, the state admin shows next to an instance.

        adapter-core writes this in the same status report as ``alive``; without it an instance
        looks half-started in admin -- running, but never connected.
        """
        self.connected = connected
        await self.set_foreign_state(
            f"{self.instance_id}.connected",
            connected,
            ack=True,
            expire=_STATUS_EXPIRE_SECONDS if connected else None,
        )

    def _supervised_task(self, coro: Any, what: str) -> asyncio.Task:
        """Start a background task whose failure is logged instead of vanishing.

        A bare :func:`asyncio.create_task` loses whatever ended the task: nothing awaits it, and
        the "Task exception was never retrieved" warning arrives only when the task is garbage
        collected -- which never happens while the adapter holds a reference to it. The adapter
        then runs on with one of its tasks silently gone. That is how a heartbeat dies without a
        single line saying so, leaving an instance that logs and works while admin shows it yellow
        because ``alive`` lapsed and nothing refreshed it.

        :param coro: the coroutine to run
        :param what: what the task does, named in the error message
        :returns: the started task
        """
        task = asyncio.create_task(coro)
        task.add_done_callback(lambda done: self._report_task_failure(done, what))

        return task

    def _report_task_failure(self, task: asyncio.Task, what: str) -> None:
        """Log what a background task ended with, unless it ended cleanly or was cancelled.

        A cancellation is how shutdown ends these tasks, so it is not a failure.

        :param task: the finished task
        :param what: what the task does, named in the error message
        """
        if task.cancelled():
            return

        error = task.exception()

        if error is None:
            return

        details = "".join(traceback.format_exception(type(error), error, error.__traceback__))
        self.log.error(f"{what} stopped unexpectedly: {error!r}\n{details}")

    async def _heartbeat(self) -> None:
        """Report the instance's status every 15 seconds -- just like a Node adapter does.

        Fifteen seconds is what the expiry on those states is dimensioned for: they lapse after 25,
        so one missed beat is survivable and a process that was killed outright stops claiming to
        be alive within half a minute.

        The wait is broken into one-second steps rather than one ``sleep(15)``, for two reasons.
        A shutdown no longer waits for the rest of the interval; and each step measures how late
        its own timer was, which is the event-loop lag reported at the end of the period.

        Runs as its own task, cancelled during shutdown. Because it shares the event loop with
        everything else, a hook that blocks the loop stops the heartbeat too -- and an adapter that
        looks dead in admin while its process is plainly running is usually exactly that. Which is
        also what makes ``eventLoopLag`` worth reporting: it names that cause instead of leaving a
        gap in the graphs.
        """
        try:
            while not self._stopping.is_set():
                lags = await self._wait_measuring_lag()
                if self._stopping.is_set():
                    break
                await self._report_status(lags)
        except asyncio.CancelledError:
            raise

    async def _wait_measuring_lag(self) -> list[float]:
        """Wait one reporting period, returning how late each second was, in milliseconds.

        The lag is what the loop owes: a timer asked to fire in one second that fires later was
        held up by something that did not yield. Clamped at zero -- a timer firing early is a clock
        artefact, not negative lag.
        """
        lags: list[float] = []

        for _ in range(_HEARTBEAT_STEPS):
            started = time.perf_counter()
            try:
                # Waiting on the stop flag rather than sleeping is what makes a shutdown
                # immediate: the flag being set -- already, or during this second -- ends the
                # wait at once, and the partial measurement is dropped rather than reported.
                await asyncio.wait_for(self._stopping.wait(), timeout=_HEARTBEAT_STEP_SECONDS)
                break
            except asyncio.TimeoutError:
                pass

            # perf_counter for the same reason the CPU mark uses it: on a coarse clock every lag
            # below one tick reads as zero, which would report a healthy loop on no evidence.
            lags.append(max(0.0, (time.perf_counter() - started - _HEARTBEAT_STEP_SECONDS) * 1000))

        return lags

    async def _report_status(self, lags: list[float]) -> None:
        """Write the states admin shows for a running instance.

        The same set adapter-core reports, and for the same reason: without them an instance has no
        history in admin -- no memory curve, no CPU, nothing to look at when a user says it became
        slow yesterday.

        Two of the states a Node adapter writes are deliberately missing. ``memHeapTotal`` and
        ``memHeapUsed`` are V8's heap, and CPython has no comparable number to put there: its
        allocator does not publish a total, and the one figure that could be measured
        (``tracemalloc``) costs several times the memory it reports. A wrong number in a graph is
        worse than an empty one, so they stay empty.

        :param lags: the per-second event-loop lag measured over the period, in milliseconds
        """
        await self._set_alive(True)
        if self.connected:
            await self._set_connected(True)

        # Read before writing: the writes below are themselves output, and counting them would
        # make the number about the reporting rather than about the adapter. adapter-core solves
        # the same problem the same way.
        received, written = self.input_count, self.output_count

        await self._status("uptime", int(time.time() - self._started))
        await self._status("cputime", round(time.process_time(), 2))

        cpu = self._cpu_percent()
        if cpu is not None:
            await self._status("cpu", cpu)

        rss = _rss_mb()
        if rss is not None:
            await self._status("memRss", rss)

        if lags:
            # Ceiling of the average, as js-controller reports it -- a sub-millisecond average
            # rounded to 0 would read as "no lag measured" rather than "no lag".
            await self._status("eventLoopLag", math.ceil(sum(lags) / len(lags)))

        await self._status("inputCount", received)
        await self._status("outputCount", written)

        self.input_count = 0
        self.output_count = 0

    async def _status(self, name: str, value: Any) -> None:
        """Write one of the instance's own status states, with the expiry they all carry.

        The expiry is the point: a status state that outlives the process it describes is worse
        than no state, because admin shows it as current.
        """
        await self.set_foreign_state(
            f"{self.instance_id}.{name}", value, ack=True, expire=_STATUS_EXPIRE_SECONDS
        )

    def _cpu_percent(self) -> float | None:
        """CPU used since the last report, as a percentage of one core.

        ``time.process_time()`` is the process's own CPU time, user plus system, across all its
        threads and excluding anything it slept through -- the same quantity ``pidusage`` reports
        to a Node adapter. Divided by the wall-clock time that passed, it is the percentage the
        state's unit already names: 100 means one core saturated, and on a multi-core machine more
        than 100 is possible and correct.

        :returns: the percentage, or ``None`` when no time has passed to divide by
        """
        now, cpu = time.perf_counter(), time.process_time()
        previous_wall, previous_cpu = self._cpu_mark
        self._cpu_mark = (now, cpu)

        elapsed = now - previous_wall
        if elapsed <= 0:
            return None

        return round(100 * (cpu - previous_cpu) / elapsed, 2)

    # -- Shutdown ---------------------------------------------------------

    def _install_signal_handlers(self) -> None:
        """Turn SIGTERM and SIGINT into an orderly stop.

        The controller stops an instance through the ``sigKill`` state, but a process is also
        stopped from a terminal or by the operating system, and those have to end the same way --
        through :meth:`on_unload`, not by dropping the process where it stands.

        Windows has neither signal in the form asyncio can install, and ``add_signal_handler``
        raises ``NotImplementedError`` there; Ctrl-C still arrives as ``KeyboardInterrupt``, which
        :meth:`run` handles.
        """
        loop = asyncio.get_running_loop()
        for name in ("SIGTERM", "SIGINT"):
            sig = getattr(signal, name, None)
            if sig is None:
                continue
            with contextlib.suppress(NotImplementedError):
                loop.add_signal_handler(sig, self._stopping.set)

    def stop(self) -> None:
        """Shut the adapter down in an orderly fashion (exit code 0).

        Returns at once -- it only sets the flag :meth:`run` is waiting on, so the shutdown itself
        happens afterwards and :meth:`on_unload` still runs. Safe to call from a hook.

        Exit code ``0`` means "finished cleanly", and for an enabled ``daemon`` instance the
        controller reads that as an accident and restarts it after 30 seconds. An adapter that
        wants to stop and *stay* stopped wants :meth:`terminate`.
        """
        self._stopping.set()

    def terminate(
        self, reason: str | None = None, exit_code: int = int(ExitCode.ADAPTER_REQUESTED_TERMINATION)
    ) -> None:
        """Ask the controller to stop this instance and **not** restart it.

        Sets the process exit code (``11`` -- "planned stop" -- by default) and starts an orderly
        shutdown, the same way ``adapter.terminate()`` does in the Node.js framework. Use it for an
        adapter that has finished its work (``once``/``schedule``) or that detected a condition
        under which it must not keep running.

        :param reason: logged as the reason for the stop
        :param exit_code: the code to exit with; ``START_IMMEDIATELY_AFTER_STOP`` (156) asks for a
            restart after 1 s instead
        """
        self.log.info(f"Terminating: {reason}" if reason else "Terminating")
        self._exit_code = int(exit_code)
        self._stopping.set()

    async def _shutdown(self) -> None:
        """Give the adapter its last rites, in an order chosen so nothing is lost.

        :meth:`on_unload` first, while everything still works; then the background tasks; then the
        final ``info.connection`` / ``alive`` / ``connected`` writes; and only then the sockets.

        Every step is wrapped: a shutdown must finish even when one of these fails, and by this
        point there is nobody left to report a failure to anyway.
        """
        self.log.info(f"Adapter {self.namespace} is shutting down")
        with contextlib.suppress(Exception):
            await self.on_unload()
        for task in (self._alive, self._pump, self._opump):
            if task:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
        with contextlib.suppress(Exception):
            await self.set_state("info.connection", False, ack=True)
        with contextlib.suppress(Exception):
            await self._set_alive(False)
        with contextlib.suppress(Exception):
            await self._set_connected(False)
        for closable in (self._sub, self._osub, self._states, self._objects, self._files):
            if closable is not None:
                with contextlib.suppress(Exception):
                    await closable.aclose()


class _Log:
    """Logger writing both to stdout and to the ``log.`` channel.

    Both are needed: the channel reaches the log transporters, while stdout
    catches everything third-party libraries print unfiltered.

    Reached as ``self.log`` from an adapter, and the only logger an adapter should use::

        self.log.info(f"Connected to {host}")
        self.log.error("The device refused the credentials")

    The class is private, its five methods are not: they are the SDK's logging API and match the
    levels ioBroker knows -- ``silly``, ``debug``, ``info``, ``warn``, ``error``. Note ``warn``,
    not ``warning``: ioBroker's spelling wins over Python's here, because the level names travel
    over the wire and are what a user filters on in admin.

    Below the configured level (from ``common.loglevel``, ``IOB_LOGLEVEL`` or ``--loglevel``)
    nothing is emitted at all, so an expensive f-string in a ``debug`` call is still evaluated by
    Python before it is discarded -- the usual caveat, unchanged here.
    """

    def __init__(self, adapter: "Adapter") -> None:
        """Attach to an adapter and set up the stdout handler.

        The handler is installed only once per namespace: a second Adapter instance in the same
        process (a test, mostly) would otherwise log every line twice.
        """
        self._adapter = adapter
        self._py = logging.getLogger(adapter.namespace)
        if not self._py.handlers:
            handler = logging.StreamHandler(sys.stdout)
            handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)-5s %(name)s %(message)s"))
            self._py.addHandler(handler)
            self._py.setLevel(logging.DEBUG)

    def _emit(self, severity: str, message: str, **kwargs: Any) -> None:
        """Write one record to stdout and to whoever asked for the log, or to neither.

        The level is checked once, here, so the two destinations never disagree about what was
        logged.

        stdout is the one that always happens: the controller captures it and re-logs it under the
        host, which is what puts a Python adapter's output in the host's log file and in front of a
        user who is watching a crash. It is also the only route left once the databases are gone.

        The other destination is every instance that asked to be sent the log -- admin while its
        log tab is open, and any log-collecting adapter. The channel is named after the *receiver*:
        each record is published once per receiver, on ``log.<their instance id>``, which is what
        ioBroker's own client does in ``pushLog``. Publishing to a channel named after the sender
        instead reaches nobody, and is why these lines used to appear in admin attributed to the
        host rather than to the instance that wrote them.

        Fire-and-forget: the publish becomes a task rather than being awaited, because logging has
        to work from synchronous code as well and must never be the thing that fails a handler. A
        failure is swallowed for the same reason -- stdout still has the line.
        """
        threshold = _LEVELS.get(self._adapter._loglevel, 20)
        if _LEVELS.get(severity, 20) < threshold:
            return

        getattr(self._py, "warning" if severity == "warn" else severity, self._py.info)(
            message, **kwargs
        )

        states = self._adapter._states
        targets = self._adapter._log_targets

        if states is None or not targets:
            return

        self._adapter._log_id += 1
        payload = json.dumps(
            {
                "_id": self._adapter._log_id,
                # The namespace, not the instance id: `hue.0`, which is what admin shows in the
                # "from" column and what ioBroker's own records carry.
                "from": self._adapter.namespace,
                "ts": now_ms(),
                "severity": severity,
                "message": message,
            }
        )

        with contextlib.suppress(Exception):
            loop = asyncio.get_running_loop()
            # A copy: a flag can change while these tasks are still queued, and iterating the live
            # set would then raise inside a log call.
            for target in list(targets):
                loop.create_task(states.publish(f"{LOG_PREFIX}{target}", payload))

    def silly(self, message: str, **kw: Any) -> None:
        """The finest level -- wire traffic and the like. Off in every normal installation."""
        self._emit("silly", message, **kw)

    def debug(self, message: str, **kw: Any) -> None:
        """Detail that helps when something is wrong and is noise when nothing is."""
        self._emit("debug", message, **kw)

    def info(self, message: str, **kw: Any) -> None:
        """Something a user would want to see: started, connected, found eleven devices.

        The default level, so keep it to events rather than to every reading -- an adapter that
        logs each measurement at info fills the log and hides the lines that matter.
        """
        self._emit("info", message, **kw)

    def warn(self, message: str, **kw: Any) -> None:
        """Something went wrong but the adapter carries on.

        ``warn``, not ``warning``: this is ioBroker's spelling and it is what the level is called
        on the wire.
        """
        self._emit("warn", message, **kw)

    def error(self, message: str, **kw: Any) -> None:
        """Something failed that the adapter could not work around.

        Pass ``exc_info=True`` inside an ``except`` block to have the traceback logged with it --
        the keyword goes straight through to Python's logging.
        """
        self._emit("error", message, **kw)


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------

def _same_value(previous: Any, current: Any) -> bool:
    """Whether two state values count as unchanged, the way the JS client compares them.

    ``isDeepStrictEqual`` in the JS client keeps ``True`` and ``1`` apart, while Python's ``==``
    considers them equal -- and a switch flipping between ``1`` and ``True`` is exactly the case
    that would otherwise silently stop moving ``lc``.
    """
    if isinstance(previous, bool) != isinstance(current, bool):
        return False
    return previous == current


def _with_instance(text: Any, instance: int) -> Any:
    """Put the instance number in for ``%INSTANCE%``, in a plain text or in every language.

    io-package.json writes names such as ``"Instance %INSTANCE% connected"``; js-controller and
    adapter-core replace the placeholder when they create the object, and so does this SDK.
    """
    if isinstance(text, str):
        return text.replace("%INSTANCE%", str(instance))
    if isinstance(text, dict):
        return {
            lang: value.replace("%INSTANCE%", str(instance)) if isinstance(value, str) else value
            for lang, value in text.items()
        }
    return text


def _merge_deep(base: dict[str, Any], patch: dict[str, Any]) -> dict[str, Any]:
    """``patch`` merged into a copy of ``base``, dictionaries key by key at every depth.

    What ``extend(true, ...)`` does for ``extendForeignObject`` in JavaScript, with one
    difference: a list is replaced whole rather than merged item by item, which would keep the
    tail of a longer old list.
    """
    merged = dict(base)
    for key, value in patch.items():
        if isinstance(value, dict) and isinstance(merged.get(key), dict):
            merged[key] = _merge_deep(merged[key], value)
        else:
            merged[key] = copy.deepcopy(value)
    return merged


def _without_stamps(obj: dict[str, Any]) -> str:
    """An object as text without the fields every write changes, to tell whether it changed.

    Compared as JSON rather than with ``==``, which takes ``True`` and ``1`` for the same value.
    """
    return json.dumps(
        {key: value for key, value in obj.items() if key not in ("from", "ts", "user")},
        sort_keys=True,
    )


def _cli() -> argparse.Namespace:
    """The two arguments the controller may pass on the command line.

    ``parse_known_args`` deliberately: an adapter is free to have arguments of its own, and this
    must not choke on them or claim ``--help``.
    """
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--instance", default=None)
    parser.add_argument("--loglevel", default=None)
    known, _ = parser.parse_known_args()
    return known


def _read_instance() -> int:
    """Instance number from ``--instance`` or ``IOB_INSTANCE``."""
    env = os.environ.get("IOB_INSTANCE")
    if env is not None:
        return int(env)
    value = _cli().instance
    return int(value) if value is not None else 0


def _read_loglevel() -> str:
    """Log level from ``--loglevel``, defaulting to ``info``.

    The lowest-priority source of the three: ``IOB_LOGLEVEL`` beats it at startup, and
    ``common.loglevel`` from the instance object overrides both once the configuration is read.
    """
    return _cli().loglevel or "info"


def _rss_mb() -> float | None:
    """Resident set size in MB: the memory this process actually holds in RAM.

    What ``memRss`` means, and what a Node adapter reports there from ``process.memoryUsage()``.
    Not the peak, and not the virtual size -- the number a user watches to see whether an adapter
    leaks.

    Each operating system has to be asked in its own way, and none of them needs a dependency for
    it. The order below is "cheapest first, and skip what cannot apply": every reader returns
    ``None`` on a platform it does not serve, and an exception in one of them falls through to the
    next rather than costing the whole report.

    psutil comes last, not first. It would answer everywhere, but it is a compiled package, and an
    adapter on a Raspberry Pi should not have to build one to have a memory graph.

    :returns: resident size in MB, or ``None`` when no reader could answer
    """
    for reader in (_rss_linux, _rss_windows, _rss_darwin, _rss_psutil):
        with contextlib.suppress(Exception):
            value = reader()
            if value is not None:
                return round(value / _MB, 2)

    return None


def _rss_linux() -> int | None:
    """Resident size from ``/proc/self/statm``, in bytes.

    The second field is the resident page count. Reading it is a memory operation rather than a
    disk one -- procfs is generated on read -- which is why this is done inline in the heartbeat
    and not moved to a thread.
    """
    if not sys.platform.startswith("linux"):
        return None

    with open("/proc/self/statm", encoding="ascii") as handle:
        resident = int(handle.read().split()[1])

    return resident * os.sysconf("SC_PAGE_SIZE")


def _rss_windows() -> int | None:
    """Resident size from ``GetProcessMemoryInfo``, in bytes.

    ``WorkingSetSize`` is Windows' name for the same thing: the part of the process that is in
    physical memory. Reached through ctypes rather than psutil, because this is the platform where
    psutil is least likely to be installed -- the previous version of this function simply returned
    ``None`` here, which is why ``memRss`` was empty in admin on every Windows installation.

    The prototypes are declared rather than left to ctypes' defaults: a HANDLE is 64 bits on a
    64-bit Windows, and the pseudo-handle for "this process" is ``-1``, which passed as a plain C
    int would arrive truncated.
    """
    if sys.platform != "win32":
        return None

    import ctypes
    from ctypes import wintypes

    class _MemoryCounters(ctypes.Structure):
        """``PROCESS_MEMORY_COUNTERS`` -- the whole struct, since the API checks its size."""

        _fields_ = [
            ("cb", wintypes.DWORD),
            ("PageFaultCount", wintypes.DWORD),
            ("PeakWorkingSetSize", ctypes.c_size_t),
            ("WorkingSetSize", ctypes.c_size_t),
            ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
            ("QuotaPagedPoolUsage", ctypes.c_size_t),
            ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
            ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
            ("PagefileUsage", ctypes.c_size_t),
            ("PeakPagefileUsage", ctypes.c_size_t),
        ]

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    psapi = ctypes.WinDLL("psapi", use_last_error=True)

    kernel32.GetCurrentProcess.restype = wintypes.HANDLE
    kernel32.GetCurrentProcess.argtypes = []
    psapi.GetProcessMemoryInfo.restype = wintypes.BOOL
    psapi.GetProcessMemoryInfo.argtypes = [
        wintypes.HANDLE,
        ctypes.POINTER(_MemoryCounters),
        wintypes.DWORD,
    ]

    counters = _MemoryCounters()
    counters.cb = ctypes.sizeof(_MemoryCounters)

    if not psapi.GetProcessMemoryInfo(
        kernel32.GetCurrentProcess(), ctypes.byref(counters), counters.cb
    ):
        return None

    return int(counters.WorkingSetSize)


def _rss_darwin() -> int | None:
    """Resident size from ``proc_pidinfo``, in bytes.

    macOS has no ``/proc``, and ``getrusage`` offers only the peak. ``libproc`` is what psutil
    itself calls, and calling it directly keeps the dependency optional here too.

    One thing to know when reading the resulting graph: macOS leaves freed pages resident until
    something else needs them, so the curve rises with use and comes down only under memory
    pressure. That is the operating system's accounting, not a leak, and not this reader rounding
    off -- measured, because the test that asserted a release had to be skipped there.
    """
    if sys.platform != "darwin":
        return None

    import ctypes

    class _TaskInfo(ctypes.Structure):
        """``struct proc_taskinfo``. Declared in full because the call checks the buffer size."""

        _fields_ = [
            ("pti_virtual_size", ctypes.c_uint64),
            ("pti_resident_size", ctypes.c_uint64),
            ("pti_total_user", ctypes.c_uint64),
            ("pti_total_system", ctypes.c_uint64),
            ("pti_threads_user", ctypes.c_uint64),
            ("pti_threads_system", ctypes.c_uint64),
            ("pti_policy", ctypes.c_int32),
            ("pti_faults", ctypes.c_int32),
            ("pti_pageins", ctypes.c_int32),
            ("pti_cow_faults", ctypes.c_int32),
            ("pti_messages_sent", ctypes.c_int32),
            ("pti_messages_received", ctypes.c_int32),
            ("pti_syscalls_mach", ctypes.c_int32),
            ("pti_syscalls_unix", ctypes.c_int32),
            ("pti_csw", ctypes.c_int32),
            ("pti_threadnum", ctypes.c_int32),
            ("pti_numrunning", ctypes.c_int32),
            ("pti_priority", ctypes.c_int32),
        ]

    libproc = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)
    libproc.proc_pidinfo.restype = ctypes.c_int
    libproc.proc_pidinfo.argtypes = [
        ctypes.c_int,
        ctypes.c_int,
        ctypes.c_uint64,
        ctypes.c_void_p,
        ctypes.c_int,
    ]

    info = _TaskInfo()
    # PROC_PIDTASKINFO. A short answer means the call failed rather than that it told us less.
    written = libproc.proc_pidinfo(
        os.getpid(), 4, 0, ctypes.byref(info), ctypes.sizeof(_TaskInfo)
    )

    if written != ctypes.sizeof(_TaskInfo):
        return None

    return int(info.pti_resident_size)


def _rss_psutil() -> int | None:
    """Resident size from psutil, in bytes -- the fallback when it happens to be installed."""
    import psutil

    return int(psutil.Process().memory_info().rss)

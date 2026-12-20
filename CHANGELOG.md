# Changelog

Notable changes to the ioBroker Python SDK. The version lives in `src/iobroker/__init__.py`.

## 0.12.0 - 2026-12-20

- Create the objects of `instanceObjects` on every start, as adapter-core does. js-controller
  creates them only when an instance is added; an update copies the new list into the instance
  object and creates nothing. So an object that a new version of an adapter declares never appeared
  in an instance created before that version. The case that showed it: ioBroker.python 0.0.10
  declares the channel `info`, and an instance updated from 0.0.9 still had `info.connection`
  without its parent.
- The merge is the one adapter-core makes: an existing object keeps its name and its `native`, every
  other attribute comes from io-package.json, and a new state gets `common.def` as its value. An
  object the merge would not change is not written again, so a start does not report object changes
  that did not happen. An invalid entry is named in the log and costs only itself.

## 0.11.0 - 2026-09-20

- `cryptography` is a dependency of the SDK itself; the optional `crypto` extra is gone. Decryption
  is not something an adapter opts into: ioBroker stores every password field encrypted, so an
  adapter that could not decrypt its own configuration started up with `$/aes-192-cbc:...` where its
  password should be and failed later at the device, far from the cause. A documented extra did not
  prevent that -- it only moved the mistake to whoever wrote the adapter. The extra existed because
  the package is compiled, which used to matter on small boards; wheels now cover every platform
  ioBroker runs on, armv7l included. `psutil` stays optional for the opposite reason: it is only the
  last fallback behind native readers for Linux, Windows and macOS, so nothing breaks without it.
- `common.encryptedNative` is decrypted one attribute at a time. A single unreadable value -- written
  under a different secret, or corrupted -- used to leave every other password encrypted as well;
  now it costs only itself and is named in the log, the way js-controller reports it.

## 0.10.0 - 2026-09-17

- Check user permissions. Every command that reads or writes takes an optional `user`, and with one
  named the SDK resolves that user's groups and checks the operation against the object's, state's
  or file's ACL before touching anything -- the obligation `doc/PYTHON.md` describes for an SDK that
  talks to the databases directly. Without a `user` nothing changes: the adapter acts as itself and
  is unrestricted, exactly as a Node.js adapter is. The rules mirror `adapter-core` and the JS
  objects client, quirks included, so that the same request is answered the same way in both
  languages. A refused operation raises `PermissionDenied`.
- Three places where this SDK is deliberately stricter than the JS stack, because each of them is
  an open gap there rather than a decision: a subscription is refused when the user may not read
  what it would deliver (`SubscriptionManager` carries a `// Todo check rights for options` where
  that check belongs), `send_to` tests the `other.sendto` right that `commandsPermissions` assigns
  to it, and a directory listing leaves out the files the user may not read instead of naming them.
- Report a background task that ends unexpectedly. The heartbeat and both subscription pumps log
  the exception that ended them; before, nothing awaited those tasks and the adapter kept running
  with one of them silently gone -- an instance that logs and works while admin shows it yellow,
  because `alive` lapsed and nothing refreshed it.
- Accept the parent process in `sigKill`. On Windows a virtual environment built by `uv` has a
  trampoline as its `python.exe`, which starts the real interpreter as a child; the PID the
  controller supervises is therefore the parent's, and comparing only against our own shut a
  perfectly healthy adapter down.
- The API reference is regenerated for this version.

## 0.9.0 - 2026-09-08

- Reach a database behind Redis Sentinel: the controller hands over the sentinel list instead of an
  address, and the SDK asks the sentinels for the master, so a failover is survived. Needs
  js-controller 8.0, which is the version that passes the sentinels on.
- The API reference regenerated for the new connection options.

## 0.8.0 - 2026-09-06

- Send each log record to the instances that asked for it. The channel is named after the receiver,
  which is what makes admin attribute a line to the instance instead of to the host.
- Report `cpu`, `cputime`, `memRss`, `eventLoopLag`, `inputCount` and `outputCount` -- the states
  admin graphs for a running instance.
- Measure the CPU interval with a clock that has resolution. On Windows before Python 3.13 a
  startup that finished inside one tick divided by zero elapsed time and reported no CPU at all.
- An API reference generated from the docstrings, in `docs/API.md`.

## 0.7.0 - 2026-09-05

- `unsubscribe_states`, `unsubscribe_objects` and their foreign forms.
- Subscribing and unsubscribing for files and for the log.
- A docstring on everything public, and on the parts that surprise.

## 0.6.0 - 2026-09-05

- Report `system.adapter.<ns>.connected`, and let the status states expire, so a process that was
  killed outright stops claiming to be alive.
- Read every object in one call, which is what a script engine needs for its cache.
- Stamp new objects with the installation's default ACL, exactly as the JS objects client does.
- Honour the controller's exit-code contract.
- Shut down when `sigKill` carries a foreign PID.
- `lc` moves only when the value actually changed, so a sensor polled every 30 seconds no longer
  looks like it changes every 30 seconds.
- Fixed the crashing synchronous pipeline command packer, the `smembers` calls the built-in servers
  do not answer, and the Redis probe that used a bare redis-py client instead of the SDK's own.
- An integration suite over real Redis and the built-in servers, including conformance against the
  JavaScript client.

## 0.5.0 - 2026-08-29

- Withhold another adapter's `protectedNative` when an object is read.

## 0.4.0 - 2026-08-29

- The file store: reading, writing, deleting and listing an adapter's files.

## 0.3.0 - 2026-08-29

- Object subscriptions, and the object operations that were still missing.

## 0.2.0 - 2026-08-29

- Decrypt the configuration values an adapter stores encrypted.

## 0.1.3 - 2026-08-28

- Fixed the messagebox never reaching the adapter.

## 0.1.2 - 2026-08-28

- The repository content is English throughout.

## 0.1.1 - 2026-08-28

- First release: the adapter base class, speaking the Redis wire protocol of the states and objects
  databases directly. The version number lives in one place.

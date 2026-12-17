"""The Millstream SDK for Python: write an action as one function from an input item to its output.

    import millstream

    def price(ctx, listing):
        ctx.metric("surface_m2", listing["surfaceM2"])
        return {"id": listing["id"], "perM2": listing["priceEur"] / listing["surfaceM2"]}

    if __name__ == "__main__":
        millstream.map(price)

This file is the whole SDK: Python 3.9 or later, standard library only. Keep it beside the action that imports it, and
replace it to upgrade. It speaks the action protocol, JSON objects, one per line, on stdin and stdout:
https://github.com/monolithiclab/millstream/blob/main/docs/reference/action-protocol.md

An exception the function raises ends the item with an error and sends it to the step's dead letters; raise Retryable
to have it retried instead. While an action runs, print() and everything else written to stdout go to stderr, the
action's log: stdout belongs to the protocol. Start child processes from the function, not while the module loads:
their output would reach the protocol's stdout before map() takes it.
"""

import copy
import json
import logging
import math
import os
import stat
import sys
import threading
from dataclasses import dataclass

__all__ = ["Abstain", "Context", "Item", "Retryable", "map", "map_keyed"]

PROTOCOL_VERSION = 1

# The longest line the protocol allows, newline excluded.
_MAX_LINE = 8 << 20


class Retryable(Exception):
    """Raise it to have the engine retry the item with backoff instead of sending it to the dead letters."""


class Abstain(Exception):
    """What Context.abstain raises."""


class _ProtocolError(Exception):
    """The engine broke the protocol: the action stops."""


@dataclass(frozen=True)
class Item:
    """The item being processed."""

    id: str
    key: str
    attempt: int
    # Stable across retries of the delivery and new on replay: pass it to external systems that deduplicate requests.
    idempotency_key: str
    # Set when the action runs as a step's fallback on an item its primary action covered, for comparison: its outputs
    # are stored, never published.
    audit: bool


class Context:
    """What an action's function sees for one item."""

    def __init__(self, hello, message, send, logger, workdir):
        # Copies, so that what one item changes the next does not see.
        self.config = _dict(hello.get("config"))  # the step's config, interpolated by the engine for the run
        self.vars = _dict(hello.get("vars"))  # the run's variables
        self.logger = logger  # a logging.Logger writing JSON lines to stderr
        self.item = Item(
            id=message.get("id") or "",
            key=message.get("key") or "",
            attempt=message.get("attempt") or 0,
            idempotency_key=message.get("idempotencyKey") or "",
            audit=message.get("audit") is True,
        )
        self._delivery = message.get("delivery")
        self._inputs = message.get("artifacts") or []
        self._send = send
        self._workdir = workdir
        self._artifacts = []
        self._answered = False

    def metric(self, name, value, labels=None):
        """Record a metric for the item; name is snake_case, labels a dict of strings.

        One recorded from a thread after the item was answered is dropped: the engine would take it for the next item's.
        """
        labels = labels or {}
        if not isinstance(name, str) or not isinstance(labels, dict):
            raise TypeError("metric %r: want a string name and a dict of labels" % (name,))
        if not all(isinstance(s, str) for label in labels.items() for s in label):
            raise TypeError("metric %s: label names and values must be strings, got %r" % (name, labels))
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
            raise ValueError("metric %s: %r is not a finite number" % (name, value))
        message = {"type": "metric", "delivery": self._delivery, "name": name, "value": value}
        if labels:
            message["labels"] = labels
        if not self._send(_encode(message), unless=self):
            self.logger.warning("metric %s dropped: its item was already answered", name)

    def artifact(self, name, path):
        """Attach the file at path to the item's output, or to every output with map_keyed, as an artifact called name.

        path is relative to MILLSTREAM_WORKDIR, or absolute and inside it, and must be a regular file there. Names are
        file names, distinct within an item.
        """
        if (
            not isinstance(name, str)
            or name in ("", ".", "..")
            or any(c in name for c in "/\\\0")
            or len(os.fsencode(name)) > 255
        ):
            raise ValueError("artifact name %r: want a file name of at most 255 bytes without a path separator" % (name,))
        if any(a["name"] == name for a in self._artifacts):
            raise ValueError("artifact %s is already attached" % name)
        if not self._workdir:
            raise ValueError("artifact %s: MILLSTREAM_WORKDIR is not set" % name)
        full = os.path.normpath(os.path.join(self._workdir, path))
        rel = os.path.relpath(full, self._workdir)
        if os.path.isabs(path) and _outside(rel):
            # The same directory under another name: macOS resolves /var to /private/var. The file itself is not
            # resolved, so a link is still refused below.
            parent, base = os.path.split(full)
            rel = os.path.relpath(os.path.join(os.path.realpath(parent), base), os.path.realpath(self._workdir))
        if _outside(rel):
            raise ValueError("artifact %s: %s is not inside MILLSTREAM_WORKDIR" % (name, path))
        if not stat.S_ISREG(os.lstat(full).st_mode):
            raise ValueError("artifact %s: %s is not a regular file" % (name, path))
        self._artifacts.append({"name": name, "path": rel})

    def input_artifact(self, name):
        """Return the absolute path of the input item's artifact called name; KeyError when it has none."""
        for a in self._inputs:
            if a["name"] == name:
                return os.path.join(self._workdir, a["path"])
        raise KeyError("the item has no artifact %s" % name)

    def abstain(self, reason):
        """Decline the item, saying why: it raises, so nothing after it runs and no output is emitted.

        The engine hands the item to the step's fallback action; on a step without one, to the dead letters.
        """
        raise Abstain(reason)


def map(fn):  # noqa: A001 -- called as millstream.map, as in the Go SDK
    """Run an action whose fn(ctx, payload) returns the item's output, or None for no output.

    It returns when the engine shuts the action down, and exits with status 1 when the protocol is broken.
    """
    _run(_one(fn))


def map_keyed(fn):
    """Run an action whose fn(ctx, payload) returns any number of (key, output) pairs: a list, a dict, or a generator.

    Several outputs must each carry their own key. Nothing is emitted before the last pair is read.
    """
    _run(_keyed(fn))


def _one(fn):
    def handler(ctx, payload):
        out = fn(ctx, payload)
        return [] if out is None else [("", out)]

    return handler


def _keyed(fn):
    def handler(ctx, payload):
        outs = fn(ctx, payload) or ()
        outs = [(key, value) for key, value in (outs.items() if isinstance(outs, dict) else outs)]
        seen = set()
        for i, (key, _) in enumerate(outs):
            if not isinstance(key, str):
                raise TypeError("output %d: its key is a %s, not a string" % (i, type(key).__name__))
            if len(outs) > 1 and not key:
                raise ValueError("output %d of %d has no key: several outputs must each have one" % (i, len(outs)))
            if key in seen:
                raise ValueError("two outputs share the key %r: the keys of an item's outputs must be distinct" % key)
            seen.add(key)
        return outs

    return handler


def _run(handler):
    # The protocol takes stdin and stdout for itself: what the action prints, and what a child process writes, goes to
    # stderr, and a child reading stdin finds it empty instead of taking the engine's next item.
    stdin, stdout = os.fdopen(os.dup(0), "rb"), os.fdopen(os.dup(1), "wb")
    null = os.open(os.devnull, os.O_RDONLY)
    os.dup2(null, 0)
    os.close(null)
    os.dup2(2, 1)
    sys.stdout.flush()  # only now: what was printed while the action loaded goes to stderr too
    if hasattr(sys.stdout, "reconfigure"):  # what is printed reaches the log with its item, whatever its characters
        sys.stdout.reconfigure(line_buffering=True, errors="backslashreplace")
    if hasattr(sys, "set_int_max_str_digits"):
        sys.set_int_max_str_digits(0)  # a payload may hold an integer of any length
    code = _serve(stdin, stdout, sys.stderr, os.environ.get("MILLSTREAM_WORKDIR", ""), handler)
    if code:
        sys.exit(code)


def _serve(stdin, stdout, stderr, workdir, handler):
    """Run the protocol over the given binary streams and return the exit status."""
    logger = logging.Logger("millstream", logging.INFO)
    log = logging.StreamHandler(stderr)
    log.setFormatter(_JSONFormatter())
    logger.addHandler(log)

    lock = threading.Lock()  # an action may record metrics from its own threads

    def send(line, unless=None):
        """Write a line, unless the item of the given context was answered; say whether it was written."""
        with lock:
            if unless is not None and unless._answered:
                return False
            stdout.write(line + b"\n")
            stdout.flush()
            return True

    def answer(ctx, lines):
        with lock:
            ctx._answered = True
            stdout.write(b"".join(line + b"\n" for line in lines))
            stdout.flush()

    try:
        _loop(stdin, send, answer, logger, workdir, handler)
    except (_ProtocolError, OSError) as err:
        logger.error("action stopped: %s", err)
        return 1
    return 0


def _loop(stdin, send, answer, logger, workdir, handler):
    hello = _read(stdin)
    if hello is None or hello.get("type") != "hello":
        raise _ProtocolError("want hello first, got %r" % (hello and hello.get("type")))
    if hello.get("protocol") != PROTOCOL_VERSION:
        raise _ProtocolError(
            "protocol %r is not supported, this SDK speaks %d" % (hello.get("protocol"), PROTOCOL_VERSION)
        )
    send(_encode({"type": "ready"}))
    while True:
        message = _read(stdin)
        if message is None or message.get("type") == "shutdown":
            return
        if message.get("type") != "item":
            raise _ProtocolError("unexpected message %r" % message.get("type"))
        ctx = Context(hello, message, send, logger, workdir)
        answer(ctx, _answer(ctx, message, handler))


def _answer(ctx, message, handler):
    """Run the handler on one item and return the lines that answer it."""
    delivery = message.get("delivery")
    try:
        lines = []
        for key, value in handler(ctx, message.get("payload")):
            emit = {"type": "emit", "delivery": delivery, "payload": value}
            if key:
                emit["key"] = key
            if ctx._artifacts:
                emit["artifacts"] = ctx._artifacts
            lines.append(_encode(emit))
        return lines + [_encode({"type": "done", "delivery": delivery})]
    except Abstain as err:
        return [_encode({"type": "abstain", "delivery": delivery, "reason": _text(err)})]
    except KeyboardInterrupt:
        raise
    except BaseException as err:  # sys.exit and a cancelled asyncio task too: the item is answered, the process stays up
        retryable = isinstance(err, Retryable)
        if not retryable:
            ctx.logger.error("the action failed", exc_info=True)
        return [_encode({"type": "error", "delivery": delivery, "message": _text(err), "retryable": retryable})]


def _read(stdin):
    """Read one message: a dict, or None at the end of the input."""
    line = stdin.readline(_MAX_LINE + 2)
    if not line:
        return None
    if len(line.rstrip(b"\n")) > _MAX_LINE:
        raise _ProtocolError("line longer than %d bytes" % _MAX_LINE)
    try:
        message = json.loads(line)
    except (ValueError, RecursionError) as err:
        raise _ProtocolError("malformed line: %s" % err) from err
    if not isinstance(message, dict):
        raise _ProtocolError("malformed line: not a JSON object")
    return message


def _encode(message):
    """Encode one message as a line. A ValueError or TypeError says why a value has no place in one."""
    line = json.dumps(message, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
    if len(line) > _MAX_LINE:
        raise ValueError(
            "a message of %d bytes: a protocol line holds at most %d; write large data as an artifact under "
            "MILLSTREAM_WORKDIR" % (len(line), _MAX_LINE)
        )
    return line


def _text(err):
    """An exception as a message: KeyError("id") says only 'id' and some say nothing, so the type goes with them."""
    try:
        text = str(err)
    except Exception:
        text = ""
    if not isinstance(err, (Abstain, Retryable)):
        text = "%s: %s" % (type(err).__name__, text) if text else type(err).__name__
    # A surrogate has no UTF-8, and a message as long as a line would not fit in one.
    return text.encode("utf-8", "replace").decode("utf-8")[:4096]


def _dict(value):
    return copy.deepcopy(value) if isinstance(value, dict) else {}


def _outside(rel):
    return rel == os.pardir or rel.startswith(os.pardir + os.sep)


class _JSONFormatter(logging.Formatter):
    """One JSON object per line: the node re-emits each with the run, step, item and attempt."""

    def format(self, record):
        fields = {"level": record.levelname, "msg": record.getMessage()}
        if record.exc_info:
            fields["traceback"] = self.formatException(record.exc_info)
        return json.dumps(fields)

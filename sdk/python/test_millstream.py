"""Tests of the Python SDK: make test-sdk-python, or python3 -m unittest here."""

import io
import json
import os
import subprocess
import sys
import tempfile
import textwrap
import unittest

import millstream

HELLO = {"type": "hello", "protocol": 1, "config": {"greeting": "Hello"}, "vars": {"city": "Lyon"}}


def item(payload=None, **fields):
    return {"type": "item", "delivery": "dl_1", "id": "it_1", "payload": payload, "attempt": 1, **fields}


def lines(*messages):
    return b"".join(m if isinstance(m, bytes) else json.dumps(m).encode() + b"\n" for m in messages)


def serve(handler, *messages, workdir=""):
    """Run the protocol over messages and return the exit status, the messages written and the log."""
    out, err = io.BytesIO(), io.StringIO()
    code = millstream._serve(io.BytesIO(lines(*messages)), out, err, workdir, handler)
    return code, [json.loads(line) for line in out.getvalue().splitlines()], err.getvalue()


def one(fn, payload=None, workdir="", **fields):
    """The answer to one item by a millstream.map action."""
    code, out, _ = serve(millstream._one(fn), HELLO, item(payload, **fields), workdir=workdir)
    assert code == 0 and out[0] == {"type": "ready"}, (code, out)
    return out[1:]


def keyed(fn):
    """The answer to one item by a millstream.map_keyed action."""
    return serve(millstream._keyed(fn), HELLO, item())[1][1:]


DONE = {"type": "done", "delivery": "dl_1"}


def emit(payload, **fields):
    return {"type": "emit", "delivery": "dl_1", "payload": payload, **fields}


class Outputs(unittest.TestCase):
    def test_map(self):
        self.assertEqual(one(lambda ctx, p: {"n": p["n"] + 1}, {"n": 1}), [emit({"n": 2}), DONE])
        self.assertEqual(one(lambda ctx, p: None), [DONE])
        for falsy in (0, "", [], {}, False):  # an output, unlike None
            self.assertEqual(one(lambda ctx, p, v=falsy: v), [emit(falsy), DONE])

    def test_map_keyed(self):
        want = [emit(1, key="a"), emit(2, key="b"), DONE]
        self.assertEqual(keyed(lambda ctx, p: [("a", 1), ("b", 2)]), want)
        self.assertEqual(keyed(lambda ctx, p: iter({"a": 1, "b": 2}.items())), want)
        self.assertEqual(keyed(lambda ctx, p: {"a": 1, "b": 2}), want)
        self.assertEqual(keyed(lambda ctx, p: [("", 1)]), [emit(1), DONE])
        self.assertEqual(keyed(lambda ctx, p: None), [DONE])

    def test_map_keyed_refuses(self):
        for outs, want in (
            ([("a", 1), ("", 2)], "output 1 of 2 has no key"),
            ([("a", 1), ("a", 2)], "share the key 'a'"),
            ([(1, 1)], "its key is a int, not a string"),
        ):
            (answer,) = keyed(lambda ctx, p, outs=outs: outs)
            self.assertEqual((answer["type"], answer["retryable"]), ("error", False))
            self.assertIn(want, answer["message"])

    def test_generator_failing_half_way(self):
        def fn(ctx, payload):
            yield "a", 1
            raise millstream.Retryable("page 2 timed out")

        self.assertEqual(
            keyed(fn), [{"type": "error", "delivery": "dl_1", "message": "page 2 timed out", "retryable": True}]
        )

    def test_unencodable_output(self):
        for value, want in (
            (float("nan"), "ValueError"),
            ({"x": float("inf")}, "ValueError"),
            (object(), "TypeError"),
            ("\ud800", "UnicodeEncodeError"),
            ("x" * (8 << 20), "a protocol line holds at most 8388608"),
        ):
            (answer,) = one(lambda ctx, p, v=value: v)
            self.assertEqual((answer["type"], answer["retryable"]), ("error", False))
            self.assertIn(want, answer["message"])

    def test_non_ascii(self):
        self.assertEqual(one(lambda ctx, p: p, {"ville": "Orléans \u2028 🏠"})[0], emit({"ville": "Orléans \u2028 🏠"}))


class Failures(unittest.TestCase):
    def test_exceptions(self):
        def fails(err):
            def fn(ctx, payload):
                raise err

            (answer,) = one(fn)
            return answer["message"], answer["retryable"]

        self.assertEqual(fails(millstream.Retryable("503")), ("503", True))
        self.assertEqual(fails(KeyError("id")), ("KeyError: 'id'", False))
        self.assertEqual(fails(ValueError()), ("ValueError", False))
        self.assertEqual(fails(ValueError("\ud800")), ("ValueError: ?", False))
        self.assertEqual(fails(SystemExit(2)), ("SystemExit: 2", False))

        class Unprintable(Exception):
            def __str__(self):
                raise RuntimeError

        self.assertEqual(fails(Unprintable()), ("Unprintable", False))

    def test_traceback_is_logged_and_the_next_item_runs(self):
        def fn(ctx, payload):
            return 1 / payload

        code, out, log = serve(millstream._one(fn), HELLO, item(0), item(2))
        self.assertEqual((code, out[1]["type"], out[2:]), (0, "error", [emit(0.5), DONE]))
        (line,) = log.splitlines()
        self.assertIn("ZeroDivisionError", json.loads(line)["traceback"])

    def test_abstain(self):
        def fn(ctx, payload):
            ctx.abstain("no surface")

        self.assertEqual(one(fn), [{"type": "abstain", "delivery": "dl_1", "reason": "no surface"}])


class ContextValues(unittest.TestCase):
    def test_item_config_and_vars(self):
        seen = []
        fields = {"key": "k", "attempt": 3, "idempotencyKey": "7e2b", "audit": True, "unknown": 1}
        one(lambda ctx, p: seen.append((ctx.config, ctx.vars, ctx.item)), **fields)
        want = millstream.Item(id="it_1", key="k", attempt=3, idempotency_key="7e2b", audit=True)
        self.assertEqual(seen, [({"greeting": "Hello"}, {"city": "Lyon"}, want)])

    def test_null_config(self):
        _, out, _ = serve(millstream._one(lambda ctx, p: ctx.config), {**HELLO, "config": None}, item())
        self.assertEqual(out[1:], [emit({}), DONE])

    def test_items_share_nothing(self):
        def fn(ctx, payload):
            return ctx.config.pop("greeting", None)

        _, out, _ = serve(millstream._one(fn), HELLO, item(), item())
        self.assertEqual(out[1:], [emit("Hello"), DONE] * 2)

    def test_late_metric(self):
        """A metric recorded once its item was answered is dropped: it would fail the next item's delivery."""
        seen = []

        def fn(ctx, payload):
            seen.append(ctx)
            seen[0].metric("pages", payload)

        _, out, log = serve(millstream._one(fn), HELLO, item(1), item(2))
        self.assertEqual([m["type"] for m in out], ["ready", "metric", "done", "done"])
        self.assertIn("metric pages dropped", log)

    def test_metric(self):
        def fn(ctx, payload):
            ctx.metric("pages", 12, {"source": "portal"})
            ctx.metric("ratio", 0.5)

        metric = {"type": "metric", "delivery": "dl_1"}
        self.assertEqual(
            one(fn),
            [
                {**metric, "name": "pages", "value": 12, "labels": {"source": "portal"}},
                {**metric, "name": "ratio", "value": 0.5},
                DONE,
            ],
        )
        for value in (float("nan"), float("inf"), True, "12", None):
            (answer,) = one(lambda ctx, p, v=value: ctx.metric("pages", v))
            self.assertIn("is not a finite number", answer["message"])
        for name, labels in ((5, None), ("pages", {"page": 3}), ("pages", {1: "a"}), ("pages", ["a"])):
            (answer,) = one(lambda ctx, p, n=name, q=labels: ctx.metric(n, 1, q))
            self.assertIn("TypeError", answer["message"])


class Artifacts(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = tmp.name
        os.mkdir(os.path.join(self.dir, "out"))
        with open(os.path.join(self.dir, "out", "a.txt"), "w") as f:
            f.write("a")
        os.symlink(os.path.join(self.dir, "out", "a.txt"), os.path.join(self.dir, "link"))

    def test_attached_to_every_output(self):
        def fn(ctx, payload):
            ctx.artifact("a.txt", "out/a.txt")
            ctx.artifact("b.txt", os.path.join(self.dir, "out", "a.txt"))
            return 1

        want = [{"name": "a.txt", "path": "out/a.txt"}, {"name": "b.txt", "path": "out/a.txt"}]
        self.assertEqual(one(fn, workdir=self.dir), [emit(1, artifacts=want), DONE])

    def test_workdir_under_another_name(self):
        alias = self.dir + "-alias"
        os.symlink(self.dir, alias)
        self.addCleanup(os.unlink, alias)
        path = os.path.join(os.path.realpath(self.dir), "out", "a.txt")
        answer = one(lambda ctx, p: ctx.artifact("a", path), workdir=alias)
        self.assertEqual(answer, [DONE])
        link = os.path.join(os.path.realpath(self.dir), "link")
        answer = one(lambda ctx, p: ctx.artifact("a", link), workdir=alias)
        self.assertIn("is not a regular file", answer[0]["message"])

    def test_refused(self):
        for name, path, workdir, want in (
            ("", "out/a.txt", self.dir, "want a file name"),
            ("..", "out/a.txt", self.dir, "want a file name"),
            ("a/b", "out/a.txt", self.dir, "want a file name"),
            ("é" * 128, "out/a.txt", self.dir, "want a file name"),
            ("a", "../a.txt", self.dir, "is not inside"),
            ("a", "/etc/hosts", self.dir, "is not inside"),
            ("a", "out", self.dir, "is not a regular file"),
            ("a", "link", self.dir, "is not a regular file"),
            ("a", "missing", self.dir, "FileNotFoundError"),
            ("a", "out/a.txt", "", "MILLSTREAM_WORKDIR is not set"),
        ):
            (answer,) = one(lambda ctx, p, n=name, q=path: ctx.artifact(n, q), workdir=workdir)
            self.assertIn(want, answer["message"])

        def twice(ctx, payload):
            ctx.artifact("a", "out/a.txt")
            ctx.artifact("a", "out/a.txt")

        self.assertIn("already attached", one(twice, workdir=self.dir)[0]["message"])

    def test_input(self):
        inputs = [{"name": "page.html", "path": "in/page.html"}]
        answer = one(lambda ctx, p: ctx.input_artifact("page.html"), workdir="/w", artifacts=inputs)
        self.assertEqual(answer, [emit("/w/in/page.html"), DONE])
        self.assertIn("has no artifact x", one(lambda ctx, p: ctx.input_artifact("x"))[0]["message"])


class Lifecycle(unittest.TestCase):
    def test_ends(self):
        echo = millstream._one(lambda ctx, p: p)
        for messages, want_code, want_log in (
            ((HELLO, {"type": "shutdown"}, item()), 0, ""),
            ((HELLO,), 0, ""),
            ((), 1, "want hello first"),
            ((item(),), 1, "want hello first"),
            (({**HELLO, "protocol": 2},), 1, "protocol 2 is not supported"),
            ((HELLO, b"not json\n"), 1, "malformed line"),
            ((HELLO, b"[1]\n"), 1, "not a JSON object"),
            ((HELLO, {"type": "pause"}), 1, "unexpected message 'pause'"),
            ((HELLO, b'"' + b"x" * (8 << 20) + b'"\n'), 1, "line longer than"),
        ):
            with self.subTest(want_log, messages=len(messages)):
                code, out, log = serve(echo, *messages)
                self.assertEqual((code, len(out)), (want_code, 1 if messages[:1] == (HELLO,) else 0))
                self.assertIn(want_log, log)

    def test_process(self):
        """Over the real stdio, in a locale that is not UTF-8: neither print, nor a child's output, nor a child reading
        stdin reaches the protocol's streams."""
        script = textwrap.dedent("""
            import subprocess
            import millstream

            print("loading")

            def fn(ctx, payload):
                print("printed", payload, "\\ud800")
                subprocess.run(["sh", "-c", "echo child; cat"], check=True)
                return payload

            millstream.map(fn)
        """)
        done = subprocess.run(
            [sys.executable, "-c", script],
            input=lines(HELLO, item("é"), item("b"), {"type": "shutdown"}),
            capture_output=True,
            cwd=os.path.dirname(os.path.abspath(__file__)),
            env={"PATH": os.environ["PATH"], "LC_ALL": "C"},
            timeout=30,
        )
        out = [json.loads(line) for line in done.stdout.splitlines()]
        self.assertEqual((done.returncode, out), (0, [{"type": "ready"}, emit("é"), DONE, emit("b"), DONE]))
        log = done.stderr.decode().splitlines()
        self.assertEqual((log.count("child"), log.count("printed b \\ud800"), log[0]), (2, 1, "loading"))


if __name__ == "__main__":
    unittest.main()

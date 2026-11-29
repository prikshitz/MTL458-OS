"""Supplement for Assignment 4. Put beside the supplied test_multichat.py.

Build: gcc -std=c17 -O2 -pthread a4.c -o multichat-server
Run both suites (including the 256 MiB test):
    python3 test_multichat_extended.py --slow
Run only these cases:
    python3 test_multichat_extended.py -k ext_
List all cases:
    python3 test_multichat_extended.py --list

The baseline covers ordinary commands, concurrency, binary I/O, backpressure,
worker recovery, and shutdown. These cases add exact boundaries, deterministic
state-model traces, and cross-feature checks. They are finite representatives,
since input streams and concurrent schedules are unbounded.
"""
import os
import random
import signal
import sys

try:
    import test_multichat as base
    from test_multichat import (
        Client, S, check, eq, get_file, join, proc_state, put, reg, say, test,
        wait_until,
    )
except ModuleNotFoundError:
    import time
    import types
    import mc as mc_module

    _tests = {}

    def test(*, slow=False):
        def decorate(fn):
            _tests[fn.__name__] = (fn, slow)
            return fn
        return decorate

    def check(condition, message="check failed"):
        if not condition:
            raise AssertionError(message)

    def eq(actual, expected):
        if actual != expected:
            raise AssertionError(f"expected {expected!r}, got {actual!r}")

    def wait_until(predicate, timeout=5.0, interval=0.02):
        end = time.time() + timeout
        while time.time() < end:
            if predicate():
                return True
            time.sleep(interval)
        return predicate()

    def proc_state(pid):
        try:
            with open(f"/proc/{pid}/stat", "rb") as f:
                fields = f.read().split()
            return fields[2].decode("ascii")
        except (FileNotFoundError, IndexError):
            return None

    _servers = []

    class S(mc_module.Server):
        def __init__(self, W=2, T=4, Q=64, O=1048576, s=0):
            super().__init__(w=W, t=T, q=Q, o=O, s=s)
            self.lines = list(self.out)
            _servers.append(self)

        def pid(self, worker):
            return self.pids[worker]

        def all_pids(self):
            return list(self.pids.values())

        def terminate(self, sig=signal.SIGINT):
            rc, rest, err = self.stop(sig=sig)
            if rc != 0:
                raise AssertionError(f"server exited with {rc}: {err}")
            return rc

        def kill_worker(self, worker):
            os.kill(self.pid(worker), signal.SIGKILL)

        def signal_worker(self, worker, sig):
            os.kill(self.pid(worker), sig)

        def path(self, room, name):
            return os.path.join(self.dir, room, name)

    class Client(mc_module.Client):
        def expect(self, *expected, timeout=5):
            replies = []
            for want in expected:
                line = self.readline(timeout)
                if line != want:
                    raise AssertionError(f"expected {want!r}, got {line!r}")
                replies.append(line)
            return replies[0] if len(replies) == 1 else replies

        def expect_closed(self, timeout=5):
            if not self.eof(timeout):
                raise AssertionError("expected connection to close")

    def reg(srv, nickname):
        c = Client(srv.port)
        c.cmd(f"NICK {nickname}")
        c.expect("OK NICK")
        return c

    def join(c, room):
        c.cmd(f"JOIN {room}")
        line = c.readline()
        if not line or not line.startswith(f"OK JOIN {room} "):
            raise AssertionError(f"expected JOIN reply, got {line!r}")
        worker = int(line.rsplit(" ", 1)[1])
        event = c.readline()
        if event is None:
            raise AssertionError("missing JOIN event")
        parts = event.split()
        if len(parts) < 3:
            raise AssertionError(f"invalid JOIN event: {event!r}")
        seq = int(parts[2])
        return worker, seq

    def say(c, room, message):
        c.cmd(f"SAY {room} {message}")
        line = c.readline()
        prefix = f"OK SAY {room} "
        if not line or not line.startswith(prefix):
            raise AssertionError(f"expected SAY reply, got {line!r}")
        seq = int(line[len(prefix):])
        event = c.readline()
        if event is None:
            raise AssertionError("missing SAY event")
        return seq

    def put(c, room, name, data):
        c.send(f"PUT {room} {name} {len(data)}\n".encode("latin-1") + data)

    def read_download(c, room, name, timeout=30):
        data = bytearray()
        other = []
        chunks = []
        while True:
            got = c.readline(timeout)
            if got is None:
                raise AssertionError("timeout in GET")
            if got.startswith("DATA "):
                _, r, f, offset, length = got.split(" ")
                if r != room or f != name:
                    raise AssertionError(f"unexpected DATA line: {got!r}")
                length = int(length)
                chunk = c.readbytes(length, timeout)
                if chunk is None:
                    raise AssertionError("timeout in DATA body")
                data.extend(chunk)
                chunks.append(length)
            elif got == f"OK GET {room} {name}":
                return got, bytes(data), other, chunks
            else:
                other.append(got)

    def get_file(c, room, name):
        c.cmd(f"GET {room} {name}")
        return read_download(c, room, name)

    def room_files(srv, room):
        directory = os.path.join(srv.dir, room)
        if not os.path.isdir(directory):
            return []
        return sorted(name for name in os.listdir(directory) if not name.startswith("."))

    def base_main():
        argv = sys.argv[1:]
        if "--list" in argv:
            for name in _tests:
                print(name)
            return 0
        slow = "--slow" in argv
        selection = None
        for i, arg in enumerate(argv):
            if arg == "-k" and i + 1 < len(argv):
                selection = argv[i + 1]
        failed = 0
        ran = 0
        for name, (fn, is_slow) in _tests.items():
            if is_slow and not slow:
                continue
            if selection and selection not in name:
                continue
            ran += 1
            print(f"... {name}")
            try:
                fn()
            except Exception as exc:
                failed += 1
                print(f"FAIL {name}: {exc}")
            finally:
                for srv in list(_servers):
                    if srv.p.poll() is None:
                        try:
                            srv.terminate()
                        except Exception:
                            srv.p.kill()
                            srv.p.wait()
                _servers.clear()
        print(f"{ran - failed}/{ran} passed")
        return 1 if failed else 0

    base = types.SimpleNamespace(
        read_download=read_download,
        room_files=room_files,
        main=base_main,
    )


def exchange(client, command, *expected):
    client.cmd(command)
    client.expect(*expected)


@test()
def ext_registration_and_error_precedence_matrix():
    """Check known commands before registration and validation before state errors."""
    srv = S(W=1)
    c = Client(srv)
    for cmd, reply in [
        ("JOIN bad-room", "ERR JOIN not_registered"),
        ("LEAVE", "ERR LEAVE not_registered"),
        ("SAY bad-room", "ERR SAY not_registered"),
        ("TELL bad-user", "ERR TELL not_registered"),
        ("GET bad-room bad/file", "ERR GET not_registered"),
        ("PUT bad-room bad/file 0", "ERR PUT not_registered"),
        ("", "ERR ? unknown"),
        ("join room", "ERR ? unknown"),
        ("QUIT extra", "ERR QUIT invalid"),
        ("NICK u", "OK NICK"),
        ("NICK !", "ERR NICK invalid"),
        ("NICK other", "ERR NICK already_registered"),
        ("JOIN  room", "ERR JOIN invalid"),
        ("LEAVE missing extra", "ERR LEAVE invalid"),
        ("SAY missing ", "ERR SAY invalid"),
        ("TELL missing ", "ERR TELL invalid"),
        ("TELL missing hi", "ERR TELL no_such_user"),
        ("GET missing bad/file", "ERR GET invalid"),
        ("PUT missing bad/file 0", "ERR PUT invalid"),
        ("PUT missing good 0", "ERR PUT not_member"),
    ]:
        exchange(c, cmd, reply)
    eq(join(c, "r"), (0, 1))
    exchange(c, "JOIN r", "ERR JOIN already_member")
    exchange(c, "GET r unseen", "ERR GET no_such_file")
    eq(say(c, "r", "still sequence two"), 2)


@test()
def ext_exact_physical_line_boundary_and_tail():
    """Count newline in the 16384-byte limit and discard commands after overflow."""
    srv = S()
    c = reg(srv, "u")
    c.send(b"X" * 16383)
    c.send(b"\nTELL u tail\n")
    c.expect("ERR ? unknown", "OK TELL", "PRIV u tail")
    c.send(b"X" * 16384 + b"\nTELL u forbidden\n")
    c.expect_closed()


@test()
def ext_message_bytes_at_limit():
    """Preserve spaces and high-bit bytes and count message bytes, not words."""
    srv = S(W=1)
    c = reg(srv, "a")
    eq(join(c, "r"), (0, 1))
    data = b"  " + b"\xff" * 15996 + b"  "
    c.send(b"SAY r " + data + b"\nSAY r " + data + b"x\n")
    c.expect("OK SAY r 2", "EVENT r 2 MSG a " + data.decode("latin-1"),
             "ERR SAY invalid")
    c.send(b"TELL a " + data + b"\nTELL a " + data + b"x\n")
    c.expect("OK TELL", "PRIV a " + data.decode("latin-1"), "ERR TELL invalid")


@test()
def ext_identifier_boundaries_and_case():
    """Names are case-sensitive and accept sixteen ASCII identifier characters."""
    srv = S(W=1)
    a = reg(srv, "A_01234567890123")
    b = reg(srv, "a_01234567890123")
    exchange(a, "NICK a_012345678901234", "ERR NICK invalid")
    exchange(a, "JOIN A_012345678901234", "ERR JOIN invalid")
    exchange(a, "JOIN this-room", "ERR JOIN invalid")
    exchange(a, "JOIN café", "ERR JOIN invalid")
    eq(join(a, "R_01234567890123"), (0, 1))
    eq(join(b, "r_01234567890123"), (0, 1))
    exchange(a, "TELL a_01234567890123 exact", "OK TELL")
    b.expect("PRIV A_01234567890123 exact")


@test()
def ext_filename_grammar_and_exact_limits():
    """A single leading dot is legal, two are illegal, and 32 bytes are legal."""
    srv = S(W=1)
    c = reg(srv, "u")
    eq(join(c, "r"), (0, 1))
    for seq, name in enumerate([".hidden", "a..b", "-_9", "f" * 32, "F" * 32], 2):
        put(c, "r", name, b"\0")
        c.expect(f"OK PUT r {name}", f"EVENT r {seq} FILE u {name} 1")
        eq(get_file(c, "r", name)[:3], (f"OK GET r {name}", b"\0", []))
    for name in ["..hidden", "x" * 33, "a/b", "a:b", "é"]:
        c.send(f"PUT r {name} 1\n".encode("latin-1") + b"!" +
               f"GET r {name}\n".encode("latin-1"))
        c.expect("ERR PUT invalid", "ERR GET invalid")
    eq(say(c, "r", "no events for rejected files"), 7)


@test()
def ext_zero_length_decimal_and_multiple_pipelined_transfers():
    """Check framing across empty files, binary data, and the next command."""
    srv = S(W=1)
    c = reg(srv, "u")
    eq(join(c, "r"), (0, 1))
    content = b"QUIT\n\x00\xff"
    c.send(b"PUT r empty 000\nGET r empty\nPUT r bytes 0007\n" +
           content + b"GET r bytes\nSAY r done\n")
    c.expect("OK PUT r empty", "EVENT r 2 FILE u empty 0", "OK GET r empty",
             "OK PUT r bytes", "EVENT r 3 FILE u bytes 7")
    line, data, other, chunks = base.read_download(c, "r", "bytes")
    eq((line, data, other), ("OK GET r bytes", content, []))
    check(sum(chunks) == 7, "incorrect DATA size")
    c.expect("OK SAY r 4", "EVENT r 4 MSG u done")


@test()
def ext_nondecimal_sizes_and_nick_reuse():
    """Bad sizes disconnect the sender and free its nickname and room membership."""
    srv = S(W=1)
    observer = reg(srv, "obs")
    eq(join(observer, "r"), (0, 1))
    for i, token in enumerate(["+1", "-1", "1.0", "1e1", "0x1", "1\t", "１"]):
        c = reg(srv, "reuse")
        eq(join(c, "r"), (0, 2 + 2 * i))
        observer.expect(f"EVENT r {2 + 2 * i} JOIN reuse")
        c.send(f"PUT r f {token}\n".encode("utf-8") + b"TELL obs forbidden\n")
        c.expect_closed()
        observer.expect(f"EVENT r {3 + 2 * i} LEAVE reuse")
    observer.nothing()


@test()
def ext_rejected_binary_bodies_resynchronize():
    """Drain exact bodies after invalid, not-member, and exists errors."""
    srv = S(W=1)
    c = reg(srv, "u")
    eq(join(c, "r"), (0, 1))
    put(c, "r", "held", b"original")
    c.expect("OK PUT r held", "EVENT r 2 FILE u held 8")
    payload = b"QUIT\nNICK ghost\n\x00\xff"
    stream = bytearray()
    for room, name in [("r", "bad/name"), ("absent", "valid"), ("r", "held")]:
        stream += f"PUT {room} {name} {len(payload)}\n".encode() + payload
    stream += b"GET r held\nTELL u intact\n"
    c.send(stream)
    c.expect("ERR PUT invalid", "ERR PUT not_member", "ERR PUT exists")
    eq(base.read_download(c, "r", "held")[:3], ("OK GET r held", b"original", []))
    c.expect("OK TELL", "PRIV u intact")


@test()
def ext_same_filename_independent_in_each_room():
    """A filename is scoped to its room even when both rooms share one worker."""
    srv = S(W=1, T=2, Q=1)
    c = reg(srv, "u")
    for room, contents in [("first", b"\0\1"), ("second", b"\xff")]:
        eq(join(c, room), (0, 1))
        put(c, room, "same", contents)
        c.expect(f"OK PUT {room} same", f"EVENT {room} 2 FILE u same {len(contents)}")
    for room, contents in [("first", b"\0\1"), ("second", b"\xff")]:
        eq(get_file(c, room, "same")[:3], (f"OK GET {room} same", contents, []))
        with open(srv.path(room, "same"), "rb") as stored:
            eq(stored.read(), contents)


@test()
def ext_many_empty_rooms_keep_owner_and_sequence():
    """Departed rooms still count toward placement and retain their event numbers."""
    srv = S(W=3, T=1, Q=1)
    c = reg(srv, "u")
    for i in range(12):
        room = f"r{i}"
        eq(join(c, room), (i % 3, 1))
        exchange(c, f"LEAVE {room}", f"OK LEAVE {room}", f"EVENT {room} 2 LEAVE u")
    eq(join(c, "extra"), (0, 1))
    for i in reversed(range(12)):
        eq(join(c, f"r{i}"), (i % 3, 3))


@test()
def ext_max_worker_thread_configuration():
    """Exercise the maximum worker, thread, queue and output-limit settings."""
    srv = S(W=16, T=32, Q=1024, O=1 << 30, s=0)
    eq(srv.lines, [f"WORKER {i} {srv.pid(i)}" for i in range(16)] + ["READY"])
    c = reg(srv, "u")
    for i in range(17):
        eq(join(c, f"r{i}"), (i % 16, 1))
    eq(srv.terminate(), 0)
    c.expect("BYE")
    c.expect_closed()
    check(all(proc_state(pid) is None for pid in srv.all_pids()), "unreaped worker")


@test()
def ext_shutdown_cancels_upload_preserves_committed_file():
    """SIGINT with a paused worker cancels only the incomplete upload."""
    srv = S(W=1, T=2, Q=2)
    a = reg(srv, "a")
    b = reg(srv, "b")
    eq(join(a, "r"), (0, 1))
    eq(join(b, "r"), (0, 2))
    a.expect("EVENT r 2 JOIN b")
    put(a, "r", "keep", b"done")
    a.expect("OK PUT r keep", "EVENT r 3 FILE a keep 4")
    b.expect("EVENT r 3 FILE a keep 4")
    a.send(b"PUT r partial 1048576\n" + b"x" * 4096)
    check(wait_until(lambda: any(n.startswith("..") for n in base.room_files(srv, "r"))),
          "partial file never appeared")
    srv.signal_worker(0, signal.SIGSTOP)
    check(wait_until(lambda: proc_state(srv.pid(0)) == "T"), "worker did not stop")
    eq(srv.terminate(signal.SIGINT), 0)
    a.expect("BYE")
    b.expect("BYE")
    a.expect_closed()
    b.expect_closed()
    eq(base.room_files(srv, "r"), ["keep"])
    with open(srv.path("r", "keep"), "rb") as f:
        eq(f.read(), b"done")


@test()
def ext_recovery_keeps_relative_room_load():
    """Replacement inherits even empty rooms, and resets only the affected rooms."""
    srv = S(W=2, T=1, Q=1)
    c = reg(srv, "u")
    for room, worker in [("lost", 0), ("kept", 1), ("empty", 0)]:
        eq(join(c, room), (worker, 1))
    exchange(c, "LEAVE empty", "OK LEAVE empty", "EVENT empty 2 LEAVE u")
    put(c, "lost", "file", b"x")
    c.expect("OK PUT lost file", "EVENT lost 2 FILE u file 1")
    put(c, "kept", "file", b"y")
    c.expect("OK PUT kept file", "EVENT kept 2 FILE u file 1")
    srv.kill_worker(0)
    c.expect("RESET lost")
    eq(join(c, "next"), (1, 1))
    eq(join(c, "lost"), (0, 1))
    eq(join(c, "empty"), (0, 1))
    exchange(c, "GET lost file", "ERR GET no_such_file")
    eq(get_file(c, "kept", "file")[:3], ("OK GET kept file", b"y", []))
    eq(say(c, "kept", "continuity"), 3)


def model_trace(seed, config):
    """A deterministic reference model checks exact replies and recipient sets."""
    srv = S(**config)
    users = ["u0", "u1", "u2", "u3"]
    clients = {u: reg(srv, u) for u in users}
    names = ["r0", "r1", "r2", "r3", "r4"]
    rooms = {}
    worker_load = [0] * config["W"]
    rng = random.Random(seed)
    for step in range(200):
        user = rng.choice(users)
        c = clients[user]
        room = rng.choice(names)
        op = rng.choice(["JOIN", "LEAVE", "SAY", "TELL"])
        state = rooms.get(room)
        if op == "TELL":
            target = rng.choice(users + ["nobody"])
            c.cmd(f"TELL {target} msg{step}")
            if target in clients:
                c.expect("OK TELL")
                clients[target].expect(f"PRIV {user} msg{step}")
            else:
                c.expect("ERR TELL no_such_user")
            continue
        c.cmd(f"{op} {room}" + (f" text  {step} " if op == "SAY" else ""))
        if op == "JOIN":
            if state is None:
                worker = min(range(len(worker_load)), key=worker_load.__getitem__)
                worker_load[worker] += 1
                state = rooms[room] = {"worker": worker, "seq": 0, "members": set()}
            if user in state["members"]:
                c.expect("ERR JOIN already_member")
                continue
            state["members"].add(user)
            reply = f"OK JOIN {room} {state['worker']}"
            suffix = f"JOIN {user}"
        elif state is None or user not in state["members"]:
            c.expect(f"ERR {op} not_member")
            continue
        elif op == "LEAVE":
            reply = f"OK LEAVE {room}"
            suffix = f"LEAVE {user}"
        else:
            reply = f"OK SAY {room} {state['seq'] + 1}"
            suffix = f"MSG {user} text  {step} "
        state["seq"] += 1
        c.expect(reply)
        event = f"EVENT {room} {state['seq']} {suffix}"
        for member in sorted(state["members"]):
            clients[member].expect(event)
        if op == "LEAVE":
            state["members"].remove(user)
    # Any unexpected event accumulated by a nonmember appears before this barrier.
    for user, c in clients.items():
        exchange(c, f"TELL {user} end", "OK TELL", f"PRIV {user} end")


@test()
def ext_model_trace_single_thread_minimum_queue():
    """Model 200 commands with a single worker and minimal queue."""
    model_trace(458, dict(W=1, T=1, Q=1, O=262144))


@test()
def ext_model_trace_multiple_workers_with_delay():
    """Model 200 commands across workers and threaded queues with delay enabled."""
    model_trace(10458, dict(W=3, T=4, Q=2, O=1048576, s=5))


if __name__ == "__main__":
    sys.exit(base.main())

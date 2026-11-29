#!/usr/bin/env python3
"""
Test suite for the MTL458 Assignment 4 "MultiChat" server (a4.c).

Usage:
    gcc -std=c17 -O2 -pthread a4.c -o multichat-server
    python3 test_multichat.py                 # run everything (except --slow ones)
    python3 test_multichat.py -k p3           # run tests whose name contains "p3"
    python3 test_multichat.py --slow          # also run the 256 MiB boundary tests
    python3 test_multichat.py --bin ./multichat-tsan --tsan   # TSAN build, also fails on TSAN reports
    python3 test_multichat.py --list

Test names: p1_* (users/rooms), p2_* (concurrency), p3_* (files), p4_* (backpressure),
p5_* (worker crashes), p6_* (shutdown), misc_* (startup, fds, idle CPU, stress).
"""
import argparse, collections, hashlib, os, random, re, shutil, signal, socket, subprocess
import sys, tempfile, threading, time, traceback

BIN = "./multichat-server"
TSAN = False
SLOW = False
SCALE = 1.0          # timeout multiplier (raised automatically for TSAN)
ALL = []
LIVE_SERVERS = []
LIVE_CLIENTS = []


def test(slow=False):
    def deco(f):
        ALL.append((f.__name__, f, slow))
        return f
    return deco


# --------------------------------------------------------------------------- helpers
def proc_state(pid):
    try:
        with open(f"/proc/{pid}/stat") as f:
            return f.read().rsplit(")", 1)[1].split()[0]
    except (FileNotFoundError, ProcessLookupError, IndexError):
        return None


def proc_running(pid):
    st = proc_state(pid)
    return st is not None and st != "Z"


def cpu_ticks(pid):
    try:
        with open(f"/proc/{pid}/stat") as f:
            p = f.read().rsplit(")", 1)[1].split()
        return int(p[11]) + int(p[12])
    except Exception:
        return 0


def rss_kb(pid):
    with open(f"/proc/{pid}/status") as f:
        for l in f:
            if l.startswith("VmRSS:"):
                return int(l.split()[1])
    return 0


def nthreads(pid):
    with open(f"/proc/{pid}/status") as f:
        for l in f:
            if l.startswith("Threads:"):
                return int(l.split()[1])
    return 0


def nfds(pid):
    return len(os.listdir(f"/proc/{pid}/fd"))


def wait_until(pred, timeout=5.0, step=0.02):
    end = time.time() + timeout * SCALE
    while time.time() < end:
        if pred():
            return True
        time.sleep(step)
    return pred()


def eq(got, want, what=""):
    if got != want:
        raise AssertionError(f"{what}: expected {want!r}, got {got!r}")


def check(cond, msg):
    if not cond:
        raise AssertionError(msg)


# --------------------------------------------------------------------------- server
class Server:
    def __init__(self, W=2, T=4, Q=64, O=1048576, s=None, args=None, shuffle=True, wait=True):
        self.W = W
        self.dir = tempfile.mkdtemp(prefix="mc_store_")
        self.errpath = tempfile.mktemp(prefix="mc_err_")
        self.errf = open(self.errpath, "wb")
        self.workers = {}
        self.old_pids = []
        self.lines = []
        self.cv = threading.Condition()
        self.ready = False
        LIVE_SERVERS.append(self)
        for attempt in range(30):
            self.port = random.randint(20000, 60000)
            if args is not None:
                a = list(args)
            else:
                pairs = [["-p", str(self.port)], ["-w", str(W)], ["-t", str(T)], ["-q", str(Q)],
                         ["-o", str(O)], ["-d", self.dir]]
                if s is not None:
                    pairs.append(["-s", str(s)])
                if shuffle:
                    random.shuffle(pairs)
                a = [x for p in pairs for x in p]
            self.proc = subprocess.Popen([BIN] + a, stdout=subprocess.PIPE, stderr=self.errf,
                                         stdin=subprocess.DEVNULL)
            self.workers = {}
            self.lines = []
            self.ready = False
            self.th = threading.Thread(target=self._reader, daemon=True)
            self.th.start()
            if not wait:
                return
            end = time.time() + 15 * SCALE
            while time.time() < end and not self.ready and self.proc.poll() is None:
                time.sleep(0.02)
            if self.ready:
                return
            if self.proc.poll() is not None:      # probably port in use: retry
                continue
            raise AssertionError("server did not print READY in time; got %r" % self.lines)
        raise AssertionError("could not start server")

    def _reader(self):
        for raw in self.proc.stdout:
            l = raw.decode().rstrip("\n")
            with self.cv:
                self.lines.append(l)
                m = re.fullmatch(r"WORKER (\d+) (\d+)", l)
                if m:
                    i, pid = int(m.group(1)), int(m.group(2))
                    if i in self.workers:
                        self.old_pids.append(self.workers[i])
                    self.workers[i] = pid
                if l == "READY":
                    self.ready = True
                self.cv.notify_all()

    def pid(self, i):
        return self.workers[i]

    def signal_worker(self, i, sig):
        os.kill(self.workers[i], sig)

    def kill_worker(self, i, wait_new=True, timeout=10):
        old = self.workers[i]
        os.kill(old, signal.SIGKILL)
        if wait_new:
            self.wait_new_worker(i, old, timeout)
            check(wait_until(lambda: proc_state(old) is None, 3), "old worker %d left as zombie/alive" % old)
        return old

    def wait_new_worker(self, i, old, timeout=10):
        end = time.time() + timeout * SCALE
        with self.cv:
            while self.workers.get(i) == old:
                r = end - time.time()
                if r <= 0:
                    raise AssertionError("no new WORKER line after killing worker %d (%d)" % (i, old))
                self.cv.wait(r)
        return self.workers[i]

    def all_pids(self):
        return list(self.workers.values()) + self.old_pids

    def terminate(self, sig=signal.SIGTERM, timeout=15):
        self.proc.send_signal(sig)
        try:
            return self.proc.wait(timeout * SCALE)
        except subprocess.TimeoutExpired:
            raise AssertionError("master did not exit after signal %s within %ss" % (sig, timeout))

    def path(self, *p):
        return os.path.join(self.dir, *p)

    def stderr_text(self):
        self.errf.flush()
        try:
            return open(self.errpath, errors="replace").read()
        except Exception:
            return ""

    def cleanup(self):
        for pid in self.all_pids():
            try:
                os.kill(pid, signal.SIGCONT)
                os.kill(pid, signal.SIGKILL)
            except Exception:
                pass
        try:
            self.proc.kill()
        except Exception:
            pass
        try:
            self.proc.wait(5)
        except Exception:
            pass
        try:
            self.errf.close()
        except Exception:
            pass
        shutil.rmtree(self.dir, ignore_errors=True)
        try:
            os.unlink(self.errpath)
        except Exception:
            pass


def S(**kw):
    return Server(**kw)


# --------------------------------------------------------------------------- client
class Client:
    def __init__(self, srv, rcvbuf=None, name=None):
        self.srv = srv
        self.s = socket.socket()
        if rcvbuf:
            self.s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf)
        self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.s.connect(("127.0.0.1", srv.port))
        self.buf = bytearray()
        self.eof = False
        self.name = name
        self.sync_n = 0
        LIVE_CLIENTS.append(self)

    # --- sending
    def send(self, data):
        if isinstance(data, str):
            data = data.encode("latin-1")
        self.s.sendall(data)

    def cmd(self, line):
        self.send(line + "\n")

    def close(self):
        try:
            self.s.close()
        except Exception:
            pass

    def rst(self):
        """close with RST"""
        import struct
        self.s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        self.s.close()

    # --- receiving
    def _fill(self, deadline):
        t = deadline - time.time()
        if t <= 0:
            return False
        self.s.settimeout(t)
        try:
            d = self.s.recv(1 << 18)
        except socket.timeout:
            return False
        except (ConnectionResetError, BrokenPipeError):
            self.eof = True
            return True
        if not d:
            self.eof = True
        else:
            self.buf += d
        return True

    def readline(self, timeout=5):
        deadline = time.time() + timeout * SCALE
        while True:
            i = self.buf.find(b"\n")
            if i >= 0:
                l = bytes(self.buf[:i])
                del self.buf[:i + 1]
                return l.decode("latin-1")
            if self.eof:
                raise EOFError("connection closed by server (partial=%r)" % bytes(self.buf[:60]))
            if not self._fill(deadline):
                raise TimeoutError("timeout waiting for a line (partial=%r)" % bytes(self.buf[:60]))

    def read_exact(self, n, timeout=15):
        deadline = time.time() + timeout * SCALE
        while len(self.buf) < n:
            if self.eof:
                raise EOFError("closed while reading %d bytes (have %d)" % (n, len(self.buf)))
            if not self._fill(deadline):
                raise TimeoutError("timeout reading %d bytes (have %d)" % (n, len(self.buf)))
        d = bytes(self.buf[:n])
        del self.buf[:n]
        return d

    def expect(self, *lines, timeout=5):
        for l in lines:
            got = self.readline(timeout)
            if got != l:
                raise AssertionError(f"[{self.name}] expected {l!r}, got {got!r}")

    def expect_prefix(self, p, timeout=5):
        got = self.readline(timeout)
        if not got.startswith(p):
            raise AssertionError(f"[{self.name}] expected line starting {p!r}, got {got!r}")
        return got

    def nothing(self, t=0.3):
        """assert that no data arrives within t seconds"""
        if self.buf:
            raise AssertionError(f"[{self.name}] unexpected data {bytes(self.buf[:80])!r}")
        deadline = time.time() + t
        if self._fill(deadline) and (self.buf or self.eof):
            raise AssertionError(f"[{self.name}] unexpected data/EOF {bytes(self.buf[:80])!r} eof={self.eof}")

    def read_until_eof(self, timeout=10):
        """returns list of complete lines read until the server closes; error on timeout"""
        deadline = time.time() + timeout * SCALE
        while not self.eof:
            if not self._fill(deadline):
                raise TimeoutError("connection not closed within %ss (have %r)" % (timeout, bytes(self.buf[:80])))
        out = bytes(self.buf).decode("latin-1").split("\n")
        self.buf.clear()
        if out and out[-1] == "":
            out.pop()
        return out

    def expect_closed(self, timeout=5):
        lines = self.read_until_eof(timeout)
        if lines:
            raise AssertionError(f"[{self.name}] expected silent close, got {lines[:5]!r}")

    def drain_until_close(self, timeout=15):
        """discard everything; returns (bytes_received, closed?)"""
        end = time.time() + timeout * SCALE
        total = 0
        while time.time() < end:
            self.s.settimeout(max(0.01, end - time.time()))
            try:
                d = self.s.recv(1 << 20)
            except socket.timeout:
                break
            except (ConnectionResetError, BrokenPipeError):
                return total, True
            if not d:
                return total, True
            total += len(d)
        return total, False

    def sync(self, timeout=5):
        """send TELL self and return the lines seen before the PRIV (excluding OK TELL)"""
        self.sync_n += 1
        tag = "sync%d" % self.sync_n
        self.cmd(f"TELL {self.name} {tag}")
        seen = []
        while True:
            l = self.readline(timeout)
            if l == f"PRIV {self.name} {tag}":
                return [x for x in seen if x != "OK TELL"]
            seen.append(l)

    # --- background reader with invariant monitoring
    def start_bg(self, store=False):
        self.cnt = collections.Counter()
        self.lines = []
        self.viol = []
        self.last = {}
        self.reply_seqs = []
        self.bgcv = threading.Condition()
        self.bgdone = False
        self.store = store

        def run():
            buf = bytearray()
            while True:
                try:
                    d = self.s.recv(1 << 20)
                except OSError:
                    d = b""
                if not d:
                    break
                buf += d
                parts = buf.split(b"\n")
                buf = bytearray(parts.pop())
                with self.bgcv:
                    for p in parts:
                        self._bg_line(p.decode("latin-1"))
                    self.bgcv.notify_all()
            with self.bgcv:
                self.bgdone = True
                self.bgcv.notify_all()

        self.s.settimeout(None)
        t = threading.Thread(target=run, daemon=True)
        t.start()

    def _bg_line(self, l):
        w = l.split(" ", 3)
        key = w[0] + (" " + w[1] if w[0] in ("OK", "ERR") and len(w) > 1 else "")
        self.cnt[key] += 1
        if self.store:
            self.lines.append(l)
        try:
            if w[0] == "EVENT":
                room, seq = w[1], int(w[2])
                kind = w[3].split(" ")
                if room in self.last and seq != self.last[room] + 1:
                    self.viol.append(f"{self.name}: room {room} seq {seq} after {self.last[room]}")
                self.last[room] = seq
                if kind[0] == "LEAVE" and kind[1] == self.name:
                    self.last.pop(room, None)
            elif w[0] == "RESET":
                self.last.pop(w[1], None)
            elif w[0] == "OK" and w[1] == "SAY":
                self.reply_seqs.append(int(w[3]))
        except Exception as e:
            self.viol.append(f"{self.name}: unparsable {l[:60]!r} ({e})")

    def wait(self, pred, timeout=30):
        end = time.time() + timeout * SCALE
        with self.bgcv:
            while not pred(self):
                r = end - time.time()
                if r <= 0:
                    return False
                self.bgcv.wait(r)
        return True


def reg(srv, name, **kw):
    c = Client(srv, name=name, **kw)
    c.cmd("NICK " + name)
    c.expect("OK NICK")
    return c


def join(c, room, expect_worker=None):
    c.cmd("JOIN " + room)
    r = c.readline()
    m = re.fullmatch(r"OK JOIN %s (\d+)" % re.escape(room), r)
    check(m, f"[{c.name}] bad JOIN reply {r!r}")
    wk = int(m.group(1))
    if expect_worker is not None:
        eq(wk, expect_worker, "worker of room " + room)
    e = c.readline()
    m = re.fullmatch(r"EVENT %s (\d+) JOIN %s" % (re.escape(room), re.escape(c.name)), e)
    check(m, f"[{c.name}] bad JOIN event {e!r}")
    return wk, int(m.group(1))


def say(c, room, text):
    """send SAY, return seq after reading reply and own event (no other traffic assumed)"""
    c.cmd(f"SAY {room} {text}")
    r = c.readline()
    m = re.fullmatch(r"OK SAY %s (\d+)" % re.escape(room), r)
    check(m, f"[{c.name}] bad SAY reply {r!r}")
    seq = int(m.group(1))
    c.expect(f"EVENT {room} {seq} MSG {c.name} {text}")
    return seq


def read_download(c, room, fname, timeout=30, on_chunk=None):
    data = bytearray()
    other, chunks = [], []
    while True:
        l = c.readline(timeout)
        if l.startswith("DATA "):
            p = l.split(" ")
            check(len(p) == 5 and p[1] == room and p[2] == fname, "bad DATA line %r" % l)
            off, ln = int(p[3]), int(p[4])
            check(1 <= ln <= 65536, "chunk length out of range: %r" % l)
            check(off == len(data), f"chunk offset {off}, expected {len(data)}")
            data += c.read_exact(ln, timeout)
            chunks.append(ln)
            if on_chunk:
                on_chunk(len(chunks))
        elif l.startswith("OK GET ") or l.startswith("ERR GET"):
            return l, bytes(data), other, chunks
        else:
            other.append(l)


def get_file(c, room, fname, timeout=30):
    c.cmd(f"GET {room} {fname}")
    return read_download(c, room, fname, timeout)


def put(c, room, fname, data):
    c.send(f"PUT {room} {fname} {len(data)}\n".encode() + data)


def sha(b):
    return hashlib.sha256(b).hexdigest()


def run_threads(fns, timeout=60):
    errs = []

    def wrap(f):
        def r():
            try:
                f()
            except BaseException as e:
                errs.append(e)
                traceback.print_exc()
        return r

    ths = [threading.Thread(target=wrap(f), daemon=True) for f in fns]
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout * SCALE)
    check(not any(t.is_alive() for t in ths), "worker threads did not finish (deadlock?)")
    if errs:
        raise errs[0]


def room_files(srv, room):
    try:
        return sorted(os.listdir(srv.path(room)))
    except FileNotFoundError:
        return []


def no_temp_files(srv):
    bad = []
    for root, dirs, files in os.walk(srv.dir):
        for f in files + dirs:
            if f.startswith("."):
                bad.append(os.path.join(root, f))
    return bad


# =========================================================================== PART 0: startup
@test()
def misc_startup_output():
    """WORKER lines in id order then READY; options in any order; various sizes"""
    for (W, T, Q) in [(1, 1, 1), (2, 4, 64), (5, 3, 7), (16, 32, 1024)]:
        srv = S(W=W, T=T, Q=Q, s=0 if W == 2 else None)
        ls = srv.lines
        eq(len(ls), W + 1, "line count")
        for i in range(W):
            m = re.fullmatch(r"WORKER (\d+) (\d+)", ls[i])
            check(m and int(m.group(1)) == i, f"line {i}: {ls[i]!r}")
            check(proc_running(int(m.group(2))), "worker pid not alive")
        eq(ls[W], "READY", "last line")
        # workers are children of the master
        for i in range(W):
            with open(f"/proc/{srv.pid(i)}/stat") as f:
                ppid = int(f.read().rsplit(")", 1)[1].split()[1])
            eq(ppid, srv.proc.pid, "ppid of worker")
        c = reg(srv, "u")
        c.close()
        srv.cleanup()


@test()
def misc_worker_fds_and_threads():
    """worker with no upload has exactly 5 fds; <= T+2 threads"""
    srv = S(W=2, T=3, Q=4)
    for i in range(2):
        eq(nfds(srv.pid(i)), 5, f"initial fds of worker {i}")
    a = reg(srv, "alice"); join(a, "r0"); join(a, "r1")
    b = reg(srv, "bob"); join(b, "r0")
    a.expect_prefix("EVENT r0 2 JOIN bob")
    put(a, "r0", "f.txt", os.urandom(300000)); a.expect("OK PUT r0 f.txt"); a.readline()
    b.readline(); a.cmd("GET r0 f.txt"); read_download(a, "r0", "f.txt")
    # cancelled upload
    c = reg(srv, "carol"); join(c, "r1")
    a.expect_prefix("EVENT r1 ")
    c.send("PUT r1 x.bin 1000\n" + "a" * 500); time.sleep(0.3)
    c.close(); time.sleep(0.5)
    for i in range(2):
        check(wait_until(lambda: nfds(srv.pid(i)) == 5, 3), f"worker {i} fds after traffic: {nfds(srv.pid(i))}")
        check(nthreads(srv.pid(i)) <= 3 + 2, f"worker {i} threads {nthreads(srv.pid(i))}")
    # master fd count returns to baseline once clients are gone
    a.close(); b.close()
    check(wait_until(lambda: len(os.listdir(f"/proc/{srv.proc.pid}/fd")) <= 3 + 1 + 2 + 4 + 1, 3),
          "master fd leak: %d" % len(os.listdir(f"/proc/{srv.proc.pid}/fd")))


@test()
def misc_idle_cpu():
    """idle server uses almost no CPU (no busy waiting)"""
    srv = S(W=4, T=8, Q=16)
    cs = [reg(srv, f"u{i}") for i in range(5)]
    for i, c in enumerate(cs):
        join(c, f"r{i}")
    time.sleep(0.5)
    pids = [srv.proc.pid] + [srv.pid(i) for i in range(4)]
    t0 = sum(cpu_ticks(p) for p in pids)
    time.sleep(3)
    t1 = sum(cpu_ticks(p) for p in pids)
    check(t1 - t0 <= 5, "idle CPU used %d ticks (10ms each) in 3s: busy waiting?" % (t1 - t0))


# =========================================================================== PART 1
@test()
def p1_spec_example():
    """the exact example from Part 1 of the handout"""
    srv = S(W=2, T=4, Q=64)
    alice = reg(srv, "alice")
    bob = Client(srv, name="bob")
    bob.cmd("NICK alice"); bob.expect("ERR NICK taken")
    bob.cmd("NICK bob"); bob.expect("OK NICK")
    alice.cmd("JOIN general"); alice.expect("OK JOIN general 0", "EVENT general 1 JOIN alice")
    bob.cmd("JOIN general"); bob.expect("OK JOIN general 0", "EVENT general 2 JOIN bob")
    alice.expect("EVENT general 2 JOIN bob")
    bob.cmd("JOIN music"); bob.expect("OK JOIN music 1", "EVENT music 1 JOIN bob")
    alice.cmd("SAY general hi bob")
    alice.expect("OK SAY general 3", "EVENT general 3 MSG alice hi bob")
    bob.expect("EVENT general 3 MSG alice hi bob")
    alice.cmd("SAY music hello"); alice.expect("ERR SAY not_member")
    bob.cmd("TELL alice see you"); bob.expect("OK TELL"); alice.expect("PRIV bob see you")
    alice.cmd("QUIT"); alice.expect("OK QUIT"); alice.expect_closed()
    bob.expect("EVENT general 4 LEAVE alice")


@test()
def p1_unregistered():
    """not_registered is checked first; QUIT and NICK still work; unknown wins over it"""
    srv = S(W=2)
    c = Client(srv, name="x")
    for line, want in [("JOIN r", "ERR JOIN not_registered"), ("LEAVE r", "ERR LEAVE not_registered"),
                       ("SAY r hi", "ERR SAY not_registered"), ("TELL a hi", "ERR TELL not_registered"),
                       ("GET r f", "ERR GET not_registered"), ("JOIN", "ERR JOIN not_registered"),
                       ("", "ERR ? unknown"), ("bogus", "ERR ? unknown")]:
        c.cmd(line); c.expect(want)
    c.send("PUT r f 5\nhello"); c.expect("ERR PUT not_registered")      # bytes are still consumed
    c.send("PUT r f 3\nNICK zed\n"); c.expect("ERR PUT not_registered")  # data looks like a command
    c.cmd("NICK zed"); c.expect("OK NICK")
    # unregistered JOIN must not have created a room: the first real JOIN goes to worker 0
    d = reg(srv, "dd"); join(d, "first", expect_worker=0)
    e = Client(srv, name="e")
    e.cmd("QUIT"); e.expect("OK QUIT"); e.expect_closed()


@test()
def p1_parser_errors():
    """malformed commands for a registered user"""
    srv = S(W=2)
    c = reg(srv, "alice")
    cases = [
        ("", "ERR ? unknown"), ("FOO", "ERR ? unknown"), ("nick x", "ERR ? unknown"),
        ("Join r", "ERR ? unknown"), (" NICK x", "ERR ? unknown"), ("NICKK x", "ERR ? unknown"),
        ("NICK", "ERR NICK invalid"), ("NICK bob", "ERR NICK already_registered"),
        ("NICK bad-name", "ERR NICK invalid"), ("NICK a b", "ERR NICK invalid"),
        ("NICK  a", "ERR NICK invalid"), ("NICK a ", "ERR NICK invalid"),
        ("JOIN", "ERR JOIN invalid"), ("JOIN ", "ERR JOIN invalid"), ("JOIN a b", "ERR JOIN invalid"),
        ("JOIN " + "x" * 17, "ERR JOIN invalid"), ("JOIN bad-room", "ERR JOIN invalid"),
        ("LEAVE", "ERR LEAVE invalid"), ("LEAVE bad.name", "ERR LEAVE invalid"),
        ("LEAVE nope", "ERR LEAVE not_member"),
        ("SAY", "ERR SAY invalid"), ("SAY r", "ERR SAY invalid"), ("SAY r ", "ERR SAY invalid"),
        ("SAY bad-room hi", "ERR SAY invalid"), ("SAY nope hi", "ERR SAY not_member"),
        ("SAY nope " + "x" * 16001, "ERR SAY invalid"),
        ("TELL", "ERR TELL invalid"), ("TELL alice", "ERR TELL invalid"), ("TELL alice ", "ERR TELL invalid"),
        ("TELL bad-n hi", "ERR TELL invalid"), ("TELL ghost hi", "ERR TELL no_such_user"),
        ("TELL ghost " + "x" * 16001, "ERR TELL invalid"),
        ("GET", "ERR GET invalid"), ("GET r", "ERR GET invalid"), ("GET r f x", "ERR GET invalid"),
        ("GET r .f", "ERR GET invalid"), ("GET r " + "f" * 33, "ERR GET invalid"),
        ("GET r a/b", "ERR GET invalid"), ("GET r ../x", "ERR GET invalid"),
        ("GET bad-room f", "ERR GET invalid"), ("GET nope f", "ERR GET not_member"),
        ("PUT", "ERR PUT invalid"), ("PUT r", "ERR PUT invalid"), ("PUT r f", "ERR PUT invalid"),
        ("QUIT x", "ERR QUIT invalid"),
    ]
    for line, want in cases:
        c.cmd(line)
        got = c.readline()
        if got != want:
            raise AssertionError(f"{line[:50]!r}: expected {want!r}, got {got!r}")
    c.cmd("JOIN " + "r" * 16); c.expect("OK JOIN %s 0" % ("r" * 16), "EVENT %s 1 JOIN alice" % ("r" * 16))
    # user and room names live in separate namespaces
    c.cmd("JOIN alice"); c.expect("OK JOIN alice 1", "EVENT alice 1 JOIN alice")
    c.cmd("JOIN Ab_9"); c.expect("OK JOIN Ab_9 0", "EVENT Ab_9 1 JOIN alice")  # fewest-rooms tie -> lowest id
    # connection still healthy after all the errors
    c.cmd("QUIT"); c.expect("OK QUIT"); c.expect_closed()


@test()
def p1_nick_rules():
    srv = S(W=1)
    a = Client(srv, name="a")
    a.cmd("NICK " + "n" * 17); a.expect("ERR NICK invalid")
    a.cmd("NICK a\xe9"); a.expect("ERR NICK invalid")          # non-ASCII byte
    a.cmd("NICK a\r"); a.expect("ERR NICK invalid")            # CRLF client: \r is part of the word
    a.cmd("NICK " + "N_1" * 5 + "z"); a.expect("OK NICK")      # 16 chars, mixed
    b = Client(srv, name="b")
    b.cmd("NICK " + "N_1" * 5 + "z"); b.expect("ERR NICK taken")
    b.cmd("NICK Alice"); b.expect("OK NICK")
    c = Client(srv, name="c")
    c.cmd("NICK alice"); c.expect("OK NICK")                   # case-sensitive names
    # QUIT frees the name immediately
    b.cmd("QUIT"); b.expect("OK QUIT"); b.expect_closed()
    d = Client(srv, name="d"); d.cmd("NICK Alice"); d.expect("OK NICK")
    # plain close frees the name too
    d.close(); time.sleep(0.2)
    e = Client(srv, name="e"); e.cmd("NICK Alice"); e.expect("OK NICK")
    # failed NICK attempts do not stop a later success
    f = Client(srv, name="f")
    for _ in range(3):
        f.cmd("NICK Alice"); f.expect("ERR NICK taken")
    f.cmd("NICK fresh"); f.expect("OK NICK")


@test()
def p1_nick_race():
    """two clients race for one name: exactly one wins"""
    srv = S(W=1)
    for rnd in range(10):
        cs = [Client(srv, name=f"c{i}") for i in range(6)]
        res = []
        bar = threading.Barrier(len(cs))

        def go(c):
            def f():
                bar.wait()
                c.cmd("NICK samename")
                res.append(c.readline())
            return f
        run_threads([go(c) for c in cs])
        eq(sorted(res), sorted(["OK NICK"] + ["ERR NICK taken"] * 5), "race result")
        for c in cs:
            c.close()
        time.sleep(0.1)


@test()
def p1_quit_behaviour():
    srv = S(W=1)
    a = reg(srv, "a"); b = reg(srv, "b")
    join(a, "r"); join(b, "r"); a.expect("EVENT r 2 JOIN b")
    a.cmd("QUIT now"); a.expect("ERR QUIT invalid")
    # commands pipelined after QUIT get nothing
    a.send("QUIT\nSAY r hello\nNICK zzz\n")
    a.expect("OK QUIT"); a.expect_closed()
    b.expect("EVENT r 3 LEAVE a")
    b.nothing(0.3)
    # QUIT before registering is fine
    c = Client(srv, name="c"); c.cmd("QUIT"); c.expect("OK QUIT"); c.expect_closed()
    # QUIT as the last bytes along with data: everything before it is processed
    d = reg(srv, "d"); join(d, "r"); b.expect("EVENT r 4 JOIN d")
    d.send("SAY r one\nSAY r two\nQUIT\n")
    d.expect("OK SAY r 5", "EVENT r 5 MSG d one", "OK SAY r 6", "EVENT r 6 MSG d two", "OK QUIT")
    d.expect_closed()
    b.expect("EVENT r 5 MSG d one", "EVENT r 6 MSG d two", "EVENT r 7 LEAVE d")


@test()
def p1_room_assignment():
    """new rooms go to the worker with the fewest rooms (lowest id on ties); only JOIN creates rooms"""
    srv = S(W=3)
    c = reg(srv, "c")
    # commands on unknown rooms must not create them
    c.cmd("SAY x hi"); c.expect("ERR SAY not_member")
    c.cmd("LEAVE y"); c.expect("ERR LEAVE not_member")
    c.cmd("GET z f"); c.expect("ERR GET not_member")
    c.send("PUT w f 2\nab"); c.expect("ERR PUT not_member")
    for i, room in enumerate(["a", "b", "c", "d", "e", "f", "g"]):
        join(c, room, expect_worker=i % 3)
    d = reg(srv, "d")
    join(d, "e", expect_worker=1)       # existing room keeps its worker
    c.expect("EVENT e 2 JOIN d")
    join(d, "h", expect_worker=1)       # 3,2,2 -> workers 1 and 2 tie -> lowest id 1
    # a JOIN rejected as already_member must not move/create anything
    c.cmd("JOIN a"); c.expect("ERR JOIN already_member")


@test()
def p1_join_leave_events():
    srv = S(W=2)
    a = reg(srv, "a"); b = reg(srv, "b")
    join(a, "r")
    a.cmd("JOIN r"); a.expect("ERR JOIN already_member")
    b.cmd("LEAVE r"); b.expect("ERR LEAVE not_member")
    b.cmd("SAY r hi"); b.expect("ERR SAY not_member")
    join(b, "r"); a.expect("EVENT r 2 JOIN b")
    # a leaving user still receives its own LEAVE event, after the reply
    a.cmd("LEAVE r"); a.expect("OK LEAVE r", "EVENT r 3 LEAVE a"); b.expect("EVENT r 3 LEAVE a")
    # after leaving, nothing more arrives
    say(b, "r", "x1")
    a.nothing(0.3)
    a.cmd("SAY r nope"); a.expect("ERR SAY not_member")
    a.cmd("LEAVE r"); a.expect("ERR LEAVE not_member")
    a.cmd("GET r f"); a.expect("ERR GET not_member")
    # rejoin: events continue from the room's counter
    a.cmd("JOIN r"); a.expect("OK JOIN r 0", "EVENT r 5 JOIN a"); b.expect("EVENT r 5 JOIN a")
    # last member leaves, room persists with counter
    b.cmd("LEAVE r"); b.expect("OK LEAVE r", "EVENT r 6 LEAVE b"); a.expect("EVENT r 6 LEAVE b")
    a.cmd("LEAVE r"); a.expect("OK LEAVE r", "EVENT r 7 LEAVE a")
    b.cmd("JOIN r"); b.expect("OK JOIN r 0", "EVENT r 8 JOIN b")


@test()
def p1_say_text_edge_cases():
    srv = S(W=1)
    a = reg(srv, "a"); b = reg(srv, "b")
    join(a, "r"); join(b, "r"); a.expect("EVENT r 2 JOIN b")
    texts = [
        "x", " lead", "trail ", "  two  spaces  ", "a b c d e f", "tab\there", "\xff\xfe\x01\x7f bin",
        "NICK evil", "SAY r injected", "PUT r f 3", "x" * 16000, "\x00nul\x00",
    ]
    seq = 2
    for t in texts:
        seq += 1
        a.send(f"SAY r {t}\n")
        a.expect(f"OK SAY r {seq}", f"EVENT r {seq} MSG a {t}", timeout=10)
        b.expect(f"EVENT r {seq} MSG a {t}", timeout=10)
    a.send("SAY r " + "x" * 16001 + "\n"); a.expect("ERR SAY invalid")
    # a body of exactly 16000 is near the line limit: line = 16000+7 bytes; fine
    # long room events do not break later traffic
    seq += 1
    a.cmd("SAY r after"); a.expect(f"OK SAY r {seq}", f"EVENT r {seq} MSG a after")


@test()
def p1_tell_edge_cases():
    srv = S(W=2)
    a = reg(srv, "alice"); b = reg(srv, "bob")
    a.cmd("TELL alice me"); a.expect("OK TELL", "PRIV alice me")           # to self
    a.cmd("TELL bob  two  spaces "); a.expect("OK TELL"); b.expect("PRIV alice  two  spaces ")
    a.cmd("TELL bob " + "t" * 16000); a.expect("OK TELL"); b.expect("PRIV alice " + "t" * 16000)
    a.send("TELL bob \xff\x00bin\n"); a.expect("OK TELL"); b.expect("PRIV alice \xff\x00bin")
    # ordering
    for i in range(300):
        a.cmd(f"TELL bob m{i}")
    for i in range(300):
        a.expect("OK TELL")
    for i in range(300):
        b.expect(f"PRIV alice m{i}")
    # no_such_user after disconnect
    b.close(); time.sleep(0.2)
    a.cmd("TELL bob hi"); a.expect("ERR TELL no_such_user")
    # TELL needs no room membership and does not create events
    c = reg(srv, "carol")
    c.cmd("TELL alice psst"); c.expect("OK TELL"); a.expect("PRIV carol psst")


@test()
def p1_line_length_limits():
    srv = S(W=1)
    a = reg(srv, "a"); b = reg(srv, "b")
    join(a, "r"); join(b, "r"); a.expect("EVENT r 2 JOIN b")
    # exactly 16384 bytes including newline is allowed
    a.send("Z" * 16383 + "\n"); a.expect("ERR ? unknown")
    # 16385 bytes including the newline disconnects (and acts like leaving rooms)
    a.send("Z" * 16384 + "\n")
    a.expect_closed()
    b.expect("EVENT r 3 LEAVE a")
    # no newline for > 16384 bytes also disconnects
    c = reg(srv, "c"); join(c, "r"); b.expect("EVENT r 4 JOIN c")
    c.send("Q" * 17000)
    c.expect_closed()
    b.expect("EVENT r 5 LEAVE c")
    # a too-long line after valid commands in the same segment: earlier ones are carried out
    d = reg(srv, "d")
    d.send("TELL d one\n" + "Y" * 20000 + "\n")
    got = d.read_until_eof()
    check(got[:2] == ["OK TELL", "PRIV d one"], "valid command before long line lost: %r" % got[:3])
    # name was freed
    e = reg(srv, "d")


@test()
def p1_fragmented_and_batched_input():
    srv = S(W=2)
    a = reg(srv, "a")
    # byte at a time
    msg = "JOIN r\nSAY r hello world\nTELL a hey\n"
    for ch in msg:
        a.send(ch)
        time.sleep(0.002)
    a.expect("OK JOIN r 0", "EVENT r 1 JOIN a", "OK SAY r 2", "EVENT r 2 MSG a hello world", "OK TELL", "PRIV a hey")
    # random splits of a large batch
    batch = "".join(f"SAY r m{i}\n" for i in range(400))
    data = batch.encode()
    pos = 0
    while pos < len(data):
        n = random.randint(1, 700)
        a.send(data[pos:pos + n]); pos += n
    for i in range(400):
        a.expect(f"OK SAY r {i + 3}", f"EVENT r {i + 3} MSG a m{i}")
    # one huge write with many commands of mixed kinds
    big = "".join(f"TELL a t{i}\nSAY r s{i}\n" for i in range(300))
    a.send(big)
    seq = 402
    for i in range(300):
        seq += 1
        a.expect("OK TELL", f"PRIV a t{i}", f"OK SAY r {seq}", f"EVENT r {seq} MSG a s{i}")
    # command split between \r? no: the \r belongs to the word
    a.send("TELL a x\r\n"); a.expect("OK TELL", "PRIV a x\r")


@test()
def p1_disconnect_semantics():
    """disconnect = leave every room: events in all rooms, name freed, messages stop"""
    srv = S(W=3)
    obs = reg(srv, "obs")
    for r in ["r0", "r1", "r2", "r3"]:
        join(obs, r)
    v = reg(srv, "victim")
    for r in ["r0", "r1", "r2", "r3"]:
        join(v, r)
    for r in ["r0", "r1", "r2", "r3"]:
        obs.expect(f"EVENT {r} 2 JOIN victim")
    v.close()
    got = sorted(obs.readline() for _ in range(4))
    eq(got, [f"EVENT r{i} 3 LEAVE victim" for i in range(4)], "disconnect events")
    # name is free; user gone
    obs.cmd("TELL victim hi"); obs.expect("ERR TELL no_such_user")
    v2 = reg(srv, "victim")
    join(v2, "r0")
    obs.expect("EVENT r0 4 JOIN victim")
    # RST instead of FIN
    v2.rst()
    obs.expect("EVENT r0 5 LEAVE victim")
    # an unregistered connection closing is harmless
    for _ in range(5):
        Client(srv).close()
    obs.nothing(0.3)
    say(obs, "r0", "alive")


@test()
def p1_close_with_pending_commands():
    """commands sent right before close are carried out before the disconnect event"""
    srv = S(W=1, s=100)
    obs = reg(srv, "obs"); join(obs, "r")
    a = Client(srv, name="a")
    a.send("NICK a\nJOIN r\nSAY r bye\nSAY r bye2\n")
    a.close()
    obs.expect("EVENT r 2 JOIN a", "EVENT r 3 MSG a bye", "EVENT r 4 MSG a bye2", "EVENT r 5 LEAVE a", timeout=8)
    obs.nothing(0.3)


# =========================================================================== PART 2
@test()
def p2_isolation_between_rooms():
    srv = S(W=2)
    a = reg(srv, "a"); b = reg(srv, "b"); c = reg(srv, "c")
    join(a, "r0"); join(b, "r1"); join(c, "r1"); b.expect("EVENT r1 2 JOIN c")
    for i in range(20):
        say(b, "r1", f"m{i}"); c.expect(f"EVENT r1 {i + 3} MSG b m{i}")
    check(a.sync() == [], "a saw lines of rooms it is not in")
    # leave -> no more events of that room
    c.cmd("LEAVE r1"); c.expect("OK LEAVE r1", "EVENT r1 23 LEAVE c"); b.expect("EVENT r1 23 LEAVE c")
    say(b, "r1", "after")
    check(c.sync() == [], "c saw events after leaving")
    # a member of one room sees nothing of another room, even through reconnect name reuse
    c2 = reg(srv, "c2"); join(c2, "r0"); a.expect("EVENT r0 2 JOIN c2")
    say(b, "r1", "again")
    check(c2.sync() == [] and a.sync() == [], "cross-room leakage")


@test()
def p2_event_total_order_stress():
    """many clients, many rooms, concurrent SAYs: same event for each number, ordered, gap free"""
    srv = S(W=3, T=4, Q=16, O=1 << 26)
    NC, NR, PER = 8, 4, 60
    rooms = [f"room{i}" for i in range(NR)]
    cs = [reg(srv, f"u{i}") for i in range(NC)]
    for c in cs:
        for r in rooms:
            join(c, r)
        c.start_bg(store=True)
    # (join events were consumed synchronously one client at a time; the others' JOIN events
    #  may still be flowing and are consumed by the background reader)
    time.sleep(0.2)
    plan = {c.name: [random.choice(rooms) for _ in range(PER)] for c in cs}
    bar = threading.Barrier(NC)

    def sender(c):
        def f():
            bar.wait()
            for r in plan[c.name]:
                c.cmd(f"SAY {r} {c.name}-{random.randint(0, 10**9)}")
        return f
    run_threads([sender(c) for c in cs])
    total = {r: NC + sum(p.count(r) for p in plan.values()) for r in rooms}
    for c in cs:
        check(c.wait(lambda x: x.cnt["OK SAY"] >= PER, 30), "%s: missing SAY replies (%d)" % (c.name, c.cnt["OK SAY"]))
    for c in cs:
        for r in rooms:
            check(c.wait(lambda x, r=r: x.last.get(r, 0) >= total[r], 30),
                  f"{c.name}: did not reach final seq {total[r]} of {r} (at {c.last.get(r)})")
    time.sleep(0.3)
    for c in cs:
        eq(c.viol, [], c.name + " violations")
        eq(c.cnt["OK SAY"], PER, "reply count")
    # per-room: identical event for each number across all members (JOIN events may start later)
    for r in rooms:
        per_client = []
        for c in cs:
            d = {}
            for l in c.lines:
                if l.startswith(f"EVENT {r} "):
                    p = l.split(" ", 3)
                    d[int(p[2])] = p[3]
            per_client.append(d)
        for seq in range(1, total[r] + 1):
            vals = {d[seq] for d in per_client if seq in d}
            eq(len(vals), 1, f"room {r} seq {seq} differing events {vals}")
        # each client's own JOIN event is the lower bound of what it must have
        for c, d in zip(cs, per_client):
            mine = [s for s, v in d.items() if v == f"JOIN {c.name}"]
            eq(len(mine), 1, "own JOIN event")
            for s in range(mine[0], total[r] + 1):
                check(s in d, f"{c.name} missing event {s} of {r}")
    # replies of each client carry increasing seq per room and match its MSG events
    for c in cs:
        mine = {}
        for l in c.lines:
            m = re.fullmatch(r"EVENT (\w+) (\d+) MSG %s (.*)" % c.name, l)
            if m:
                mine[(m.group(1), int(m.group(2)))] = m.group(3)
        eq(len(mine), PER, "own MSG events")


@test()
def p2_reply_before_event_and_ordering():
    """reply precedes the event of the same command; commands of a client stay in order"""
    srv = S(W=1, T=4, s=20)
    a = reg(srv, "a"); b = reg(srv, "b")
    join(a, "r"); join(b, "r"); a.expect("EVENT r 2 JOIN b")
    a.send("".join(f"SAY r m{i}\n" for i in range(30)))
    for i in range(30):
        a.expect(f"OK SAY r {i + 3}", f"EVENT r {i + 3} MSG a m{i}", timeout=10)
        b.expect(f"EVENT r {i + 3} MSG a m{i}", timeout=10)


@test()
def p2_happens_before_numbering():
    """if A got its reply before B sent a command, A's event has the smaller number"""
    srv = S(W=1, T=4, s=60)
    cs = [reg(srv, f"u{i}") for i in range(3)]
    join(cs[0], "r")
    for i in (1, 2):
        join(cs[i], "r")
        for j in range(i):
            cs[j].expect(f"EVENT r {i + 1} JOIN u{i}")
    prev = 3
    for rnd in range(6):
        for c in cs:
            c.cmd(f"SAY r hb{rnd}")
            r = c.readline(); seq = int(r.split()[-1])
            check(seq > prev, f"seq {seq} not larger than previous {prev}")
            prev = seq
            c.expect(f"EVENT r {seq} MSG {c.name} hb{rnd}")
            for o in cs:
                if o is not c:
                    o.expect(f"EVENT r {seq} MSG {c.name} hb{rnd}")


@test()
def p2_delay_parallel_rooms():
    """with -s 100, SAYs to different rooms (up to T per worker) finish in ~100ms, not serialised"""
    for (W, T, nrooms) in [(1, 4, 4), (2, 4, 8), (1, 2, 2), (3, 3, 9)]:
        srv = S(W=W, T=T, Q=64, s=100)
        cs = []
        for i in range(nrooms):
            c = reg(srv, f"u{i}"); join(c, f"r{i}"); cs.append(c)
        # warm up
        for i, c in enumerate(cs):
            say(c, f"r{i}", "warm")
        bar = threading.Barrier(nrooms + 1)
        done = {}

        def go(i, c):
            def f():
                bar.wait()
                c.cmd(f"SAY r{i} timed")
                c.readline()
                done[i] = time.time()
                c.readline()
            return f
        ths = [threading.Thread(target=go(i, c), daemon=True) for i, c in enumerate(cs)]
        for t in ths:
            t.start()
        bar.wait()
        t0 = time.time()
        for t in ths:
            t.join(10)
        el = max(done.values()) - t0
        # each worker runs `T` rooms in parallel; rooms per worker <= T here
        check(el < 0.30 * SCALE + 0.0, f"W={W} T={T} rooms={nrooms}: SAYs took {el:.3f}s, expected ~0.1s")
        check(el >= 0.09, f"delay not applied? took {el:.3f}s")
        srv.cleanup()


@test()
def p2_delay_same_room_ordering():
    """delayed SAYs in one room, plus JOIN/LEAVE racing the delay: order and numbers stay consistent"""
    srv = S(W=1, T=4, Q=16, s=150)
    a = reg(srv, "a"); b = reg(srv, "b"); c = reg(srv, "c")
    join(a, "r"); join(b, "r"); a.expect("EVENT r 2 JOIN b"); join(c, "r")
    a.expect("EVENT r 3 JOIN c"); b.expect("EVENT r 3 JOIN c")
    a.cmd("SAY r from-a")                 # takes seq 4 then waits
    time.sleep(0.03)
    b.cmd("SAY r from-b")                 # seq 5, waits too
    time.sleep(0.03)
    c.cmd("LEAVE r")                      # seq 6 while 4 and 5 are in flight
    time.sleep(0.03)
    d = reg(srv, "d")
    d.cmd("JOIN r")                       # seq 7
    # everyone sees events in numeric order
    a.expect("OK SAY r 4", "EVENT r 4 MSG a from-a", "EVENT r 5 MSG b from-b", "EVENT r 6 LEAVE c", "EVENT r 7 JOIN d")
    b.expect("OK SAY r 5") if False else None
    got_b = [b.readline(8) for _ in range(5)]
    eq(got_b, ["EVENT r 4 MSG a from-a", "OK SAY r 5", "EVENT r 5 MSG b from-b", "EVENT r 6 LEAVE c", "EVENT r 7 JOIN d"],
       "b stream")
    got_c = [c.readline(8) for _ in range(4)]
    # c is a member for 4,5,6 (leaving user still member); reply to LEAVE precedes its event
    eq(got_c, ["EVENT r 4 MSG a from-a", "EVENT r 5 MSG b from-b", "OK LEAVE r", "EVENT r 6 LEAVE c"], "c stream")
    c.nothing(0.5)                        # d's JOIN (7) must not reach c
    got_d = [d.readline(8) for _ in range(2)]
    eq(got_d, ["OK JOIN r 0", "EVENT r 7 JOIN d"], "d stream")


@test()
def p2_many_rooms_queue_pressure():
    """tiny pool and queue (T=1, Q=1) under load: no deadlock, no loss"""
    srv = S(W=1, T=1, Q=1, O=1 << 26)
    NC = 6
    cs = [reg(srv, f"u{i}") for i in range(NC)]
    for c in cs:
        join(c, "r"); join(c, f"own{c.name}")
        c.start_bg()
    time.sleep(0.2)

    def send(c):
        def f():
            for i in range(80):
                c.cmd(f"SAY r hello{i}")
                c.cmd(f"SAY own{c.name} x")
        return f
    run_threads([send(c) for c in cs])
    for c in cs:
        check(c.wait(lambda x: x.cnt["OK SAY"] == 160, 40), f"{c.name}: only {c.cnt['OK SAY']} replies")
        eq(c.viol, [], "violations")
    check(cs[0].wait(lambda x: x.last.get("r", 0) == NC + NC * 80, 30), "final seq of shared room not reached: %s" % cs[0].last)


@test()
def p2_file_transfer_does_not_block_chat():
    """chat in the same room stays responsive while a big upload and a big download run"""
    srv = S(W=1, T=2, Q=8)
    up = reg(srv, "up"); chat = reg(srv, "chat"); dl = reg(srv, "dl")
    join(up, "r"); join(chat, "r"); up.expect("EVENT r 2 JOIN chat"); join(dl, "r")
    up.expect("EVENT r 3 JOIN dl"); chat.expect("EVENT r 3 JOIN dl")
    base = os.urandom(8 << 20)
    put(up, "r", "base.bin", base)
    up.expect("OK PUT r base.bin", "EVENT r 4 FILE up base.bin %d" % len(base))
    chat.expect("EVENT r 4 FILE up base.bin %d" % len(base)); dl.expect("EVENT r 4 FILE up base.bin %d" % len(base))
    big = os.urandom(48 << 20)
    lat = []
    stop = threading.Event()

    def uploader():
        put(up, "r", "big.bin", big)

    def downloader():
        dl.cmd("GET r base.bin")
        read_download(dl, "r", "base.bin", timeout=60)

    def chatter():
        n = 0
        while not stop.is_set() and n < 25:
            t = time.time()
            chat.cmd(f"TELL chat ping{n}")
            chat.expect("OK TELL", f"PRIV chat ping{n}", timeout=5)
            chat.cmd(f"SAY r c{n}")
            r = chat.readline(5)
            check(r.startswith("OK SAY r "), r)
            chat.readline(5)
            lat.append(time.time() - t)
            n += 1
            time.sleep(0.02)
    ts = [threading.Thread(target=uploader, daemon=True), threading.Thread(target=downloader, daemon=True)]
    for t in ts:
        t.start()
    time.sleep(0.05)
    chatter()
    for t in ts:
        t.join(60)
    stop.set()
    check(max(lat) < 1.0 * SCALE, "chat stalled during transfers: max latency %.2fs" % max(lat))


# =========================================================================== PART 3
@test()
def p3_spec_example():
    srv = S(W=2)
    alice = reg(srv, "alice"); bob = reg(srv, "bob")
    alice.cmd("JOIN general"); alice.expect("OK JOIN general 0", "EVENT general 1 JOIN alice")
    bob.cmd("JOIN general"); bob.expect("OK JOIN general 0", "EVENT general 2 JOIN bob")
    alice.expect("EVENT general 2 JOIN bob")
    alice.send("PUT general notes.txt 12\nhello world")
    alice.expect("OK PUT general notes.txt", "EVENT general 3 FILE alice notes.txt 12")
    bob.expect("EVENT general 3 FILE alice notes.txt 12")
    bob.cmd("GET general notes.txt")
    bob.expect("DATA general notes.txt 0 12")
    eq(bob.read_exact(12), b"hello world", "payload")
    bob.expect("OK GET general notes.txt")
    alice.send("PUT general notes.txt 3\nhi"); alice.expect("ERR PUT exists")
    eq(open(srv.path("general", "notes.txt"), "rb").read(), b"hello world", "stored file")
    eq(no_temp_files(srv), [], "temp files left")


@test()
def p3_sizes_and_integrity():
    """boundary sizes round-trip bit-exact, chunking rules respected"""
    srv = S(W=1)
    a = reg(srv, "a"); b = reg(srv, "b")
    join(a, "r"); join(b, "r"); a.expect("EVENT r 2 JOIN b")
    seq = 2
    for size in [0, 1, 2, 65535, 65536, 65537, 131072, 131073, 1000003, 5 << 20]:
        name = f"f{size}.bin"
        data = os.urandom(size)
        seq += 1
        put(a, "r", name, data)
        a.expect(f"OK PUT r {name}", f"EVENT r {seq} FILE a {name} {size}", timeout=20)
        b.expect(f"EVENT r {seq} FILE a {name} {size}")
        eq(open(srv.path("r", name), "rb").read(), data, "stored content " + name)
        for cl in (a, b):
            rep, got, other, chunks = get_file(cl, "r", name)
            eq(rep, f"OK GET r {name}", "GET reply")
            eq(sha(got), sha(data), "downloaded content " + name)
            if size == 0:
                eq(chunks, [], "empty file must be sent as no chunks")
            else:
                check(sum(chunks) == size and all(1 <= x <= 65536 for x in chunks), "chunks %r" % chunks[:5])
    eq(no_temp_files(srv), [], "temp files")


@test()
def p3_binary_content_is_not_parsed():
    srv = S(W=1)
    a = reg(srv, "a"); join(a, "r")
    data = b"NICK hacker\nSAY r pwned\nPUT r x 1\n\n\r\n\x00\xff" * 50 + b"QUIT\n"
    put(a, "r", "evil.bin", data)
    a.expect("OK PUT r evil.bin", f"EVENT r 2 FILE a evil.bin {len(data)}")
    # file content followed immediately by a command in the same TCP segment
    a.send(f"PUT r two.bin 5\nabcde" + "SAY r after\n")
    a.expect("OK PUT r two.bin", "EVENT r 3 FILE a two.bin 5", "OK SAY r 4", "EVENT r 4 MSG a after")
    rep, got, other, _ = get_file(a, "r", "evil.bin")
    eq(got, data, "content"); eq(other, [], "other lines")


@test()
def p3_put_errors_and_order():
    """error precedence invalid > too_large > not_member > exists > busy; bytes are always consumed"""
    srv = S(W=2)
    a = reg(srv, "a"); b = reg(srv, "b")
    join(a, "r"); join(b, "r"); a.expect("EVENT r 2 JOIN b")
    # invalid (bytes still follow because size is a decimal integer)
    a.send("PUT bad-room f 3\nabc"); a.expect("ERR PUT invalid")
    a.send("PUT r .hidden 3\nabc"); a.expect("ERR PUT invalid")
    a.send("PUT r ../../etc 3\nabc"); a.expect("ERR PUT invalid")
    a.send("PUT r sub/f 3\nabc"); a.expect("ERR PUT invalid")
    a.send("PUT r " + "n" * 33 + " 3\nabc"); a.expect("ERR PUT invalid")
    a.send("PUT bad-room f 300000000\n" + "")        # invalid beats too_large ...
    a.send(b"x" * 300000000 if SLOW else b"")        # (bytes are only sent in slow mode)
    if not SLOW:
        a.close(); a = reg(srv, "a")
        join(a, "r"); b.expect("EVENT r 3 LEAVE a"); b.expect("EVENT r 4 JOIN a")
        a.cmd("NICK a")  # already registered -> fine, just keeps the connection busy
        a.expect("ERR NICK already_registered")
    else:
        a.expect("ERR PUT invalid")
    # not_member
    a.send("PUT other 3\nabc") if False else None
    a.send("PUT other f 3\nabc"); a.expect("ERR PUT not_member")
    # too_large beats not_member
    # (we cannot send 256MiB here cheaply; covered by p3_too_large_boundary in --slow mode)
    # success, then exists, busy
    put(a, "r", "dup", b"123"); a.readline(); a.readline()
    b.readline()
    put(b, "r", "dup", b"zzz"); b.expect("ERR PUT exists")
    eq(open(srv.path("r", "dup"), "rb").read(), b"123", "exists must not overwrite")
    eq(room_files(srv, "r"), ["dup"], "dir listing")
    # 64-byte hex stuff etc. file name charset
    for n in ["a", "A.b-c_d", "a..b", "x" * 32, "0", "-dash", "_u"]:
        put(a, "r", n, b"1"); l = a.readline()
        eq(l, f"OK PUT r {n}", "valid file name " + n); a.readline()


@test()
def p3_non_decimal_size_disconnects():
    srv = S(W=1)
    obs = reg(srv, "obs"); join(obs, "r")
    seq = 2
    for bad in ["abc", "-5", "1x", "0x10", "+3", "3.5", "1e3", " "]:
        c = reg(srv, "bad"); join(c, "r"); obs.expect(f"EVENT r {seq} JOIN bad")
        c.send(f"PUT r f {bad}\n") if bad.strip() else c.send("PUT r f \n")
        c.expect_closed(timeout=5)
        obs.expect(f"EVENT r {seq + 1} LEAVE bad")
        seq += 2
    # unregistered clients are disconnected too
    c = Client(srv); c.send("PUT r f zzz\n"); c.expect_closed()
    # name is freed
    reg(srv, "bad")


@test()
def p3_get_errors_and_semantics():
    srv = S(W=2)
    a = reg(srv, "a"); b = reg(srv, "b")
    join(a, "r"); join(b, "r"); a.expect("EVENT r 2 JOIN b")
    a.cmd("GET r nothere"); a.expect("ERR GET no_such_file")
    a.cmd("GET other f"); a.expect("ERR GET not_member")
    c = reg(srv, "c")
    c.cmd("GET r nothere"); c.expect("ERR GET not_member")        # not_member before no_such_file
    put(a, "r", "f", b"data"); a.readline(); a.readline(); b.readline()
    c.cmd("GET r f"); c.expect("ERR GET not_member")
    # two GETs of the same file back-to-back, plus a command behind them
    b.send("GET r f\nGET r f\nTELL b after\n")
    for _ in range(2):
        b.expect("DATA r f 0 4"); eq(b.read_exact(4), b"data"); b.expect("OK GET r f")
    b.expect("OK TELL", "PRIV b after")
    # leaving the room means no more downloads
    a.cmd("LEAVE r"); a.expect("OK LEAVE r", "EVENT r 4 LEAVE a"); b.expect("EVENT r 4 LEAVE a")
    a.cmd("GET r f"); a.expect("ERR GET not_member")
    # file that is only being uploaded is not visible
    b.send("PUT r half 10\nabcde"); time.sleep(0.3)
    a.cmd("JOIN r"); a.expect("OK JOIN r 0", "EVENT r 5 JOIN a"); b.expect("EVENT r 5 JOIN a")
    a.cmd("GET r half"); a.expect("ERR GET no_such_file")
    b.send("abcde"); b.expect("OK PUT r half", "EVENT r 6 FILE b half 10")
    a.expect("EVENT r 6 FILE b half 10")
    a.cmd("GET r half"); a.expect("DATA r half 0 10"); eq(a.read_exact(10), b"abcdeabcde"); a.expect("OK GET r half")


@test()
def p3_upload_in_progress_invisible_and_numbering():
    srv = S(W=1)
    a = reg(srv, "a"); b = reg(srv, "b")
    join(a, "r"); join(b, "r"); a.expect("EVENT r 2 JOIN b")
    a.send("PUT r secret.bin 100000\n" + "x" * 50000)
    time.sleep(0.4)
    fs = room_files(srv, "r")
    check("secret.bin" not in fs, "file visible under its final name before completion: %r" % fs)
    check(all(f.startswith(".") for f in fs), "non-dot files present during upload: %r" % fs)
    # other traffic gets numbers while the upload runs; the FILE event is numbered when it completes
    say(b, "r", "during"); a.expect("EVENT r 3 MSG b during")
    a.send("y" * 50000)
    a.expect("OK PUT r secret.bin", "EVENT r 4 FILE a secret.bin 100000")
    b.expect("EVENT r 4 FILE a secret.bin 100000")
    eq(open(srv.path("r", "secret.bin"), "rb").read(), b"x" * 50000 + b"y" * 50000, "content")
    eq(room_files(srv, "r"), ["secret.bin"], "final dir listing (no temp files)")


@test()
def p3_busy_and_exists_races():
    srv = S(W=1)
    a = reg(srv, "a"); b = reg(srv, "b")
    join(a, "r"); join(b, "r"); a.expect("EVENT r 2 JOIN b")
    a.send("PUT r f 10\n12345"); time.sleep(0.3)
    b.send("PUT r f 3\nabc"); b.expect("ERR PUT busy")      # error reply only after its bytes were read
    b.send("PUT r f 0\n"); b.expect("ERR PUT busy")
    a.send("67890"); a.expect("OK PUT r f", "EVENT r 3 FILE a f 10"); b.expect("EVENT r 3 FILE a f 10")
    b.send("PUT r f 1\nz"); b.expect("ERR PUT exists")
    # cancelled upload frees the name
    a.send("PUT r g 100\n" + "k" * 40); time.sleep(0.3)
    a.close()
    b.expect("EVENT r 4 LEAVE a")
    ok = False
    for _ in range(40):
        b.send("PUT r g 2\nhi")
        l = b.readline()
        if l == "OK PUT r g":
            ok = True
            break
        eq(l, "ERR PUT busy", "only busy is acceptable while cancellation completes")
        time.sleep(0.1)
    check(ok, "name stayed busy after uploader disconnected")
    b.readline()
    eq(open(srv.path("r", "g"), "rb").read(), b"hi", "final content")
    eq(no_temp_files(srv), [], "temp files")
    # simultaneous identical PUTs: one succeeds, the other busy/exists
    c = reg(srv, "c"); d = reg(srv, "d")
    join(c, "r"); join(d, "r")
    b.nothing(0.2) if False else None
    res = []
    bar = threading.Barrier(2)
    blob = os.urandom(1 << 20)

    def go(cl):
        def f():
            bar.wait()
            put(cl, "r", "race", blob)
            res.append(cl.readline(20))
        return f
    run_threads([go(c), go(d)])
    res.sort()
    check(res[0] == "ERR PUT busy" or res[0] == "ERR PUT exists", res)
    eq(res[1], "OK PUT r race", "winner")
    eq(open(srv.path("r", "race"), "rb").read(), blob, "winner content intact")


@test()
def p3_upload_cancel_on_disconnect():
    srv = S(W=2)
    a = reg(srv, "a"); obs = reg(srv, "obs")
    join(a, "r"); join(obs, "r"); a.expect("EVENT r 2 JOIN obs")
    for cut in [1, 1000, 70000, 300000]:
        c = reg(srv, "up"); join(c, "r")
        a.expect_prefix("EVENT r "); obs.expect_prefix("EVENT r ")
        c.send(f"PUT r part{cut} 1000000\n" + "d" * cut)
        time.sleep(0.3)
        c.close()
        a.expect_prefix("EVENT r "); obs.expect_prefix("EVENT r ")     # LEAVE up
        check(wait_until(lambda: room_files(srv, "r") == [], 3), "leftovers after cancel: %r" % room_files(srv, "r"))
    # nothing besides JOIN/LEAVE events: no FILE event, no stray lines
    check(obs.sync() == [], "obs saw unexpected lines")
    # header only, then disconnect
    c = reg(srv, "up"); join(c, "r"); a.expect_prefix("EVENT r "); obs.expect_prefix("EVENT r ")
    c.send("PUT r hdronly 50\n"); time.sleep(0.2); c.close()
    a.expect_prefix("EVENT r "); obs.expect_prefix("EVENT r ")
    check(wait_until(lambda: room_files(srv, "r") == [], 3), "leftovers: %r" % room_files(srv, "r"))
    # worker fd count back to 5 (no leaked upload fds)
    wk = [srv.pid(0), srv.pid(1)]
    check(wait_until(lambda: all(nfds(p) == 5 for p in wk), 3), "worker fds after cancelled uploads: %r" % [nfds(p) for p in wk])


@test()
def p3_rejected_put_still_consumes_bytes():
    """every rejected PUT leaves the stream in sync (even with data resembling commands)"""
    srv = S(W=1)
    a = reg(srv, "a"); join(a, "r")
    payload = b"SAY r injected\n" * 1000
    for hdr in [f"PUT nope f {len(payload)}\n", f"PUT r bad/name {len(payload)}\n"]:
        a.send(hdr.encode() + payload)
        a.expect("ERR PUT not_member" if "nope" in hdr else "ERR PUT invalid")
    put(a, "r", "e", b"1"); a.readline(); a.readline()
    a.send(f"PUT r e {len(payload)}\n".encode() + payload); a.expect("ERR PUT exists")
    a.cmd("SAY r still-in-sync"); a.expect("OK SAY r 3", "EVENT r 3 MSG a still-in-sync")
    # larger rejected payload split across many sends, with the connection closed in the middle
    b = reg(srv, "b")
    b.send("PUT elsewhere f 5000000\n" + "z" * 1000)
    b.close()
    a.cmd("SAY r fine"); a.expect("OK SAY r 4", "EVENT r 4 MSG a fine")


@test()
def p3_download_pacing_and_no_disconnect():
    """a slow downloader is never disconnected by the output limit and server memory stays bounded"""
    srv = S(W=1, O=262144)
    a = reg(srv, "a"); join(a, "r")
    data = os.urandom(40 << 20)
    put(a, "r", "huge", data); a.expect("OK PUT r huge", f"EVENT r 2 FILE a huge {len(data)}", timeout=30)
    b = reg(srv, "b", rcvbuf=4096); join(b, "r"); a.expect("EVENT r 3 JOIN b")
    b.cmd("GET r huge")
    time.sleep(2.0)                                   # do not read at all for a while
    check(rss_kb(srv.proc.pid) < 40000, "master RSS %d kB while one download is stalled" % rss_kb(srv.proc.pid))
    # chat continues to work for others during the stalled download
    for i in range(10):
        t = time.time()
        say(a, "r", f"hi{i}")
        check(time.time() - t < 1.0 * SCALE, "chat blocked by stalled download")
    # now read everything slowly; events/PRIV lines appear between chunks
    rep, got, other, chunks = read_download(b, "r", "huge", timeout=60)
    eq(rep, "OK GET r huge", "reply"); eq(sha(got), sha(data), "content")
    eq(len(other), 10, "events interleaved with chunks")


@test()
def p3_disconnect_during_download():
    srv = S(W=1)
    a = reg(srv, "a"); join(a, "r")
    data = os.urandom(20 << 20)
    put(a, "r", "f", data); a.expect("OK PUT r f", f"EVENT r 2 FILE a f {len(data)}", timeout=20)
    base = len(os.listdir(f"/proc/{srv.proc.pid}/fd"))
    for i in range(5):
        b = reg(srv, f"b{i}", rcvbuf=4096)
        join(b, "r"); a.expect_prefix("EVENT r ")
        b.cmd("GET r f")
        b.readline()
        b.close() if i % 2 else b.rst()
        a.expect_prefix("EVENT r ")                       # LEAVE
    check(wait_until(lambda: len(os.listdir(f"/proc/{srv.proc.pid}/fd")) <= base, 3),
          "master leaked fds after download disconnects: %d > %d" % (len(os.listdir(f"/proc/{srv.proc.pid}/fd")), base))
    rep, got, _, _ = get_file(a, "r", "f")
    eq(sha(got), sha(data), "file intact")


@test()
def p3_concurrent_transfers():
    """several uploads and downloads in several rooms at once"""
    srv = S(W=3, T=3, Q=8)
    N = 6
    blobs = [os.urandom(random.randint(1, 4 << 20)) for _ in range(N)]
    cs = []
    for i in range(N):
        c = reg(srv, f"u{i}"); join(c, f"r{i % 3}"); cs.append(c)
    for c in cs:        # flush the cross JOIN events
        pass
    time.sleep(0.3)
    for c in cs:
        c.start_bg()

    def up(i):
        def f():
            put(cs[i], f"r{i % 3}", f"file{i}", blobs[i])
        return f
    run_threads([up(i) for i in range(N)], timeout=60)
    for c in cs:
        check(c.wait(lambda x: x.cnt["EVENT"] >= 0 and x.cnt["OK PUT"] >= 0, 5), "")
    for i in range(N):
        check(cs[i].wait(lambda x: x.cnt["OK PUT"] == 1, 40), f"u{i} no OK PUT")
        eq(cs[i].viol, [], "violations")
    for i in range(N):
        eq(sha(open(srv.path(f"r{i % 3}", f"file{i}"), "rb").read()), sha(blobs[i]), f"file{i}")
    eq(no_temp_files(srv), [], "temp files")


@test(slow=True)
def p3_too_large_boundary():
    """256 MiB is accepted, 256 MiB + 1 is too_large (and its bytes are consumed)"""
    srv = S(W=1, O=1 << 26)
    a = reg(srv, "a"); join(a, "r")
    chunk = b"\x5a" * (1 << 20)
    n = 268435457
    a.send(f"PUT r toolarge {n}\n")
    left = n
    while left:
        k = min(left, len(chunk)); a.send(chunk[:k]); left -= k
    a.expect("ERR PUT too_large", timeout=60)
    check("toolarge" not in room_files(srv, "r"), "too_large file created")
    # invalid beats too_large; unregistered/not_member also consume
    n = 268435456
    a.send(f"PUT r maxfile {n}\n")
    left = n
    while left:
        k = min(left, len(chunk)); a.send(chunk[:k]); left -= k
    a.expect("OK PUT r maxfile", f"EVENT r 2 FILE a maxfile {n}", timeout=120)
    eq(os.path.getsize(srv.path("r", "maxfile")), n, "size on disk")
    c = reg(srv, "c")
    c.send(f"PUT nobody f {268435457}\n")
    left = 268435457
    while left:
        k = min(left, len(chunk)); c.send(chunk[:k]); left -= k
    c.expect("ERR PUT too_large", timeout=60)          # too_large is checked before not_member


# =========================================================================== PART 4
@test()
def p4_output_limit_disconnects_reader_that_stalls():
    srv = S(W=1, O=262144)
    a = reg(srv, "a"); join(a, "r")
    b = reg(srv, "b", rcvbuf=2048); join(b, "r"); a.expect("EVENT r 2 JOIN b")
    a.start_bg(store=False)
    N = 700
    text = "x" * 15990
    t0 = time.time()
    for i in range(N):
        a.cmd(f"SAY r {text}")
    check(a.wait(lambda x: x.cnt["OK SAY"] == N, 60), "a did not get all replies: %d" % a.cnt["OK SAY"])
    el = time.time() - t0
    eq(a.viol, [], "a violations")
    total, closed = b.drain_until_close(10)
    check(closed, "stalled client was never disconnected despite %d bytes of output" % (N * 16000))
    check(total < N * 16000, "stalled client received everything (%d bytes)" % total)
    check(a.wait(lambda x: x.cnt["EVENT"] >= N + 2, 10), "a missing LEAVE event of b")
    # name is free again
    reg(srv, "b")


@test()
def p4_tell_flood_to_stalled_client():
    srv = S(W=1, O=262144)
    a = reg(srv, "a"); b = reg(srv, "b", rcvbuf=2048)
    text = "t" * 15990
    t0 = time.time()
    sent = 0
    for batch in range(16):
        for i in range(50):
            a.cmd(f"TELL b {text}")
        for i in range(50):
            a.expect("OK TELL", timeout=10)
        sent += 50
    check(time.time() - t0 < 20, "sender slowed down by stalled receiver")
    total, closed = b.drain_until_close(10)
    check(closed, "stalled TELL target not disconnected")
    a.cmd("TELL b hi"); a.expect("ERR TELL no_such_user")
    # a is still perfectly fine
    a.cmd("TELL a ok"); a.expect("OK TELL", "PRIV a ok")


@test()
def p4_output_limit_exact_boundary():
    """with -o 262144 a client whose waiting output stays below the limit is kept"""
    srv = S(W=1, O=262144)
    a = reg(srv, "a"); b = reg(srv, "b", rcvbuf=2048)
    # ~200 KB of PRIV lines to a reader that waits: below O, must survive (kernel buffers absorb part of it anyway)
    for i in range(12):
        a.cmd("TELL b " + "p" * 15000); a.expect("OK TELL")
    time.sleep(0.5)
    for i in range(12):
        b.expect("PRIV a " + "p" * 15000, timeout=10)
    # reply lines alone count too: client floods requests but never reads replies
    c = Client(srv, name="c", rcvbuf=2048)
    c.cmd("NICK c"); c.expect("OK NICK")
    blob = ("TELL c " + "q" * 15000 + "\n").encode() * 400      # each generates ~15KB PRIV + reply
    try:
        c.s.settimeout(30)
        c.s.sendall(blob)
    except OSError:
        pass
    total, closed = c.drain_until_close(10)
    check(closed, "client that never reads its output was not removed")


@test()
def p4_sigstop_worker_backpressure():
    """a paused worker: others keep working, master memory stays bounded, everything runs after SIGCONT"""
    srv = S(W=2, T=2, Q=8, O=1 << 26)
    a = reg(srv, "a"); join(a, "r0", expect_worker=0)
    c = reg(srv, "c"); join(c, "r1", expect_worker=1)
    a.start_bg()
    srv.signal_worker(0, signal.SIGSTOP)
    N = 1500
    text = "x" * 15990
    sent = [0]

    def flood():
        for i in range(N):
            a.cmd(f"SAY r0 {text}")
            sent[0] += 1
    th = threading.Thread(target=flood, daemon=True)
    th.start()
    time.sleep(2.5)
    check(th.is_alive() and sent[0] < N, "master kept reading a client of a paused worker (sent %d of %d)" % (sent[0], N))
    r = rss_kb(srv.proc.pid)
    check(r < 40000, "master RSS %d kB: backlog is not bounded" % r)
    # a client that does not need worker 0 keeps working
    for i in range(20):
        t = time.time()
        say(c, "r1", f"live{i}")
        check(time.time() - t < 1.0 * SCALE, "worker 1 traffic slowed by paused worker 0")
    d = reg(srv, "d"); join(d, "r1")
    c.expect("EVENT r1 22 JOIN d")
    c.cmd("TELL a hello-while-paused"); c.expect("OK TELL")
    check(a.wait(lambda x: x.cnt["PRIV"] >= 1, 3), "a (blocked reading) still gets PRIV lines? master must not stop writing to it")
    srv.signal_worker(0, signal.SIGCONT)
    th.join(90)
    check(not th.is_alive(), "flood never completed after SIGCONT")
    check(a.wait(lambda x: x.cnt["OK SAY"] == N, 90), "after SIGCONT only %d/%d replies" % (a.cnt["OK SAY"], N))
    check(a.wait(lambda x: x.last.get("r0", 0) == N + 1, 30), "events missing: last=%s" % a.last)
    eq(a.viol, [], "violations")
    eq(a.reply_seqs, list(range(2, N + 2)), "reply seq numbers")


@test()
def p4_sigstop_upload_backpressure():
    srv = S(W=1, T=2, Q=4)
    a = reg(srv, "a"); join(a, "r")
    srv.signal_worker(0, signal.SIGSTOP)
    total = 48 << 20
    h = hashlib.sha256()
    sent = [0]

    def up():
        a.send(f"PUT r big {total}\n")
        left = total
        while left:
            blk = os.urandom(min(left, 1 << 16))
            h.update(blk)
            a.send(blk)
            left -= len(blk)
            sent[0] += len(blk)
    th = threading.Thread(target=up, daemon=True)
    th.start()
    time.sleep(2.5)
    check(th.is_alive() and sent[0] < total, "upload to a paused worker was not throttled (sent %d)" % sent[0])
    check(rss_kb(srv.proc.pid) < 40000, "master RSS %d kB grows with file size" % rss_kb(srv.proc.pid))
    srv.signal_worker(0, signal.SIGCONT)
    th.join(90)
    check(not th.is_alive(), "upload did not finish after SIGCONT")
    a.expect("OK PUT r big", f"EVENT r 2 FILE a big {total}", timeout=60)
    eq(sha(open(srv.path("r", "big"), "rb").read()), h.hexdigest(), "uploaded content")


@test()
def p4_sigstop_held_commands_keep_order_and_events():
    """commands queued behind a paused worker run in order after SIGCONT, with Part 2 guarantees"""
    srv = S(W=1, T=4, Q=4, O=1 << 26)
    a = reg(srv, "a"); b = reg(srv, "b")
    join(a, "r"); join(b, "r"); a.expect("EVENT r 2 JOIN b")
    a.start_bg(store=True); b.start_bg(store=True)
    srv.signal_worker(0, signal.SIGSTOP)
    for i in range(300):
        a.cmd(f"SAY r a{i}")
        b.cmd(f"SAY r b{i}")
    a.cmd("TELL b direct")
    check(b.wait(lambda x: x.cnt["PRIV"] == 1, 3), "TELL must not wait for a paused worker")
    time.sleep(0.5)
    srv.signal_worker(0, signal.SIGCONT)
    check(a.wait(lambda x: x.cnt["OK SAY"] == 300, 30) and b.wait(lambda x: x.cnt["OK SAY"] == 300, 30), "replies missing")
    check(a.wait(lambda x: x.last.get("r") == 602, 30) and b.wait(lambda x: x.last.get("r") == 602, 30), "final seq")
    eq(a.viol + b.viol, [], "violations")
    ev_a = [l for l in a.lines if l.startswith("EVENT")]
    ev_b = [l for l in b.lines if l.startswith("EVENT")]
    eq([l for l in ev_a if " MSG " in l], [l for l in ev_b if " MSG " in l], "same events for both")
    for who, ev in (("a", ev_a), ("b", ev_b)):
        mine = [int(l.split()[-1][len(who):]) for l in ev_a if f" MSG {who} " in l]
        eq(mine, list(range(300)), "per-client order of " + who)


@test()
def p4_many_slow_clients_do_not_hurt_fast_one():
    srv = S(W=2, O=262144)
    fast = reg(srv, "fast"); join(fast, "r")
    slow = [reg(srv, f"s{i}", rcvbuf=2048) for i in range(5)]
    for i, s in enumerate(slow):
        join(s, "r"); fast.expect(f"EVENT r {i + 2} JOIN s{i}")
    fast.start_bg()
    t0 = time.time()
    for i in range(400):
        fast.cmd("SAY r " + "w" * 15000)
    check(fast.wait(lambda x: x.cnt["OK SAY"] == 400, 60), "fast client starved: %d" % fast.cnt["OK SAY"])
    check(time.time() - t0 < 30 * SCALE, "fast client very slow")
    for s in slow:
        total, closed = s.drain_until_close(10)
        check(closed, "slow client not dropped")
    eq(fast.viol, [], "violations")


# =========================================================================== PART 5
@test()
def p5_spec_example():
    srv = S(W=2)
    a = reg(srv, "alice")
    join(a, "general", expect_worker=0); join(a, "music", expect_worker=1)
    old = srv.kill_worker(0)
    check(srv.pid(0) != old, "pid unchanged")
    check(proc_running(srv.pid(0)), "new worker is not running")
    a.expect("RESET general")
    a.cmd("JOIN general"); a.expect("OK JOIN general 0", "EVENT general 1 JOIN alice")
    # music (worker 1) untouched, numbering continues
    say(a, "music", "still here")
    eq(srv.lines[-1], f"WORKER 0 {srv.pid(0)}", "WORKER line printed after respawn")


@test()
def p5_reset_semantics():
    srv = S(W=3)
    a = reg(srv, "a"); b = reg(srv, "b"); c = reg(srv, "c"); d = reg(srv, "d")
    join(a, "g0", expect_worker=0); join(a, "h0b", expect_worker=1)
    join(b, "g0"); a.expect("EVENT g0 2 JOIN b")
    join(c, "g0"); a.expect("EVENT g0 3 JOIN c"); b.expect("EVENT g0 3 JOIN c")
    c.cmd("LEAVE g0"); c.expect("OK LEAVE g0", "EVENT g0 4 LEAVE c")
    a.expect("EVENT g0 4 LEAVE c"); b.expect("EVENT g0 4 LEAVE c")
    # d never joined anything
    a.cmd("SAY g0 before"); a.expect("OK SAY g0 5", "EVENT g0 5 MSG a before"); b.expect("EVENT g0 5 MSG a before")
    # upload a file in the doomed room and one in a room on another worker
    put(a, "g0", "doomed.txt", b"zzz"); a.expect("OK PUT g0 doomed.txt", "EVENT g0 6 FILE a doomed.txt 3"); b.expect("EVENT g0 6 FILE a doomed.txt 3")
    put(a, "h0b", "safe.txt", b"yyy"); a.expect("OK PUT h0b safe.txt", "EVENT h0b 2 FILE a safe.txt 3")
    srv.kill_worker(0)
    eq(room_files(srv, "g0"), [], "dead worker's room dir must be empty once the new worker is ready")
    eq(room_files(srv, "h0b"), ["safe.txt"], "other worker's files untouched")
    a.expect("RESET g0"); b.expect("RESET g0")
    # c left, d never joined: they get nothing
    c.nothing(0.3); d.nothing(0.1)
    # a and b are no longer members
    a.cmd("SAY g0 x"); a.expect("ERR SAY not_member")
    b.cmd("GET g0 doomed.txt"); b.expect("ERR GET not_member")
    # room restarts afresh at seq 1, without files, but same worker
    a.cmd("JOIN g0"); a.expect("OK JOIN g0 0", "EVENT g0 1 JOIN a")
    a.cmd("GET g0 doomed.txt"); a.expect("ERR GET no_such_file")
    put(a, "g0", "doomed.txt", b"new"); a.expect("OK PUT g0 doomed.txt", "EVENT g0 2 FILE a doomed.txt 3")
    # other worker's room still has its members/files/numbering
    a.cmd("GET h0b safe.txt"); a.expect("DATA h0b safe.txt 0 3"); eq(a.read_exact(3), b"yyy"); a.expect("OK GET h0b safe.txt")
    say(a, "h0b", "numbering continues")


@test()
def p5_reset_order_before_failed_replies():
    """in-flight commands for a dead worker's rooms: RESET lines first, then ERR <CMD> failed"""
    srv = S(W=2)
    a = reg(srv, "a"); b = reg(srv, "b")
    join(a, "g", expect_worker=0)
    srv.signal_worker(0, signal.SIGSTOP)
    a.cmd("SAY g hi")                      # reaches the (paused) worker's pipe, never answered
    a.cmd("LEAVE g")
    b.cmd("JOIN g")                        # b is not a member according to replies sent: no RESET for b
    b.cmd("TELL b self")                   # master answers TELL immediately? (b's JOIN blocks later commands)
    time.sleep(0.4)
    old = srv.pid(0)
    os.kill(old, signal.SIGKILL)
    srv.wait_new_worker(0, old)
    a.expect("RESET g", "ERR SAY failed", "ERR LEAVE failed")
    b.expect("ERR JOIN failed", "OK TELL", "PRIV b self")
    b.nothing(0.3)
    # system is healthy afterwards
    join(a, "g", expect_worker=0)
    join(b, "g", expect_worker=0); a.expect("EVENT g 2 JOIN b")


@test()
def p5_inflight_upload_failed_after_bytes():
    srv = S(W=2)
    a = reg(srv, "a"); join(a, "g", expect_worker=0)
    a.send("PUT g f 1000\n" + "a" * 400); time.sleep(0.4)
    check(any(f.startswith(".") for f in room_files(srv, "g")), "expected a temp upload file")
    srv.kill_worker(0)
    eq(room_files(srv, "g"), [], "new worker must delete stale upload temp files")
    a.expect("RESET g")
    a.nothing(0.2)                           # the master still waits for the remaining bytes
    a.send("b" * 600)
    a.expect("ERR PUT failed")
    # connection in sync, group works again
    a.cmd("SAY g x"); a.expect("ERR SAY not_member")
    join(a, "g", expect_worker=0)
    # upload whose command was paused before it ever reached a worker
    srv.signal_worker(0, signal.SIGSTOP)
    a.send("PUT g f2 100000\n" + "c" * 100000)
    time.sleep(0.4)
    old = srv.pid(0)
    os.kill(old, signal.SIGKILL)
    srv.wait_new_worker(0, old)
    a.expect("RESET g", "ERR PUT failed")
    a.cmd("TELL a alive"); a.expect("OK TELL", "PRIV a alive")


@test()
def p5_repeated_kills_and_no_zombies():
    srv = S(W=3)
    a = reg(srv, "a")
    for i in range(3):
        join(a, f"r{i}", expect_worker=i)
    seen = {srv.pid(0)}
    for rnd in range(4):
        w = rnd % 3
        srv.kill_worker(w)
        check(srv.pid(w) not in seen or w != 0, "pid reused?")
        a.expect(f"RESET r{w}")
        a.cmd(f"JOIN r{w}"); a.expect(f"OK JOIN r{w} {w}", f"EVENT r{w} 1 JOIN a")
        eq(nfds(srv.pid(w)), 5, "fds of respawned worker")
    # kill all three together
    olds = [srv.pid(i) for i in range(3)]
    for p in olds:
        os.kill(p, signal.SIGKILL)
    for i in range(3):
        srv.wait_new_worker(i, olds[i])
    resets = sorted(a.readline() for _ in range(3))
    eq(resets, ["RESET r0", "RESET r1", "RESET r2"], "resets after killing everything")
    for p in olds:
        check(wait_until(lambda p=p: proc_state(p) is None, 3), "zombie left: %d" % p)
    # no zombie children at all
    kids = subprocess.run(["ps", "-o", "pid=,stat=", "--ppid", str(srv.proc.pid)], capture_output=True, text=True).stdout
    check(" Z" not in kids and "Z+" not in kids, "zombie children: %s" % kids)


@test()
def p5_kill_stopped_worker_and_idle_worker():
    srv = S(W=3)
    a = reg(srv, "a"); join(a, "r0", expect_worker=0)
    # worker 2 owns no rooms: killing it affects nobody, but it must still be replaced
    old = srv.kill_worker(2)
    check(proc_running(srv.pid(2)) and srv.pid(2) != old, "idle worker not replaced")
    a.nothing(0.3)
    # a stopped worker killed with SIGKILL is also reaped and replaced
    srv.signal_worker(0, signal.SIGSTOP)
    old = srv.pid(0)
    os.kill(old, signal.SIGKILL)
    srv.wait_new_worker(0, old)
    a.expect("RESET r0")
    join(a, "r0", expect_worker=0)
    # a worker killed with SIGTERM/SIGINT is ignored by design (they ignore those signals)
    for sg in (signal.SIGTERM, signal.SIGINT):
        os.kill(srv.pid(1), sg)
    time.sleep(0.4)
    check(proc_running(srv.pid(1)), "worker should ignore SIGINT/SIGTERM")
    say(a, "r0", "fine")


@test()
def p5_download_survives_worker_death():
    """a started download completes even though the file is deleted by the replacement worker"""
    srv = S(W=1)
    a = reg(srv, "a"); join(a, "g")
    data = os.urandom(16 << 20)
    put(a, "g", "keep.bin", data); a.expect("OK PUT g keep.bin", f"EVENT g 2 FILE a keep.bin {len(data)}", timeout=20)
    b = reg(srv, "b", rcvbuf=4096); join(b, "g"); a.expect("EVENT g 3 JOIN b")
    b.cmd("GET g keep.bin")
    got = bytearray()
    for _ in range(3):
        l = b.readline(); p = l.split(" "); eq(p[0], "DATA", "first chunks")
        got += b.read_exact(int(p[4]))
    srv.kill_worker(0)
    eq(room_files(srv, "g"), [], "file must be gone from the directory")
    a.expect("RESET g")
    # continue reading the download: interleaved RESET line is allowed
    saw_reset = False
    while True:
        l = b.readline(30)
        if l.startswith("DATA "):
            p = l.split(" ")
            check(int(p[3]) == len(got), "offset gap")
            got += b.read_exact(int(p[4]), 30)
        elif l == "RESET g":
            saw_reset = True
        elif l.startswith("OK GET"):
            break
        else:
            raise AssertionError("unexpected line during download: %r" % l)
    check(saw_reset, "downloader (a member) did not receive RESET")
    eq(sha(bytes(got)), sha(data), "download content despite deletion")


@test()
def p5_crash_with_many_clients():
    srv = S(W=2, T=4, Q=8)
    cs = [reg(srv, f"u{i}") for i in range(20)]
    for c in cs:
        join(c, "big0", expect_worker=0) if False else None
    join(cs[0], "g0", expect_worker=0)
    for c in cs[1:]:
        c.cmd("JOIN g0")
    time.sleep(0.5)
    for c in cs:
        c.start_bg(store=True)
    time.sleep(0.3)
    srv.kill_worker(0)
    for c in cs:
        check(c.wait(lambda x: x.cnt["RESET"] == 1, 5), "%s missing RESET (cnt=%s)" % (c.name, dict(c.cnt)))
    time.sleep(0.2)
    for c in cs:
        eq(c.cnt["RESET"], 1, "exactly one RESET")


# =========================================================================== PART 6
@test()
def p6_clean_shutdown_sigterm_and_sigint():
    for sig in (signal.SIGTERM, signal.SIGINT):
        srv = S(W=3, T=3, Q=4)
        a = reg(srv, "a"); b = reg(srv, "b")
        for r in ("r0", "r1", "r2"):
            join(a, r); join(b, r); a.expect(f"EVENT {r} 2 JOIN b")
        put(a, "r1", "keep.txt", b"persist"); a.expect("OK PUT r1 keep.txt", "EVENT r1 3 FILE a keep.txt 7")
        b.expect("EVENT r1 3 FILE a keep.txt 7")
        # a partial upload that must be cancelled
        b.send("PUT r2 partial 1000\n" + "p" * 300); time.sleep(0.3)
        pids = list(srv.workers.values())
        t0 = time.time()
        rc = srv.terminate(sig)
        eq(rc, 0, "master exit status")
        check(time.time() - t0 < 5 * SCALE, "shutdown took %.1fs" % (time.time() - t0))
        for cl in (a, b):
            lines = cl.read_until_eof(5)
            check(lines and lines[-1] == "BYE", f"{cl.name}: last line should be BYE, got {lines[-3:]}")
            eq(lines.count("BYE"), 1, "BYE count")
        for p in pids:
            check(proc_state(p) is None, "worker %d still around after master exit" % p)
        eq(open(srv.path("r1", "keep.txt"), "rb").read(), b"persist", "completed file must stay")
        eq(room_files(srv, "r2"), [], "cancelled upload leftovers")
        eq(no_temp_files(srv), [], "temp files")
        # port is closed
        try:
            socket.create_connection(("127.0.0.1", srv.port), timeout=1).close()
            raise AssertionError("listening socket still open")
        except ConnectionRefusedError:
            pass
        srv.cleanup()


@test()
def p6_shutdown_with_paused_worker():
    srv = S(W=2, T=2, Q=4)
    a = reg(srv, "a"); join(a, "r0"); join(a, "r1")
    srv.signal_worker(0, signal.SIGSTOP)
    a.cmd("SAY r0 stuck")
    a.cmd("SAY r1 fine"); time.sleep(0.2)
    pids = list(srv.workers.values())
    rc = srv.terminate(signal.SIGTERM, timeout=20)
    eq(rc, 0, "exit status")
    lines = a.read_until_eof(8)
    eq(lines[-1], "BYE", "last line")
    check(len(lines) <= 8, "unexpected volume: %r" % lines)
    for p in pids:
        check(proc_state(p) is None, "worker %d left" % p)
    eq(no_temp_files(srv), [], "temp files")


@test()
def p6_shutdown_paused_worker_with_unsent_backlog():
    """commands not yet passed to the paused worker get no reply, shutdown still completes"""
    srv = S(W=1, T=1, Q=2, O=1 << 26)
    a = reg(srv, "a"); join(a, "r")
    srv.signal_worker(0, signal.SIGSTOP)
    a.start_bg(store=True)

    def flood():
        try:
            for i in range(2000):
                a.cmd("SAY r " + "f" * 15000)
        except OSError:
            pass
    th = threading.Thread(target=flood, daemon=True)
    th.start()
    time.sleep(1.0)
    pids = list(srv.workers.values())
    rc = srv.terminate(signal.SIGTERM, timeout=30)
    eq(rc, 0, "exit status")
    check(a.wait(lambda x: x.bgdone, 10), "connection not closed")
    eq(a.lines[-1], "BYE", "last line")
    eq(a.viol, [], "violations")
    check(a.cnt["OK SAY"] < 2000, "all commands answered?")
    for p in pids:
        check(proc_state(p) is None, "worker left")


@test()
def p6_bye_after_pending_output():
    srv = S(W=1, O=1 << 26)
    a = reg(srv, "a"); join(a, "r")
    a.send("".join(f"SAY r {i} {'y' * 3000}\n" for i in range(300)))
    time.sleep(0.2)
    rc = srv.terminate()
    eq(rc, 0, "exit status")
    lines = a.read_until_eof(8)
    eq(lines[-1], "BYE", "BYE must come last")
    last = 1
    for l in lines[:-1]:
        m = re.fullmatch(r"(OK SAY r (\d+))|(EVENT r (\d+) MSG a .*)", l)
        check(m, "unexpected line before BYE: %r" % l[:80])
        n = int(m.group(2) or m.group(4))
        check(n >= last, "events out of order")
        last = n


@test()
def p6_shutdown_with_nonreading_client():
    """a client that never reads must not stall shutdown for long"""
    srv = S(W=1, O=1 << 29)
    a = reg(srv, "a"); b = reg(srv, "b", rcvbuf=2048)
    join(a, "r"); join(b, "r"); a.expect("EVENT r 2 JOIN b")
    a.start_bg()
    for i in range(500):
        a.cmd("SAY r " + "n" * 15000)
    check(a.wait(lambda x: x.cnt["OK SAY"] == 500, 40), "setup flood")
    pids = list(srv.workers.values())
    t0 = time.time()
    rc = srv.terminate(signal.SIGTERM, timeout=20)
    eq(rc, 0, "exit status")
    check(time.time() - t0 < 10 * SCALE, "shutdown took %.1fs with a stuck client" % (time.time() - t0))
    check(a.wait(lambda x: x.bgdone, 5), "a not closed")
    eq(a.lines[-1] if a.store else "BYE", "BYE", "")
    total, closed = b.drain_until_close(5)
    check(closed, "stuck client's connection left open")
    for p in pids:
        check(proc_state(p) is None, "worker left")


@test()
def p6_shutdown_during_download():
    srv = S(W=1, O=1 << 26)
    a = reg(srv, "a"); join(a, "r")
    data = os.urandom(24 << 20)
    put(a, "r", "f", data); a.expect("OK PUT r f", f"EVENT r 2 FILE a f {len(data)}", timeout=30)
    b = reg(srv, "b", rcvbuf=4096); join(b, "r"); a.expect("EVENT r 3 JOIN b")
    b.cmd("GET r f"); time.sleep(0.3)
    pids = list(srv.workers.values())
    rc = srv.terminate(signal.SIGTERM, timeout=20)
    eq(rc, 0, "exit status")
    total, closed = b.drain_until_close(10)
    check(closed, "downloading client left open")
    for p in pids:
        check(proc_state(p) is None, "worker left")


@test()
def p6_master_killed_workers_exit():
    srv = S(W=4, T=2, Q=4)
    a = reg(srv, "a"); join(a, "r0")
    pids = list(srv.workers.values())
    os.kill(srv.proc.pid, signal.SIGKILL)
    srv.proc.wait()
    check(wait_until(lambda: all(not proc_running(p) for p in pids), 6),
          "workers still running after master death: %r" % [p for p in pids if proc_running(p)])
    eq(no_temp_files(srv), [], "temp files")


@test()
def p6_shutdown_with_no_clients_and_idle_start():
    srv = S(W=2)
    pids = list(srv.workers.values())
    rc = srv.terminate(signal.SIGINT, timeout=5)
    eq(rc, 0, "exit status")
    for p in pids:
        check(proc_state(p) is None, "worker left")
    # shut down right after start (before any client)
    srv = S(W=16, T=2)
    pids = list(srv.workers.values())
    rc = srv.terminate(signal.SIGTERM, timeout=5)
    eq(rc, 0, "exit status")
    for p in pids:
        check(proc_state(p) is None, "worker left")


@test()
def p6_workers_ignore_signals_and_exit_on_eof_only():
    srv = S(W=2)
    a = reg(srv, "a"); join(a, "r0")
    for sg in (signal.SIGINT, signal.SIGTERM):
        for i in range(2):
            os.kill(srv.pid(i), sg)
    time.sleep(0.4)
    for i in range(2):
        check(proc_running(srv.pid(i)), "worker %d reacted to %s" % (i, sg))
    say(a, "r0", "still alive")


# =========================================================================== stress / misc
@test()
def misc_many_connections_and_fd_hygiene():
    srv = S(W=2, T=2, Q=4)
    base = len(os.listdir(f"/proc/{srv.proc.pid}/fd"))
    cs = [reg(srv, f"u{i}") for i in range(300)]
    for i, c in enumerate(cs):
        if i % 3 == 0:
            c.cmd(f"JOIN room{i % 7}")
    time.sleep(0.5)
    for c in cs:
        c.close()
    check(wait_until(lambda: len(os.listdir(f"/proc/{srv.proc.pid}/fd")) <= base, 5),
          "fd leak: %d > %d" % (len(os.listdir(f"/proc/{srv.proc.pid}/fd")), base))
    # all names free again
    c = reg(srv, "u0"); c.cmd("TELL u1 x"); c.expect("ERR TELL no_such_user")
    for p in srv.workers.values():
        check(wait_until(lambda p=p: nfds(p) == 5, 3), "worker fds %d" % nfds(p))


@test()
def misc_chaos():
    """random operations, random disconnects, random worker kills and pauses: server stays consistent"""
    seed = random.randrange(1 << 30)
    rnd = random.Random(seed)
    srv = S(W=3, T=3, Q=8, O=1 << 24, s=rnd.choice([0, 2, 10]))
    rooms = [f"c{i}" for i in range(6)]
    stop = threading.Event()
    all_clients = []
    lock = threading.Lock()

    def actor(k):
        r = random.Random(seed + k)

        def f():
            while not stop.is_set():
                try:
                    c = Client(srv, name=f"a{k}x{r.randrange(100000)}")
                    c.cmd("NICK " + c.name)
                    c.start_bg()
                    with lock:
                        all_clients.append(c)
                    for _ in range(r.randint(10, 60)):
                        if stop.is_set():
                            break
                        op = r.random()
                        room = r.choice(rooms)
                        if op < 0.25:
                            c.cmd(f"JOIN {room}")
                        elif op < 0.35:
                            c.cmd(f"LEAVE {room}")
                        elif op < 0.75:
                            c.cmd(f"SAY {room} m{r.randrange(1000)}")
                        elif op < 0.8:
                            c.cmd(f"TELL {c.name} self")
                        elif op < 0.9:
                            c.send(f"PUT {room} f{r.randrange(5)} {r.randrange(0, 200000)}\n".encode())
                            c.send(b"q" * 0)
                            # the number of bytes promised follows: send them exactly
                            n = int(c.last_put) if hasattr(c, "last_put") else 0
                            break
                        else:
                            c.cmd(f"GET {room} f{r.randrange(5)}")
                        time.sleep(r.random() * 0.01)
                    # finish cleanly or abruptly
                    if r.random() < 0.5:
                        c.close()
                    else:
                        c.rst()
                except OSError:
                    pass
        return f

    def reaper():
        r = random.Random(seed + 999)
        while not stop.is_set():
            time.sleep(r.uniform(0.3, 0.8))
            w = r.randrange(3)
            if r.random() < 0.5:
                try:
                    srv.kill_worker(w, wait_new=True)
                except AssertionError:
                    pass
            else:
                pid = srv.pid(w)
                try:
                    os.kill(pid, signal.SIGSTOP)
                    time.sleep(r.uniform(0.05, 0.3))
                    os.kill(pid, signal.SIGCONT)
                except ProcessLookupError:
                    pass

    ths = [threading.Thread(target=actor(k), daemon=True) for k in range(6)] + [threading.Thread(target=reaper, daemon=True)]
    for t in ths:
        t.start()
    time.sleep(8)
    stop.set()
    for t in ths:
        t.join(15)
    # PUT headers were sent without bodies above (the stream is then abandoned by closing): fine
    check(srv.proc.poll() is None, "master crashed (seed %d)" % seed)
    for c in list(all_clients):
        c.close()
    time.sleep(0.5)
    pids = list(srv.workers.values())
    for p in pids:
        check(proc_running(p), "a worker is dead after chaos (seed %d)" % seed)
    rc = srv.terminate(signal.SIGTERM, timeout=20)
    eq(rc, 0, "exit status after chaos (seed %d)" % seed)
    for p in srv.all_pids():
        check(proc_state(p) is None, "process %d left after chaos (seed %d)" % (p, seed))
    eq(no_temp_files(srv), [], "temp files after chaos")
    bad = [v for c in all_clients for v in c.viol]
    # event-number violations are only legal around crashes (new worker restarts at 1 after RESET, which the monitor tracks)
    check(not bad, "order violations (seed %d): %r" % (seed, bad[:5]))


# =========================================================================== runner
class Timeout(Exception):
    pass


def _alarm(sig, frm):
    raise Timeout("test timed out")


def main():
    global BIN, TSAN, SLOW, SCALE
    ap = argparse.ArgumentParser()
    ap.add_argument("-k", help="substring filter on test names (comma separated)")
    ap.add_argument("--bin", default=BIN)
    ap.add_argument("--tsan", action="store_true", help="fail when stderr contains ThreadSanitizer reports")
    ap.add_argument("--slow", action="store_true")
    ap.add_argument("--list", action="store_true")
    ap.add_argument("-x", action="store_true", help="stop at first failure")
    ap.add_argument("--timeout", type=int, default=120)
    a = ap.parse_args()
    BIN = os.path.abspath(a.bin)
    TSAN = a.tsan
    SLOW = a.slow
    if TSAN:
        SCALE = 4.0
        os.environ["TSAN_OPTIONS"] = "halt_on_error=0 report_signal_unsafe=0"
    tests = [t for t in ALL if (a.slow or not t[2])]
    if a.k:
        ks = a.k.split(",")
        tests = [t for t in tests if any(k in t[0] for k in ks)]
    if a.list:
        for n, f, s in ALL:
            print(n, "(slow)" if s else "", "-", (f.__doc__ or "").strip().split("\n")[0])
        return 0
    signal.signal(signal.SIGALRM, _alarm)
    fails = []
    t_all = time.time()
    for name, f, slow in tests:
        LIVE_SERVERS.clear()
        LIVE_CLIENTS.clear()
        t0 = time.time()
        status = "PASS"
        err = ""
        signal.alarm(int(a.timeout * SCALE * (2 if slow else 1)))
        try:
            f()
            if TSAN:
                for s in LIVE_SERVERS:
                    txt = s.stderr_text()
                    if "ThreadSanitizer" in txt or "data race" in txt:
                        raise AssertionError("TSAN report:\n" + txt[:3000])
        except Timeout:
            status, err = "FAIL", "TIMEOUT (test hung)"
        except BaseException as e:
            status = "FAIL"
            err = "%s: %s" % (type(e).__name__, e)
            if not isinstance(e, (AssertionError, EOFError, TimeoutError)):
                err += "\n" + traceback.format_exc()
        finally:
            signal.alarm(0)
            for c in LIVE_CLIENTS:
                c.close()
            for s in LIVE_SERVERS:
                s.cleanup()
        print("%-5s %-52s %5.1fs" % (status, name, time.time() - t0), flush=True)
        if status == "FAIL":
            print("      " + err.replace("\n", "\n      "), flush=True)
            fails.append(name)
            if a.x:
                break
    print("\n%d/%d passed in %.0fs" % (len(tests) - len(fails), len(tests), time.time() - t_all))
    if fails:
        print("FAILED:", ", ".join(fails))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())

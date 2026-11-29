#!/usr/bin/env python3
"""
MultiChat scenario tester.

A scenario file lists steps (commands sent by clients) and, indented under each step, the
exact lines every client must receive because of that step. A reference model of the
protocol computes the expected lines, so random scenarios can be generated in any number.

  python3 scen.py gen  --seed 7 --steps 300 > tests/random_007.txt   # write one random scenario
  python3 scen.py run  tests/*.txt                                   # run scenario files
  python3 scen.py fuzz --count 100 --steps 300                       # generate + run, save failures

Scenario file format
  # config: -w 2 -t 4 -q 64 -o 1048576 -s 0      server options (port and -d are chosen by the runner)
  c1 connect                                     client c1 opens a connection
  c1 close                                       client c1 closes its connection
  c1> NICK alice                                 c1 sends the line "NICK alice\\n"
  c1> PUT general a.txt 5 |hex=68656c6c6f        PUT line followed by the bytes (hex)
  c1> PUT general b.bin 70000 |rand=12:70000     PUT line followed by 70000 pseudo-random bytes (seed 12)
  c1> !raw 16385                                 c1 sends a 16385-byte line (16384 'x' + newline)
  !kill 0                                        SIGKILL worker 0, wait for the new "WORKER 0 <pid>" line
  !shutdown                                      send SIGINT to the server
Expected lines (indented):
    c1< OK NICK                                  next line c1 must receive
    c1< DATA general a.txt size=5 md5=...        all DATA chunks of a GET, joined (chunk sizes may vary)
    c1<< EOF                                     the server must close c1's connection
    ~any-order                                   each client's lines for this step may come in any order
    exit 0                                       (after !shutdown) server exit status
    disk general/a.txt size=5 md5=...            (after !shutdown) exact set of files left in the -d dir
"""
import argparse, hashlib, os, random, select, shutil, signal, socket, subprocess, sys, time

MAXTEXT = 16000
MAXFILE = 268435456
CMDS = ('NICK', 'JOIN', 'LEAVE', 'SAY', 'TELL', 'PUT', 'GET', 'QUIT')


def valid_name(s):
    return 1 <= len(s) <= 16 and all(ch.isascii() and (ch.isalnum() or ch == '_') for ch in s)


def valid_file(s):
    return 1 <= len(s) <= 32 and s[0] != '.' and all(ch.isascii() and (ch.isalnum() or ch in '_.-') for ch in s)


def is_decimal(s):
    return len(s) > 0 and all(ch in '0123456789' for ch in s)


def rand_bytes(seed, size):
    return random.Random(seed).randbytes(size)


def md5(b):
    return hashlib.md5(b).hexdigest()


# ----------------------------------------------------------------------------- model

class Result:
    def __init__(self):
        self.lines = {}
        self.eof = []
        self.unordered = False

    def emit(self, label, line):
        self.lines.setdefault(label, []).append(line)


class Model:
    """Sequential reference model: one step at a time, every step completes before the next."""

    def __init__(self, W):
        self.W = W
        self.wcount = [0] * W
        self.rooms = {}      # name -> {'worker', 'seq', 'members': [label], 'files': {name: bytes}}
        self.cl = {}         # label -> {'name': str|None, 'rooms': [room]}

    def names(self):
        return {c['name']: l for l, c in self.cl.items() if c['name']}

    def connect(self, label):
        self.cl[label] = {'name': None, 'rooms': []}
        return Result()

    def _event(self, res, room, text, exclude=None):
        r = self.rooms[room]
        r['seq'] += 1
        line = f'EVENT {room} {r["seq"]} {text}'
        for m in r['members']:
            if m != exclude:
                res.emit(m, line)
        return r['seq']

    def disconnect(self, label, res, server_closed=True):
        c = self.cl.pop(label)
        res.unordered = True
        for room in c['rooms']:
            self.rooms[room]['members'].remove(label)
            self._event(res, room, f'LEAVE {c["name"]}')
        if server_closed:
            res.eof.append(label)

    def close(self, label):
        res = Result()
        self.disconnect(label, res, server_closed=False)
        return res

    def kill(self, k):
        res = Result()
        res.unordered = True
        for name, r in self.rooms.items():
            if r['worker'] != k:
                continue
            for m in r['members']:
                res.emit(m, f'RESET {name}')
                self.cl[m]['rooms'].remove(name)
            r['members'] = []
            r['seq'] = 0
            r['files'] = {}
        return res

    def raw(self, label, n):
        res = Result()
        if n > 16384:
            self.disconnect(label, res)
        else:
            res.emit(label, 'ERR ? unknown')
        return res

    def command(self, label, line, data=b''):
        res = Result()
        c = self.cl[label]
        words = line.split(' ')
        cmd = words[0]
        nw = len(words)
        if cmd not in CMDS:
            res.emit(label, 'ERR ? unknown')
            return res
        if cmd == 'PUT' and nw == 4:
            room, fname, sz = words[1], words[2], words[3]
            if not is_decimal(sz):
                self.disconnect(label, res)
                return res
            size = int(sz)
            assert len(data) == size
            if c['name'] is None:
                err = 'not_registered'
            elif not valid_name(room) or not valid_file(fname):
                err = 'invalid'
            elif size > MAXFILE:
                err = 'too_large'
            elif room not in self.rooms or label not in self.rooms[room]['members']:
                err = 'not_member'
            elif fname in self.rooms[room]['files']:
                err = 'exists'
            else:
                err = None
            if err:
                res.emit(label, f'ERR PUT {err}')
                return res
            self.rooms[room]['files'][fname] = data
            res.emit(label, f'OK PUT {room} {fname}')
            self._event(res, room, f'FILE {c["name"]} {fname} {size}')
            return res
        if c['name'] is None and cmd not in ('NICK', 'QUIT'):
            res.emit(label, f'ERR {cmd} not_registered')
            return res
        text = line.split(' ', 2)[2] if nw >= 3 else None

        if cmd == 'NICK':
            if nw != 2 or not valid_name(words[1]):
                res.emit(label, 'ERR NICK invalid')
            elif c['name'] is not None:
                res.emit(label, 'ERR NICK already_registered')
            elif words[1] in self.names():
                res.emit(label, 'ERR NICK taken')
            else:
                c['name'] = words[1]
                res.emit(label, 'OK NICK')
        elif cmd == 'QUIT':
            if nw != 1:
                res.emit(label, 'ERR QUIT invalid')
            else:
                res.emit(label, 'OK QUIT')
                self.disconnect(label, res)
        elif cmd == 'TELL':
            if nw < 3 or not valid_name(words[1]) or not (1 <= len(text) <= MAXTEXT):
                res.emit(label, 'ERR TELL invalid')
            elif words[1] not in self.names():
                res.emit(label, 'ERR TELL no_such_user')
            else:
                res.emit(label, 'OK TELL')
                res.emit(self.names()[words[1]], f'PRIV {c["name"]} {text}')
        elif cmd == 'JOIN':
            if nw != 2 or not valid_name(words[1]):
                res.emit(label, 'ERR JOIN invalid')
                return res
            room = words[1]
            if room not in self.rooms:
                w = min(range(self.W), key=lambda i: (self.wcount[i], i))
                self.wcount[w] += 1
                self.rooms[room] = {'worker': w, 'seq': 0, 'members': [], 'files': {}}
            r = self.rooms[room]
            if label in r['members']:
                res.emit(label, 'ERR JOIN already_member')
                return res
            r['members'].append(label)
            c['rooms'].append(room)
            res.emit(label, f'OK JOIN {room} {r["worker"]}')
            self._event(res, room, f'JOIN {c["name"]}')
        elif cmd == 'LEAVE':
            if nw != 2 or not valid_name(words[1]):
                res.emit(label, 'ERR LEAVE invalid')
                return res
            room = words[1]
            if room not in self.rooms or label not in self.rooms[room]['members']:
                res.emit(label, 'ERR LEAVE not_member')
                return res
            res.emit(label, f'OK LEAVE {room}')
            self._event(res, room, f'LEAVE {c["name"]}')
            self.rooms[room]['members'].remove(label)
            c['rooms'].remove(room)
        elif cmd == 'SAY':
            if nw < 3 or not valid_name(words[1]) or not (1 <= len(text) <= MAXTEXT):
                res.emit(label, 'ERR SAY invalid')
                return res
            room = words[1]
            if room not in self.rooms or label not in self.rooms[room]['members']:
                res.emit(label, 'ERR SAY not_member')
                return res
            seq = self.rooms[room]['seq'] + 1
            res.emit(label, f'OK SAY {room} {seq}')
            self._event(res, room, f'MSG {c["name"]} {text}')
        elif cmd == 'GET':
            if nw != 3 or not valid_name(words[1]) or not valid_file(words[2]):
                res.emit(label, 'ERR GET invalid')
                return res
            room, fname = words[1], words[2]
            if room not in self.rooms or label not in self.rooms[room]['members']:
                res.emit(label, 'ERR GET not_member')
            elif fname not in self.rooms[room]['files']:
                res.emit(label, 'ERR GET no_such_file')
            else:
                d = self.rooms[room]['files'][fname]
                if d:
                    res.emit(label, f'DATA {room} {fname} size={len(d)} md5={md5(d)}')
                res.emit(label, f'OK GET {room} {fname}')
        elif cmd == 'PUT':  # PUT without exactly four words
            res.emit(label, 'ERR PUT invalid')
        return res

    def shutdown(self):
        res = Result()
        for l in self.cl:
            res.emit(l, 'BYE')
            res.eof.append(l)
        disk = []
        for name, r in self.rooms.items():
            for f, d in r['files'].items():
                disk.append(f'disk {name}/{f} size={len(d)} md5={md5(d)}')
        return res, sorted(disk)


def format_result(res):
    out = []
    if res.unordered:
        out.append('  ~any-order')
    labels = sorted(set(res.lines) | set(res.eof), key=lambda l: int(l[1:]))
    for l in labels:
        for line in res.lines.get(l, []):
            out.append(f'  {l}< {line}')
        if l in res.eof:
            out.append(f'  {l}<< EOF')
    return out


# ----------------------------------------------------------------------------- generator

NAMES = ['alice', 'bob', 'carol', 'dave', 'eve', 'frank', 'Grace_1', 'h', 'x' * 16]
BAD_NAMES = ['bad!', 'a-b', 'x' * 17, 'na.me', 'two words']
ROOMS = ['general', 'music', 'r1', 'R_2', 'lobby', 'games', 'z' * 16]
BAD_ROOMS = ['bad!', 'r' * 17, 'a.b', '']
FILES = ['notes.txt', 'a', 'b.tar.gz', 'x-y_z', 'README', 'f' * 32, 'data.bin']
BAD_FILES = ['.hidden', 'bad/x', 'g' * 33, 'sp!', '']
UNKNOWN = ['HELLO', 'nick alice', '', 'say general hi', 'JOINX general', 'Quit', ' NICK a', 'PUTT r f 3']
PUNCT = '!@#$%^&*()[]{};:\'",.<>?/~`-_=+\\'


def rand_text(rnd):
    p = rnd.random()
    if p < 0.01:
        return 'L' * MAXTEXT
    if p < 0.02:
        return 'L' * (MAXTEXT + 1)       # invalid: too long
    words = []
    for _ in range(rnd.randint(1, 8)):
        n = rnd.randint(1, 10)
        words.append(''.join(rnd.choice('abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789' + PUNCT)
                             for _ in range(n)))
    t = ' '.join(words)
    if rnd.random() < 0.1:
        t = ' ' * rnd.randint(1, 3) + t    # leading spaces belong to the text
    if rnd.random() < 0.05:
        t = t.replace(' ', '  ')           # double spaces inside text
    return t


def generate(seed, steps):
    rnd = random.Random(seed)
    W = rnd.choice([1, 2, 2, 3, 4])
    T = rnd.choice([1, 2, 4, 8])
    Q = rnd.choice([1, 2, 4, 16, 64])
    s = rnd.choice([0, 0, 0, 0, 2])
    out = [f'# random scenario, seed {seed}, {steps} steps',
           f'# config: -w {W} -t {T} -q {Q} -o 1048576 -s {s}']
    m = Model(W)
    nextl = [1]
    putseed = [seed * 100000]

    def new_label():
        l = f'c{nextl[0]}'
        nextl[0] += 1
        return l

    def pick_room(c):
        if c['rooms'] and rnd.random() < 0.7:
            return rnd.choice(c['rooms'])
        if rnd.random() < 0.05:
            return rnd.choice(BAD_ROOMS)
        return rnd.choice(ROOMS)

    def put_step(label, c):
        room = pick_room(c)
        if rnd.random() < 0.06:
            room = rnd.choice(BAD_ROOMS[:3])
        if room in m.rooms and m.rooms[room]['files'] and rnd.random() < 0.15:
            fname = rnd.choice(list(m.rooms[room]['files']))      # -> exists
        elif rnd.random() < 0.05:
            fname = rnd.choice(BAD_FILES[:4])
        else:
            fname = rnd.choice(FILES)
        p = rnd.random()
        if p < 0.06:
            size = 0
        elif p < 0.75:
            size = rnd.randint(1, 48)
        elif p < 0.9:
            size = rnd.randint(49, 5000)
        else:
            size = rnd.randint(65000, 200000)
        if size <= 48:
            data = bytes(rnd.randrange(256) for _ in range(size))
            suffix = f' |hex={data.hex()}' if size else ''
        else:
            putseed[0] += 1
            data = rand_bytes(putseed[0], size)
            suffix = f' |rand={putseed[0]}:{size}'
        szs = str(size)
        if rnd.random() < 0.05:
            szs = '0' * rnd.randint(1, 3) + szs     # leading zeros are still decimal
        return f'PUT {room} {fname} {szs}', suffix, data

    for _ in range(steps):
        connected = list(m.cl)
        if not connected or (len(connected) < 6 and rnd.random() < 0.06):
            l = new_label()
            out.append(f'{l} connect')
            m.connect(l)
            continue
        label = rnd.choice(connected)
        c = m.cl[label]
        p = rnd.random()
        data = b''
        suffix = ''
        if c['name'] is None:
            if p < 0.7:
                nm = rnd.choice(NAMES) if rnd.random() < 0.9 else rnd.choice(BAD_NAMES)
                line = f'NICK {nm}'
            elif p < 0.75:
                line = rnd.choice(['NICK', 'NICK a b'])
            elif p < 0.9:
                line = rnd.choice([f'JOIN {rnd.choice(ROOMS)}', f'SAY general hi', 'LEAVE r1',
                                   'TELL alice yo', 'GET general a', 'PUT general a'])
            elif p < 0.95:
                size = rnd.randint(0, 20)
                data = bytes(rnd.randrange(256) for _ in range(size))
                line = f'PUT {rnd.choice(ROOMS)} a {size}'
                suffix = f' |hex={data.hex()}' if size else ''
            else:
                line = rnd.choice(UNKNOWN)
            res = m.command(label, line, data)
            out.append(f'{label}> {line}{suffix}')
        else:
            if p < 0.18:
                room = pick_room(c) if rnd.random() < 0.4 else rnd.choice(ROOMS)
                line = f'JOIN {room}'
                if rnd.random() < 0.04:
                    line = rnd.choice(['JOIN', f'JOIN {room} {room}', f'JOIN  {room}'])
            elif p < 0.45:
                line = f'SAY {pick_room(c)} {rand_text(rnd)}'
                if rnd.random() < 0.03:
                    line = rnd.choice([f'SAY {pick_room(c)}', 'SAY'])
            elif p < 0.52:
                line = f'LEAVE {pick_room(c)}'
                if rnd.random() < 0.05:
                    line = 'LEAVE'
            elif p < 0.62:
                names = [x['name'] for x in m.cl.values() if x['name']]
                tgt = rnd.choice(names) if rnd.random() < 0.8 else rnd.choice(NAMES + BAD_NAMES[:2])
                line = f'TELL {tgt} {rand_text(rnd)}'
                if rnd.random() < 0.03:
                    line = f'TELL {tgt}'
            elif p < 0.74:
                line, suffix, data = put_step(label, c)
                if rnd.random() < 0.03:
                    line, suffix, data = rnd.choice(['PUT general a', 'PUT r1 f 3 x']), '', b''
            elif p < 0.86:
                room = pick_room(c)
                files = list(m.rooms[room]['files']) if room in m.rooms else []
                fname = rnd.choice(files) if files and rnd.random() < 0.8 else rnd.choice(FILES + BAD_FILES[:2])
                line = f'GET {room} {fname}'
            elif p < 0.89:
                nm = rnd.choice(NAMES + BAD_NAMES)
                line = f'NICK {nm}'
            elif p < 0.92:
                line = rnd.choice(UNKNOWN + ['QUIT now'])
            elif p < 0.935:
                line = 'QUIT'
            elif p < 0.95:
                out.append(f'{label} close')
                out += format_result(m.close(label))
                continue
            elif p < 0.965:
                k = rnd.randrange(W)
                out.append(f'!kill {k}')
                out += format_result(m.kill(k))
                continue
            elif p < 0.975:
                n = rnd.choice([16383, 16384, 16385, 20000])
                out.append(f'{label}> !raw {n}')
                out += format_result(m.raw(label, n))
                continue
            elif p < 0.98:
                line = f'PUT {pick_room(c)} f {rnd.choice(["abc", "-5", "+5", "1e3", "0x10"])}'
            else:
                line = f'SAY {pick_room(c)} {rand_text(rnd)}'
            res = m.command(label, line, data)
            out.append(f'{label}> {line}{suffix}')
        out += format_result(res)
    res, disk = m.shutdown()
    out.append('!shutdown')
    out += format_result(res)
    out.append('  exit 0')
    out += ['  ' + d for d in disk]
    return '\n'.join(out) + '\n'


# ----------------------------------------------------------------------------- runner

class Fail(Exception):
    pass


class Conn:
    def __init__(self, port):
        self.s = socket.create_connection(('127.0.0.1', port))
        self.buf = b''
        self.back = []
        self.closed = False

    def _fill(self, timeout):
        if self.closed:
            return False
        r, _, _ = select.select([self.s], [], [], max(timeout, 0))
        if not r:
            return False
        try:
            d = self.s.recv(1 << 20)
        except (ConnectionResetError, OSError):
            d = b''
        if not d:
            self.closed = True
            return False
        self.buf += d
        return True

    def phys_line(self, timeout):
        end = time.time() + timeout
        while b'\n' not in self.buf:
            if not self._fill(end - time.time()):
                if self.closed or time.time() >= end:
                    return None
        i = self.buf.index(b'\n')
        l = self.buf[:i]
        self.buf = self.buf[i + 1:]
        return l.decode('latin1')

    def read_bytes(self, n, timeout):
        end = time.time() + timeout
        while len(self.buf) < n:
            if not self._fill(end - time.time()):
                if self.closed or time.time() >= end:
                    return None
        d = self.buf[:n]
        self.buf = self.buf[n:]
        return d

    def line(self, timeout=5):
        """Next logical line: consecutive DATA chunks of one file are joined."""
        if self.back:
            return self.back.pop()
        l = self.phys_line(timeout)
        if l is None or not l.startswith('DATA '):
            return l
        data = b''
        p = l.split(' ')
        room, fname = p[1], p[2]
        while True:
            p = l.split(' ')
            if len(p) != 5 or not is_decimal(p[3]) or not is_decimal(p[4]):
                raise Fail(f'bad DATA line {l!r}')
            off, ln = int(p[3]), int(p[4])
            if off != len(data):
                raise Fail(f'DATA offset {off}, expected {len(data)}')
            if not 1 <= ln <= 65536:
                raise Fail(f'DATA length {ln} outside 1..65536')
            chunk = self.read_bytes(ln, timeout)
            if chunk is None:
                raise Fail('connection ended inside a DATA chunk')
            data += chunk
            l = self.phys_line(timeout)
            if l is None or not l.startswith(f'DATA {room} {fname} '):
                if l is not None:
                    self.back.append(l)
                return f'DATA {room} {fname} size={len(data)} md5={md5(data)}'

    def has_extra(self):
        if self.back:
            return self.back[-1]
        self._fill(0)
        if b'\n' in self.buf:
            return self.buf[:self.buf.index(b'\n')].decode('latin1')[:200]
        return None

    def eof(self, timeout=5):
        end = time.time() + timeout
        while not self.closed:
            if self.back:
                return False
            if not self._fill(end - time.time()) and time.time() >= end:
                return False
            if b'\n' in self.buf:
                return False
        return True

    def close(self):
        try:
            self.s.close()
        except OSError:
            pass


def parse(text):
    config = ''
    steps = []
    for raw in text.split('\n'):
        if raw.startswith('# config:'):
            config = raw[len('# config:'):].strip()
            continue
        if not raw.strip() or raw.startswith('#'):
            continue
        if raw.startswith('  '):
            if not steps:
                raise ValueError('expected line before first step')
            steps[-1][1].append(raw[2:])
        else:
            steps.append((raw, []))
    return config, steps


def short(s, n=120):
    return s if len(s) <= n else s[:n] + f'...({len(s)} chars)'


def run_scenario(text, binpath, name='scenario', verbose=False):
    for attempt in range(3):
        try:
            return _run_scenario(text, binpath, name, verbose)
        except PortInUse:
            continue
    raise Fail('server did not start on 3 different ports')


class PortInUse(Exception):
    pass


def _run_scenario(text, binpath, name, verbose):
    config, steps = parse(text)
    port = random.randint(20000, 60000)
    d = f'/tmp/scen_{os.getpid()}_{port}'
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    args = [binpath, '-p', str(port), '-d', d] + config.split()
    proc = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, bufsize=0)
    conns = {}
    pids = {}

    def out_line(timeout):
        r, _, _ = select.select([proc.stdout], [], [], timeout)
        if not r:
            return None
        l = proc.stdout.readline()
        return l.decode().rstrip('\n') if l else None

    try:
        while True:
            l = out_line(10)
            if l is None:
                if proc.poll() is not None:
                    raise PortInUse()        # listen failed (port taken): retry elsewhere
                raise Fail('server did not print READY within 10 s')
            if l == 'READY':
                break
            p = l.split()
            if len(p) != 3 or p[0] != 'WORKER':
                raise Fail(f'unexpected startup line {l!r}')
            pids[int(p[1])] = int(p[2])
        W = int(config.split('-w')[1].split()[0]) if '-w' in config else 1
        if sorted(pids) != list(range(W)):
            raise Fail(f'WORKER lines {sorted(pids)}, expected 0..{W - 1}')

        for si, (step, exp) in enumerate(steps, 1):
            where = f'{name}: step {si}: {short(step)}'
            disconnecting = False
            if step == '!shutdown':
                proc.send_signal(signal.SIGINT)
            elif step.startswith('!kill '):
                k = int(step.split()[1])
                os.kill(pids[k], signal.SIGKILL)
                l = out_line(10)
                if l is None or not l.startswith(f'WORKER {k} '):
                    raise Fail(f'{where}: expected "WORKER {k} <pid>" on stdout, got {l!r}')
                newpid = int(l.split()[2])
                if newpid == pids[k]:
                    raise Fail(f'{where}: new worker has the old pid')
                pids[k] = newpid
            elif step.endswith(' connect'):
                conns[step.split()[0]] = Conn(port)
            elif step.endswith(' close'):
                lab = step.split()[0]
                conns.pop(lab).close()
                disconnecting = True
            else:
                if step.endswith('>') and ' ' not in step:
                    step = step + ' '         # "c1>" = empty line (editors strip trailing spaces)
                lab, payload = step.split('> ', 1)
                c = conns[lab]
                if payload.startswith('!raw '):
                    n = int(payload.split()[1])
                    msg = b'x' * (n - 1) + b'\n'
                else:
                    data = b''
                    if ' |hex=' in payload:
                        payload, h = payload.rsplit(' |hex=', 1)
                        data = bytes.fromhex(h)
                    elif ' |rand=' in payload:
                        payload, r = payload.rsplit(' |rand=', 1)
                        sd, sz = r.split(':')
                        data = rand_bytes(int(sd), int(sz))
                    msg = payload.encode('latin1') + b'\n' + data
                try:
                    c.s.sendall(msg)
                except OSError as e:
                    raise Fail(f'{where}: could not send ({e})')

            unordered = '~any-order' in exp
            want = {}
            eofs = []
            exit_code = None
            disk = []
            for e in exp:
                if e == '~any-order':
                    continue
                if e.startswith('exit '):
                    exit_code = int(e.split()[1])
                elif e.startswith('disk '):
                    disk.append(e)
                elif '<< EOF' in e:
                    eofs.append(e.split('<<')[0])
                else:
                    lab, line = e.split('< ', 1)
                    want.setdefault(lab, []).append(line)
            for lab, lines in want.items():
                if lab not in conns:
                    raise Fail(f'{where}: expected output for {lab}, which is not connected')
                got = []
                for i in range(len(lines)):
                    g = conns[lab].line(5)
                    if g is None:
                        why = 'connection closed' if conns[lab].closed else 'timeout'
                        raise Fail(f'{where}\n  {lab} expected: {short(lines[i])}\n  {lab} got     : nothing ({why})'
                                   f'\n  {lab} so far   : {[short(x, 60) for x in got]}')
                    got.append(g)
                    if not unordered and g != lines[i]:
                        raise Fail(f'{where}\n  {lab} expected: {short(lines[i])}\n  {lab} got     : {short(g)}')
                if unordered and sorted(got) != sorted(lines):
                    raise Fail(f'{where}\n  {lab} expected (any order): {[short(x, 60) for x in lines]}'
                               f'\n  {lab} got                 : {[short(x, 60) for x in got]}')
            for lab in eofs:
                if not conns[lab].eof(5):
                    x = conns[lab].has_extra()
                    raise Fail(f'{where}: expected the server to close {lab}' + (f', got {short(x)!r}' if x else ''))
                conns.pop(lab).close()
                disconnecting = True
            if step != '!shutdown':
                for lab, c in conns.items():
                    x = c.has_extra()
                    if x is not None:
                        raise Fail(f'{where}: {lab} received an unexpected line: {short(x)!r}')
            if disconnecting:
                time.sleep(0.05)   # let the server finish the disconnection before the next step
            if step == '!shutdown':
                try:
                    rc = proc.wait(20)
                except subprocess.TimeoutExpired:
                    raise Fail(f'{where}: server did not exit within 20 s')
                if exit_code is not None and rc != exit_code:
                    raise Fail(f'{where}: exit status {rc}, expected {exit_code}')
                time.sleep(0.2)
                for p in pids.values():
                    if os.path.exists(f'/proc/{p}') and open(f'/proc/{p}/stat').read().split(')')[1].split()[0] != 'Z':
                        raise Fail(f'{where}: worker {p} still running after shutdown')
                found = []
                for root, dirs, files in os.walk(d):
                    for f in files:
                        rel = os.path.relpath(os.path.join(root, f), d)
                        if os.path.basename(f).startswith('.'):
                            raise Fail(f'{where}: temporary file left behind: {rel}')
                        b = open(os.path.join(root, f), 'rb').read()
                        found.append(f'disk {rel} size={len(b)} md5={md5(b)}')
                if sorted(found) != sorted(disk):
                    raise Fail(f'{where}: files in -d directory differ\n  expected: {sorted(disk)}\n  found   : {sorted(found)}')
            if verbose:
                print(f'  ok {si}: {short(step, 80)}')
        return True
    finally:
        for c in conns.values():
            c.close()
        if proc.poll() is None:
            proc.kill()
            proc.wait()
            for p in pids.values():
                try:
                    os.kill(p, signal.SIGKILL)
                except OSError:
                    pass
        shutil.rmtree(d, ignore_errors=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest='cmd', required=True)
    g = sub.add_parser('gen', help='print a random scenario')
    g.add_argument('--seed', type=int, default=1)
    g.add_argument('--steps', type=int, default=300)
    r = sub.add_parser('run', help='run scenario files')
    r.add_argument('files', nargs='+')
    r.add_argument('--bin', default='./multichat-server')
    r.add_argument('-v', action='store_true', help='print every step')
    f = sub.add_parser('fuzz', help='generate and run random scenarios')
    f.add_argument('--count', type=int, default=50)
    f.add_argument('--steps', type=int, default=300)
    f.add_argument('--start', type=int, default=1, help='first seed')
    f.add_argument('--bin', default='./multichat-server')
    a = ap.parse_args()

    if a.cmd == 'gen':
        sys.stdout.write(generate(a.seed, a.steps))
        return 0
    if a.cmd == 'run':
        ok = bad = 0
        for fn in a.files:
            try:
                run_scenario(open(fn).read(), a.bin, os.path.basename(fn), a.v)
                print(f'PASS {fn}')
                ok += 1
            except Fail as e:
                print(f'FAIL {fn}\n  {e}')
                bad += 1
        print(f'\n{ok} passed, {bad} failed')
        return 1 if bad else 0
    if a.cmd == 'fuzz':
        ok = bad = 0
        for seed in range(a.start, a.start + a.count):
            text = generate(seed, a.steps)
            try:
                run_scenario(text, a.bin, f'seed {seed}')
                ok += 1
                print(f'PASS seed {seed}')
            except Fail as e:
                bad += 1
                fn = f'failed_seed_{seed}.txt'
                open(fn, 'w').write(text)
                print(f'FAIL seed {seed} (saved to {fn})\n  {e}')
        print(f'\n{ok} passed, {bad} failed')
        return 1 if bad else 0


if __name__ == '__main__':
    sys.exit(main())

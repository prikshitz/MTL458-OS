import os, socket, subprocess, time, shutil, select, signal, random

BIN = os.environ.get('MCBIN') or os.path.join(os.path.dirname(os.path.abspath(__file__)), 'multichat-server')
_port = [20000 + random.randint(0, 20000)]


def next_port():
    _port[0] += 1
    return _port[0]


class Server:
    def __init__(self, w=2, t=4, q=64, o=1048576, s=0, binpath=BIN, extra_env=None):
        self.port = next_port()
        self.dir = f'/tmp/mcstore_{self.port}'
        shutil.rmtree(self.dir, ignore_errors=True)
        os.makedirs(self.dir)
        args = [binpath, '-p', str(self.port), '-w', str(w), '-t', str(t), '-q', str(q), '-o', str(o), '-d', self.dir]
        if s:
            args += ['-s', str(s)]
        env = dict(os.environ)
        if extra_env:
            env.update(extra_env)
        self.errf = open(f'/tmp/mcerr_{self.port}.log', 'wb')
        self.p = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=self.errf, env=env, bufsize=0)
        self.out = []
        self.pids = {}
        self.W = w
        while True:
            line = self.readline(10)
            assert line is not None, 'server did not start'
            if line == 'READY':
                break
            parts = line.split()
            assert parts[0] == 'WORKER', line
            self.pids[int(parts[1])] = int(parts[2])
        assert len(self.pids) == w

    def readline(self, timeout=5):
        r, _, _ = select.select([self.p.stdout], [], [], timeout)
        if not r:
            return None
        l = self.p.stdout.readline()
        if not l:
            return None
        l = l.decode().rstrip('\n')
        self.out.append(l)
        return l

    def client(self):
        return Client(self.port)

    def stop(self, sig=signal.SIGINT, timeout=15):
        if self.p.poll() is None:
            self.p.send_signal(sig)
        try:
            self.p.wait(timeout)
        except subprocess.TimeoutExpired:
            self.p.kill()
            raise AssertionError('server did not exit')
        rest = self.p.stdout.read().decode()
        err = open(f'/tmp/mcerr_{self.port}.log').read()
        return self.p.returncode, rest, err


class Client:
    def __init__(self, port):
        self.s = socket.create_connection(('127.0.0.1', port))
        self.buf = b''

    def send(self, data):
        if isinstance(data, str):
            data = data.encode()
        self.s.sendall(data)

    def cmd(self, line):
        self.send(line + '\n')

    def _fill(self, timeout):
        r, _, _ = select.select([self.s], [], [], timeout)
        if not r:
            return False
        try:
            d = self.s.recv(1 << 20)
        except ConnectionResetError:
            d = b''
        if not d:
            raise EOFError
        self.buf += d
        return True

    def readline(self, timeout=5):
        end = time.time() + timeout
        while b'\n' not in self.buf:
            left = end - time.time()
            if left <= 0 or not self._fill(left):
                return None
        i = self.buf.index(b'\n')
        l = self.buf[:i]
        self.buf = self.buf[i + 1:]
        return l.decode('latin1')

    def readbytes(self, n, timeout=10):
        end = time.time() + timeout
        while len(self.buf) < n:
            left = end - time.time()
            if left <= 0 or not self._fill(left):
                return None
        d = self.buf[:n]
        self.buf = self.buf[n:]
        return d

    def expect(self, want, timeout=5):
        l = self.readline(timeout)
        assert l == want, f'expected {want!r} got {l!r}'
        return l

    def nothing(self, timeout=0.3):
        l = self.readline(timeout)
        assert l is None, f'unexpected {l!r}'

    def eof(self, timeout=5):
        end = time.time() + timeout
        try:
            while True:
                left = end - time.time()
                if left <= 0:
                    return False
                if not self._fill(left):
                    return False
        except EOFError:
            return True

    def get_file(self, room, fname, timeout=30, start=0):
        """Reads DATA chunks and returns (content, other_lines) once OK GET arrives."""
        data = b''
        other = []
        while True:
            l = self.readline(timeout)
            assert l is not None, 'timeout in GET'
            if l.startswith('DATA '):
                _, r, f, off, ln = l.split()
                assert r == room and f == fname
                assert int(off) == start + len(data), (off, len(data))
                ln = int(ln)
                assert 1 <= ln <= 65536
                chunk = self.readbytes(ln, timeout)
                assert chunk is not None
                data += chunk
            elif l == f'OK GET {room} {fname}':
                return data, other
            else:
                other.append(l)

    def close(self):
        try:
            self.s.close()
        except Exception:
            pass


def fds_of(pid):
    return sorted(int(x) for x in os.listdir(f'/proc/{pid}/fd'))


def children_of(pid):
    out = subprocess.run(['ps', '-o', 'pid=', '--ppid', str(pid)], capture_output=True, text=True).stdout
    return [int(x) for x in out.split()]

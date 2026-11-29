import os, signal, time, sys, threading, socket
from mc import *


def setup(S, n, room=None, prefix='u'):
    cs = []
    for i in range(n):
        c = S.client(); c.cmd(f'NICK {prefix}{i}'); c.expect('OK NICK'); cs.append(c)
    if room:
        for i, c in enumerate(cs):
            c.cmd(f'JOIN {room}')
            assert c.readline().startswith('OK JOIN')
            for j in range(i + 1):
                l = cs[j].readline(); assert l.startswith('EVENT'), l
    return cs


def rss(pid):
    for l in open(f'/proc/{pid}/status'):
        if l.startswith('VmRSS'):
            return int(l.split()[1])


def test_slow_client_disconnected():
    S = Server(w=2, o=262144)
    a, slow = setup(S, 2, room='r')
    slow.s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
    text = 'x' * 15000
    n = 0
    lat = []
    found = False
    while not found and n < 3000:
        t1 = time.time()
        a.cmd(f'SAY r {text}')
        while True:
            l = a.readline(5); assert l is not None
            if l.startswith('OK SAY'): break
            if l.startswith('EVENT r') and l.endswith('LEAVE u1'): found = True
        lat.append(time.time() - t1)
        n += 1
    while not found:
        l = a.readline(2); assert l is not None
        if l.endswith('LEAVE u1'): found = True
    assert max(lat) < 0.5, max(lat)
    print('messages until disconnect', n)
    # slow's socket: after reading what is buffered we get EOF
    slow.s.setblocking(True)
    got = b''
    slow.s.settimeout(5)
    try:
        while True:
            d = slow.s.recv(1 << 16)
            if not d: break
            got += d
    except Exception as e:
        raise AssertionError(f'no EOF on slow client: {e}')
    assert len(got) > 0
    print(f'slow client disconnected ok (received {len(got)} bytes before close)')
    S.stop()


def test_slow_download_never_disconnects():
    S = Server(w=1, o=262144)
    a, b = setup(S, 2, room='r')
    data = os.urandom(8 * 1024 * 1024)
    a.send(f'PUT r f {len(data)}\n'.encode() + data)
    while not a.readline(10).startswith('OK PUT'): pass
    b.readline()
    b.cmd('GET r f')
    time.sleep(1.5)  # b does not read for a while: download must pause, not disconnect
    m1 = rss(S.p.pid)
    assert m1 < 40000, m1
    # meanwhile events to b keep coming (small)
    for k in range(20):
        a.cmd(f'SAY r k{k}'); a.readline(); a.readline()
    got, other = b.get_file('r', 'f', 60)
    assert got == data
    assert len([o for o in other if o.startswith('EVENT')]) <= 20
    print(f'slow download ok (rss {m1} kB)')
    S.stop()


def test_paused_worker():
    S = Server(w=2, t=2, q=4)
    a, b, c = setup(S, 3)
    a.cmd('JOIN r0'); a.expect('OK JOIN r0 0'); a.readline()
    b.cmd('JOIN r1'); b.expect('OK JOIN r1 1'); b.readline()
    c.cmd('JOIN r1'); c.expect('OK JOIN r1 1'); c.readline(); b.readline()
    os.kill(S.pids[0], signal.SIGSTOP)
    a.cmd('SAY r0 waiting')
    for k in range(20):
        b.cmd(f'SAY r1 m{k}'); assert b.readline(2).startswith('OK SAY'); b.readline(); c.readline()
    b.cmd('TELL u0 hey'); b.expect('OK TELL')
    a.expect('PRIV u1 hey')  # TELL handled by master, arrives while SAY waits
    a.nothing(0.3)
    # client c, not member of r0: its SAY to r0 waits too
    c.cmd('SAY r0 x')
    c.nothing(0.3)
    os.kill(S.pids[0], signal.SIGCONT)
    a.expect('OK SAY r0 2'); a.expect('EVENT r0 2 MSG u0 waiting')
    c.expect('ERR SAY not_member')
    print('paused worker ok')
    S.stop()


def test_paused_worker_backlog():
    """Flood a paused worker: master stops reading from those clients, memory bounded,
    others unaffected; after SIGCONT everything is carried out in order."""
    S = Server(w=2, t=2, q=2)
    cs = setup(S, 30)
    for c in cs:
        c.cmd('JOIN big'); assert c.readline().startswith('OK JOIN big 0')
    # drain join events
    time.sleep(0.5)
    for c in cs:
        while c.readline(0.05) is not None: pass
    other = S.client(); other.cmd('NICK o'); other.expect('OK NICK')
    other.cmd('JOIN side'); other.expect('OK JOIN side 1'); other.readline()
    os.kill(S.pids[0], signal.SIGSTOP)
    # each client sends one big SAY (16000 bytes) -> held in master; extra commands stay in socket
    text = 'y' * 16000
    for c in cs:
        c.cmd(f'SAY big {text}')
    time.sleep(0.5)
    m = rss(S.p.pid)
    for k in range(10):
        other.cmd(f'SAY side s{k}'); other.expect(f'OK SAY side {k + 2}'); other.readline()
    os.kill(S.pids[0], signal.SIGCONT)
    seqs = []
    for c in cs:
        while True:
            l = c.readline(10)
            assert l is not None
            if l.startswith('OK SAY'):
                seqs.append(int(l.split()[3])); break
    assert sorted(seqs) == list(range(31, 61)), sorted(seqs)
    print(f'paused backlog ok (master rss {m} kB)')
    S.stop()


def test_upload_paused_memory():
    S = Server(w=2, t=2, q=2)
    a, = setup(S, 1, room='r')
    os.kill(S.pids[0], signal.SIGSTOP)
    # PUT command will wait for worker accept; then resume and stall again mid-upload
    size = 100 * 1024 * 1024
    stop = []
    sent = [0]

    def up():
        a.send(f'PUT r big {size}\n')
        blk = b'q' * (1 << 20)
        a.s.settimeout(30)
        try:
            for i in range(100):
                a.s.sendall(blk); sent[0] += len(blk)
        except Exception as e:
            stop.append(e)
    t = threading.Thread(target=up, daemon=True); t.start()
    time.sleep(1)
    s1 = sent[0]
    os.kill(S.pids[0], signal.SIGCONT)
    time.sleep(0.3)
    os.kill(S.pids[0], signal.SIGSTOP)
    time.sleep(1.5)
    s2 = sent[0]
    m = rss(S.p.pid)
    other = S.client(); other.cmd('NICK zz'); other.expect('OK NICK')
    other.cmd('TELL zz hi'); other.expect('OK TELL'); other.expect('PRIV zz hi')
    os.kill(S.pids[0], signal.SIGCONT)
    t.join(60)
    l = a.readline(30)
    assert l == 'OK PUT r big', l
    assert os.path.getsize(f'{S.dir}/r/big') == size
    assert m < 40000, m
    print(f'upload to paused worker ok (sent while paused {s1>>20}MB/{s2>>20}MB, master rss {m} kB)')
    S.stop()


def test_shutdown_with_paused_worker():
    S = Server(w=2, t=2, q=2)
    a, b = setup(S, 2)
    a.cmd('JOIN r0'); a.expect('OK JOIN r0 0'); a.readline()
    b.cmd('JOIN r1'); b.expect('OK JOIN r1 1'); b.readline()
    a.send('PUT r0 f 100\n' + 'x' * 50)
    time.sleep(0.2)
    os.kill(S.pids[0], signal.SIGSTOP)
    a.cmd('x' * 10)
    b.cmd('SAY r1 hi'); b.expect('OK SAY r1 2'); b.readline()
    pids = list(S.pids.values())
    t0 = time.time()
    rc, rest, err = S.stop(timeout=20)
    assert rc == 0, rc
    a.expect('ERR PUT failed'); a.expect('BYE'); assert a.eof()
    b.expect('BYE'); assert b.eof()
    time.sleep(0.2)
    for p in pids: assert not os.path.exists(f'/proc/{p}')
    assert os.listdir(f'{S.dir}/r0') == [], os.listdir(f'{S.dir}/r0')
    print(f'shutdown with paused worker ok ({time.time()-t0:.2f}s)')


def test_kill_paused_with_held():
    S = Server(w=2, t=1, q=1)
    cs = setup(S, 3)
    for c in cs:
        c.cmd('JOIN r'); assert c.readline() == 'OK JOIN r 0'
    time.sleep(0.2)
    for c in cs:
        while c.readline(0.05): pass
    os.kill(S.pids[0], signal.SIGSTOP)
    text = 'z' * 16000
    for c in cs:
        c.cmd(f'SAY r {text}')
    # make the backlog full so some commands are held in master
    more = setup(S, 80, prefix='m')
    for c in more:
        c.cmd('JOIN r')
    time.sleep(0.5)
    os.kill(S.pids[0], signal.SIGKILL)
    for c in cs:
        c.expect('RESET r')
        c.expect('ERR SAY failed')
    for c in more:
        c.expect('ERR JOIN failed')
    l = S.readline(5); assert l.startswith('WORKER 0'), l
    cs[0].cmd('JOIN r'); cs[0].expect('OK JOIN r 0'); cs[0].expect('EVENT r 1 JOIN u0')
    print('kill paused with held ok')
    S.stop()


def test_kill_during_upload():
    S = Server(w=2)
    a, b = setup(S, 2, room='r')
    a.send('PUT r f 1000000\n' + 'x' * 1000)
    time.sleep(0.3)
    os.kill(S.pids[0], signal.SIGKILL)
    a.expect('RESET r'); b.expect('RESET r')
    a.nothing(0.3)  # ERR only after the rest of the bytes
    a.send('x' * (1000000 - 1000))
    a.expect('ERR PUT failed')
    l = S.readline(5); assert l.startswith('WORKER 0')
    time.sleep(0.2)
    assert os.listdir(f'{S.dir}/r') == [], os.listdir(f'{S.dir}/r')
    a.cmd('JOIN r'); a.expect('OK JOIN r 0'); a.expect('EVENT r 1 JOIN u0')
    print('kill during upload ok')
    S.stop()


def test_kill_rejected_put_while_reading():
    S = Server(w=2)
    a, = setup(S, 1)
    b = S.client(); b.cmd('NICK b'); b.expect('OK NICK')
    a.cmd('JOIN r'); a.readline(); a.readline()
    b.send('PUT r f 100000\n' + 'x' * 10)
    time.sleep(0.3)
    os.kill(S.pids[0], signal.SIGKILL)
    a.expect('RESET r')
    b.send('x' * (100000 - 10))
    b.expect('ERR PUT failed')
    print('kill after reject ok')
    S.stop()


if __name__ == '__main__':
    tests = [v for k, v in list(globals().items()) if k.startswith('test_')]
    sel = sys.argv[1:]
    for t in tests:
        if not sel or t.__name__ in sel:
            t()

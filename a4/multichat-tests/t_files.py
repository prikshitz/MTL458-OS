import os, signal, time, sys, threading, random, hashlib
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


def test_put_errors():
    S = Server(w=2)
    a, b = setup(S, 2, room='r')
    x = S.client()
    # not registered: bytes are read, then error
    x.send('PUT r f 5\nabcd'); x.nothing(0.3); x.send('e'); x.expect('ERR PUT not_registered')
    x.cmd('SAY r hi'); x.expect('ERR SAY not_registered')
    x.cmd('nick a'); x.expect('ERR ? unknown')
    x.cmd(''); x.expect('ERR ? unknown')
    x.cmd('BLAH'); x.expect('ERR ? unknown')
    x.cmd('QUIT x'); x.expect('ERR QUIT invalid')
    x.cmd('PUT r f'); x.expect('ERR PUT not_registered')
    # registered errors
    a.cmd('PUT r f'); a.expect('ERR PUT invalid')
    a.cmd('PUT r f 10 x'); a.expect('ERR PUT invalid')
    a.send('PUT r .f 3\nabc'); a.expect('ERR PUT invalid')
    a.send('PUT bad! f 3\nabc'); a.expect('ERR PUT invalid')
    a.send('PUT r f 268435457\n'); a.nothing(0.2)
    # stream 256MiB+1 bytes
    blk = b'z' * (1 << 20)
    for _ in range(256): a.send(blk)
    a.nothing(0.2)
    a.send(b'z'); a.expect('ERR PUT too_large', 10)
    a.send('PUT nosuch f 4\nabcd'); a.expect('ERR PUT not_member')
    b.cmd('LEAVE r'); b.expect('OK LEAVE r'); b.expect('EVENT r 3 LEAVE u1'); a.expect('EVENT r 3 LEAVE u1')
    b.send('PUT r f 4\nab'); b.nothing(0.3); b.send('cd'); b.expect('ERR PUT not_member')
    a.send('PUT r empty 0\n'); a.expect('OK PUT r empty'); a.expect('EVENT r 4 FILE u0 empty 0')
    assert open(f'{S.dir}/r/empty', 'rb').read() == b''
    a.cmd('GET r empty'); a.expect('OK GET r empty')
    a.cmd('GET r nope'); a.expect('ERR GET no_such_file')
    b.cmd('GET r empty'); b.expect('ERR GET not_member')
    a.cmd('GET nosuch empty'); a.expect('ERR GET not_member')
    a.cmd('GET r'); a.expect('ERR GET invalid')
    a.send('PUT r empty 2\nhi'); a.expect('ERR PUT exists')
    # leading zeros = decimal
    a.send('PUT r z 003\nabc'); a.expect('OK PUT r z'); a.expect('EVENT r 5 FILE u0 z 3')
    # huge decimal number -> too_large; then disconnect client to stop
    c = S.client(); c.cmd('NICK c'); c.expect('OK NICK')
    c.send('PUT r f 99999999999999999999999999\nabc'); c.nothing(0.2)
    # non-decimal size disconnects
    for bad in ['-5', '+5', 'abc', '1e3', '']:
        d = S.client()
        d.send(f'PUT r f {bad}\n')
        assert d.eof(), bad
    d = S.client(); d.cmd('NICK dd'); d.expect('OK NICK'); d.send('PUT bad! f abc\n'); assert d.eof()
    # bytes after PUT invalid line are commands
    a.cmd('PUT r f 3 x'); a.expect('ERR PUT invalid')
    print('put errors ok')
    S.stop()


def test_busy_and_cancel():
    S = Server(w=2)
    a, b, c = setup(S, 3, room='r')
    a.send('PUT r big 1000\n' + 'x' * 10)
    time.sleep(0.2)
    tmp = [f for f in os.listdir(f'{S.dir}/r')]
    assert len(tmp) == 1 and tmp[0].startswith('.'), tmp
    b.send('PUT r big 3\nabc'); b.expect('ERR PUT busy')
    c.cmd('GET r big'); c.expect('ERR GET no_such_file')
    a.close()  # disconnect mid upload
    b.expect('EVENT r 4 LEAVE u0')
    c.expect('EVENT r 4 LEAVE u0')
    time.sleep(0.2)
    assert os.listdir(f'{S.dir}/r') == [], os.listdir(f'{S.dir}/r')
    b.send('PUT r big 3\nabc'); b.expect('OK PUT r big'); b.expect('EVENT r 5 FILE u1 big 3')
    c.expect('EVENT r 5 FILE u1 big 3')
    # uploader sends all bytes and closes immediately: completes, then LEAVE
    b.send('PUT r two 5\nhello'); b.s.shutdown(1)
    c.expect('EVENT r 6 FILE u1 two 5')
    c.expect('EVENT r 7 LEAVE u1')
    b.expect('OK PUT r two'); b.expect('EVENT r 6 FILE u1 two 5'); assert b.eof()
    print('busy/cancel ok')
    S.stop()


def test_big_transfer_nonblocking():
    S = Server(w=2, t=4, q=16)
    a, b, c = setup(S, 3, room='r')
    size = 60 * 1024 * 1024
    data = os.urandom(1 << 20) * 60
    done = []

    def up():
        a.send(f'PUT r big.bin {size}\n')
        a.s.sendall(data)
        done.append(time.time())
    t = threading.Thread(target=up); t.start()
    # chat continues during upload
    lat = []
    for k in range(20):
        t0 = time.time()
        c.cmd(f'SAY r m{k}')
        while True:
            l = c.readline(5)
            assert l is not None
            if l.startswith('OK SAY'):
                break
        lat.append(time.time() - t0)
        time.sleep(0.01)
    t.join()
    mr = rss(S.p.pid)
    l = a.readline(20)
    while not l.startswith('OK PUT'):
        l = a.readline(20)
    assert max(lat) < 0.2, lat
    assert hashlib.md5(open(f'{S.dir}/r/big.bin', 'rb').read()).digest() == hashlib.md5(data).digest()
    # download by b while c chats; b reads slowly
    b.cmd('GET r big.bin')
    lat = []
    for k in range(10):
        t0 = time.time()
        c.cmd(f'SAY r n{k}')
        while True:
            l = c.readline(5)
            if l.startswith('OK SAY'):
                break
        lat.append(time.time() - t0)
    assert max(lat) < 0.2, lat
    got, other = b.get_file('r', 'big.bin', 60)
    assert got == data
    print(f'big transfer ok (master rss {mr} kB)')
    rc, _, _ = S.stop()
    assert rc == 0


def test_get_with_events_between():
    S = Server(w=1, t=2, q=8, o=262144)
    a, b = setup(S, 2, room='r')
    data = os.urandom(3 * 65536 + 17)
    a.send(f'PUT r f {len(data)}\n'.encode() + data)
    a.expect('OK PUT r f'); a.readline(); b.readline()
    b.cmd('GET r f')
    for k in range(30):
        a.cmd(f'SAY r k{k}')
    got, other = b.get_file('r', 'f')
    assert got == data
    print('get with events ok', len(other))
    S.stop()


def test_download_survives_delete():
    S = Server(w=2, o=262144)
    a, b = setup(S, 2, room='r')
    data = os.urandom(5 * 1024 * 1024)
    a.send(f'PUT r f {len(data)}\n'.encode() + data)
    while not a.readline(10).startswith('OK PUT'): pass
    b.readline()
    b.cmd('GET r f')
    l = b.readline(); assert l.startswith('DATA'), l
    first = b.readbytes(int(l.split()[4]))
    os.kill(S.pids[0], signal.SIGKILL)
    l = S.readline(5); assert l.startswith('WORKER 0'), l
    time.sleep(0.2)
    assert not os.path.exists(f'{S.dir}/r/f')
    rest, other = b.get_file('r', 'f', 30, start=len(first))
    # first chunk already consumed
    assert first + rest == data
    assert 'RESET r' in other, other
    print('download survives delete ok')
    S.stop()


if __name__ == '__main__':
    tests = [v for k, v in list(globals().items()) if k.startswith('test_')]
    sel = sys.argv[1:]
    for t in tests:
        if not sel or t.__name__ in sel:
            t()

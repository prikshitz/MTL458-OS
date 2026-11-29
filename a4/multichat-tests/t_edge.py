import os, signal, time, sys, socket, struct, subprocess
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


def test_parsing():
    S = Server(w=2)
    a = S.client()
    a.cmd('NICK'); a.expect('ERR NICK invalid')
    a.cmd('NICK a b'); a.expect('ERR NICK invalid')
    a.cmd('NICK abcdefghijklmnopq'); a.expect('ERR NICK invalid')
    a.cmd('NICK a-b'); a.expect('ERR NICK invalid')
    a.cmd('NICK '); a.expect('ERR NICK invalid')
    a.cmd('JOIN r'); a.expect('ERR JOIN not_registered')
    a.cmd('TELL x y'); a.expect('ERR TELL not_registered')
    a.cmd('GET r f'); a.expect('ERR GET not_registered')
    a.cmd('LEAVE'); a.expect('ERR LEAVE not_registered')
    a.cmd('NICK abcdefghijklmnop'); a.expect('OK NICK')
    a.cmd('NICK x!'); a.expect('ERR NICK invalid')
    a.cmd('NICK other'); a.expect('ERR NICK already_registered')
    a.cmd('NICK abcdefghijklmnop'); a.expect('ERR NICK already_registered')
    a.cmd('JOIN'); a.expect('ERR JOIN invalid')
    a.cmd('JOIN r r'); a.expect('ERR JOIN invalid')
    a.cmd('JOIN r '); a.expect('ERR JOIN invalid')
    a.cmd('JOIN  r'); a.expect('ERR JOIN invalid')
    a.cmd('LEAVE r'); a.expect('ERR LEAVE not_member')
    a.cmd('SAY r'); a.expect('ERR SAY invalid')
    a.cmd('SAY r '); a.expect('ERR SAY invalid')
    a.cmd('SAY r hi'); a.expect('ERR SAY not_member')
    a.cmd('JOIN r'); a.expect('OK JOIN r 0'); a.expect('EVENT r 1 JOIN abcdefghijklmnop')
    a.cmd('JOIN r'); a.expect('ERR JOIN already_member')
    a.cmd('SAY r  two  spaces '); a.expect('OK SAY r 2'); a.expect('EVENT r 2 MSG abcdefghijklmnop  two  spaces ')
    a.cmd('SAY r ' + 'x' * 16000); a.expect('OK SAY r 3'); assert a.readline().endswith('x' * 16000)
    a.cmd('SAY r ' + 'x' * 16001); a.expect('ERR SAY invalid')
    a.cmd('TELL abcdefghijklmnop me'); a.expect('OK TELL'); a.expect('PRIV abcdefghijklmnop me')
    a.cmd('TELL nobody hi'); a.expect('ERR TELL no_such_user')
    a.cmd('TELL bad! hi'); a.expect('ERR TELL invalid')
    a.cmd('TELL nobody'); a.expect('ERR TELL invalid')
    a.cmd('TELL nobody ' + 'y' * 16001); a.expect('ERR TELL invalid')
    a.cmd('LEAVE r'); a.expect('OK LEAVE r'); a.expect('EVENT r 4 LEAVE abcdefghijklmnop')
    a.cmd('LEAVE r'); a.expect('ERR LEAVE not_member')
    a.cmd('SAY r hi'); a.expect('ERR SAY not_member')
    a.cmd('GET r f'); a.expect('ERR GET not_member')
    a.cmd('GET r .f'); a.expect('ERR GET invalid')
    a.cmd('GET r ' + 'f' * 33); a.expect('ERR GET invalid')
    a.cmd('Join r'); a.expect('ERR ? unknown')
    a.cmd(' JOIN r'); a.expect('ERR ? unknown')
    a.cmd('JOIN r\r'); a.expect('ERR JOIN invalid')
    a.cmd('QUIT '); a.expect('ERR QUIT invalid')
    print('parsing ok')
    S.stop()


def test_byte_by_byte_and_pipelined():
    S = Server(w=2)
    a = S.client()
    for ch in 'NICK a\nJOIN r\nSAY r hello there\n':
        a.send(ch); time.sleep(0.002)
    a.expect('OK NICK'); a.expect('OK JOIN r 0'); a.expect('EVENT r 1 JOIN a')
    a.expect('OK SAY r 2'); a.expect('EVENT r 2 MSG a hello there')
    # pipelined: many commands in one write
    cmds = ''.join(f'SAY r m{i}\nJOIN q{i}\nTELL a t{i}\n' for i in range(50))
    a.send(cmds)
    seq = 3
    for i in range(50):
        a.expect(f'OK SAY r {seq}'); a.expect(f'EVENT r {seq} MSG a m{i}'); seq += 1
        l = a.readline(); assert l.startswith(f'OK JOIN q{i} '), l
        a.expect(f'EVENT q{i} 1 JOIN a')
        a.expect('OK TELL'); a.expect(f'PRIV a t{i}')
    print('byte-by-byte & pipelined ok')
    S.stop()


def test_room_assignment():
    S = Server(w=3)
    a, = setup(S, 1)
    exp = [0, 1, 2, 0, 1, 2, 0]
    for i, e in enumerate(exp):
        a.cmd(f'JOIN r{i}'); a.expect(f'OK JOIN r{i} {e}'); a.readline()
    print('room assignment ok')
    S.stop()


def test_long_line():
    S = Server(w=1)
    a, b = setup(S, 2, room='r')
    # exactly 16384 bytes including newline: not disconnected (invalid text length though)
    a.cmd('SAY r ' + 'x' * (16384 - 7)); a.expect('ERR SAY invalid')
    a.cmd('SAY r ok'); a.expect('OK SAY r 3'); a.readline(); b.readline()
    # previous complete commands are carried out, then disconnect
    a.send('SAY r before\n' + 'y' * 16384 + '\nSAY r after\n')
    a.expect('OK SAY r 4'); a.expect('EVENT r 4 MSG u0 before')
    assert a.eof()
    b.expect('EVENT r 4 MSG u0 before'); b.expect('EVENT r 5 LEAVE u0'); b.nothing()
    # name freed
    c = S.client(); c.cmd('NICK u0'); c.expect('OK NICK')
    print('long line ok')
    S.stop()


def test_close_with_pending():
    S = Server(w=2, s=100)
    a, b = setup(S, 2, room='r')
    a.send('SAY r one\nSAY r two\nJOIN z\nSAY z three\n')
    a.s.close()
    b.expect('EVENT r 3 MSG u0 one', 2); b.expect('EVENT r 4 MSG u0 two', 2); b.expect('EVENT r 5 LEAVE u0', 2)
    # name stays taken until carried out
    print('close with pending ok')
    # RST close
    c = S.client(); c.cmd('NICK c'); c.expect('OK NICK'); c.cmd('JOIN r'); c.readline(); c.readline(); b.readline()
    c.cmd('SAY r a')
    time.sleep(0.05)
    c.s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
    c.send('SAY r b\nSAY r c\n')
    c.s.close()  # RST (unread data in buffer)
    got = [b.readline(2) for _ in range(4)]
    assert got == ['EVENT r 7 MSG c a', 'EVENT r 8 MSG c b', 'EVENT r 9 MSG c c', 'EVENT r 10 LEAVE c'], got
    print('rst close ok')
    S.stop()


def test_name_taken_while_closing():
    S = Server(w=2)
    a, = setup(S, 1, room='r')
    os.kill(S.pids[0], signal.SIGSTOP)
    a.send('SAY r x\n'); a.s.shutdown(socket.SHUT_WR)
    time.sleep(0.2)
    b = S.client(); b.cmd('NICK u0'); b.expect('ERR NICK taken')
    os.kill(S.pids[0], signal.SIGCONT)
    a.expect('OK SAY r 2'); a.expect('EVENT r 2 MSG u0 x'); assert a.eof()
    time.sleep(0.1)
    b.cmd('NICK u0'); b.expect('OK NICK')
    print('name taken while closing ok')
    S.stop()


def test_get_serializes():
    S = Server(w=1, o=262144)
    a, = setup(S, 1, room='r')
    data = os.urandom(2 * 1024 * 1024 + 5)
    a.send(f'PUT r f {len(data)}\n'.encode() + data)
    a.expect('OK PUT r f'); a.readline()
    a.send('GET r f\nSAY r after\n')
    got, other = a.get_file('r', 'f')
    assert got == data and other == [], other
    a.expect('OK SAY r 3'); a.expect('EVENT r 3 MSG u0 after')
    print('get serializes ok')
    S.stop()


def test_shutdown_download_completes():
    S = Server(w=1, o=262144)
    a, b = setup(S, 2, room='r')
    data = os.urandom(4 * 1024 * 1024)
    a.send(f'PUT r f {len(data)}\n'.encode() + data)
    a.expect('OK PUT r f'); a.readline(); b.readline()
    b.cmd('GET r f')
    time.sleep(0.2)
    S.p.send_signal(signal.SIGINT)
    a.expect('BYE')
    got, other = b.get_file('r', 'f')
    assert got == data
    b.expect('BYE'); assert b.eof()
    assert S.p.wait(10) == 0
    print('shutdown download completes ok')


def test_shutdown_inflight():
    S = Server(w=2, t=2, q=4, s=500)
    a, b = setup(S, 2, room='r')
    a.cmd('SAY r slow')
    time.sleep(0.1)
    S.p.send_signal(signal.SIGINT)
    time.sleep(0.05)
    S.p.send_signal(signal.SIGTERM)  # second signal ignored
    a.expect('OK SAY r 3', 3); a.expect('EVENT r 3 MSG u0 slow'); a.expect('BYE'); assert a.eof()
    b.expect('EVENT r 3 MSG u0 slow'); b.expect('BYE'); assert b.eof()
    assert S.p.wait(10) == 0
    print('shutdown inflight ok')


def test_shutdown_unpassed_no_reply():
    S = Server(w=2, t=1, q=1)
    a, b = setup(S, 2, room='r')
    os.kill(S.pids[0], signal.SIGSTOP)
    text = 'q' * 16000
    a.cmd(f'SAY r {text}')
    # fill the backlog with b's commands; some are held in master (not passed)
    others = setup(S, 100, prefix='m')
    for c in others:
        c.cmd(f'SAY r {text}')
    time.sleep(0.5)
    S.p.send_signal(signal.SIGINT)
    replies = 0
    for c in others:
        l = c.readline(10)
        if l != 'BYE':
            assert l == 'ERR SAY not_member', l
            replies += 1
            while l != 'BYE':
                l = c.readline(10)
                assert l is not None
        assert c.eof()
    assert S.p.wait(10) == 0
    assert replies < 100
    print(f'shutdown unpassed ok ({replies} of 100 passed)')


def test_signal_before_ready():
    port = next_port()
    d = f'/tmp/mcstore_{port}'; os.makedirs(d, exist_ok=True)
    p = subprocess.Popen([BIN, '-p', str(port), '-w', '16', '-t', '32', '-q', '8', '-o', '262144', '-d', d],
                         stdout=subprocess.PIPE)
    time.sleep(float(os.environ.get('SIGDELAY', '0.004')))
    p.send_signal(signal.SIGINT)
    rc = p.wait(10)
    time.sleep(0.2)
    out = subprocess.run(['pgrep', '-f', f'-p {port} '], capture_output=True, text=True).stdout
    assert rc == 0 and not out.strip(), (rc, out)
    print('signal before ready ok', p.stdout.read().decode().count('\n'))


def test_idle_cpu():
    S = Server(w=4, t=8)
    a, = setup(S, 1, room='r')
    pids = [S.p.pid] + list(S.pids.values())

    def cpu(pid):
        f = open(f'/proc/{pid}/stat').read().split(')')[1].split()
        return int(f[11]) + int(f[12])
    before = [cpu(p) for p in pids]
    time.sleep(2)
    after = [cpu(p) for p in pids]
    d = [x - y for x, y in zip(after, before)]
    assert max(d) <= 1, d
    print('idle cpu ok', d)
    S.stop()


def test_overflow_with_inflight():
    """Client disconnected for output overflow while its own command is in progress."""
    S = Server(w=2, o=262144, s=300)
    a, b = setup(S, 2, room='r')
    b.s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
    b.cmd('JOIN other')
    l = b.readline(); assert l.startswith('OK JOIN other'), l
    b.readline()
    b.cmd('SAY other slow')  # in flight for 300ms
    t = 'w' * 15000
    leave = False
    for k in range(3000):
        a.cmd(f'SAY r {t}')
        while True:  # a reads its own replies, so only b falls behind
            l = a.readline(10)
            assert l is not None
            if l.endswith('LEAVE u1'):
                leave = True
            if l.startswith('OK SAY'):
                break
        if leave:
            break
    assert leave, 'slow client was never disconnected'
    print('overflow with inflight ok')
    S.stop()


if __name__ == '__main__':
    tests = [v for k, v in list(globals().items()) if k.startswith('test_')]
    sel = sys.argv[1:]
    for t in tests:
        if not sel or t.__name__ in sel:
            t()

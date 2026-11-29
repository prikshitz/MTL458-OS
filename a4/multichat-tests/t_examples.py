import os, signal, time, sys
from mc import *


def test_part1():
    S = Server(w=2, t=4, q=64)
    a = S.client(); b = S.client()
    a.cmd('NICK alice'); a.expect('OK NICK')
    b.cmd('NICK alice'); b.expect('ERR NICK taken')
    b.cmd('NICK bob'); b.expect('OK NICK')
    a.cmd('JOIN general'); a.expect('OK JOIN general 0'); a.expect('EVENT general 1 JOIN alice')
    b.cmd('JOIN general'); b.expect('OK JOIN general 0')
    a.expect('EVENT general 2 JOIN bob'); b.expect('EVENT general 2 JOIN bob')
    b.cmd('JOIN music'); b.expect('OK JOIN music 1'); b.expect('EVENT music 1 JOIN bob')
    a.cmd('SAY general hi bob'); a.expect('OK SAY general 3'); a.expect('EVENT general 3 MSG alice hi bob')
    b.expect('EVENT general 3 MSG alice hi bob')
    a.cmd('SAY music hello'); a.expect('ERR SAY not_member')
    b.cmd('TELL alice see you'); b.expect('OK TELL')
    a.expect('PRIV bob see you')
    a.cmd('QUIT'); a.expect('OK QUIT')
    assert a.eof()
    b.expect('EVENT general 4 LEAVE alice')
    b.nothing()
    rc, rest, err = S.stop()
    assert rc == 0, rc
    b.expect('BYE')
    assert b.eof()
    print('part1 ok')


def test_part3():
    S = Server(w=2, t=4, q=64)
    a = S.client(); b = S.client()
    a.cmd('NICK alice'); a.expect('OK NICK')
    a.cmd('JOIN general'); a.expect('OK JOIN general 0'); a.expect('EVENT general 1 JOIN alice')
    b.cmd('NICK bob'); b.expect('OK NICK')
    b.cmd('JOIN general'); b.expect('OK JOIN general 0')
    a.expect('EVENT general 2 JOIN bob'); b.expect('EVENT general 2 JOIN bob')
    a.send('PUT general notes.txt 12\nhello world\n')
    a.expect('OK PUT general notes.txt'); a.expect('EVENT general 3 FILE alice notes.txt 12')
    b.expect('EVENT general 3 FILE alice notes.txt 12')
    b.cmd('GET general notes.txt')
    data, other = b.get_file('general', 'notes.txt')
    assert data == b'hello world\n' and not other
    a.send('PUT general notes.txt 3\nhi\n')
    a.expect('ERR PUT exists')
    assert open(f'{S.dir}/general/notes.txt', 'rb').read() == b'hello world\n'
    assert os.listdir(f'{S.dir}/general') == ['notes.txt'], os.listdir(f'{S.dir}/general')
    rc, _, _ = S.stop()
    assert rc == 0
    assert os.listdir(f'{S.dir}/general') == ['notes.txt']
    print('part3 ok')


def test_part5():
    S = Server(w=2, t=4, q=64)
    a = S.client()
    a.cmd('NICK alice'); a.expect('OK NICK')
    a.cmd('JOIN general'); a.expect('OK JOIN general 0'); a.expect('EVENT general 1 JOIN alice')
    a.cmd('JOIN music'); a.expect('OK JOIN music 1'); a.expect('EVENT music 1 JOIN alice')
    old = S.pids[0]
    os.kill(old, signal.SIGKILL)
    l = S.readline(5)
    assert l.startswith('WORKER 0 ') and int(l.split()[2]) != old, l
    a.expect('RESET general')
    a.cmd('JOIN general'); a.expect('OK JOIN general 0'); a.expect('EVENT general 1 JOIN alice')
    a.cmd('SAY music still'); a.expect('OK SAY music 2'); a.expect('EVENT music 2 MSG alice still')
    # no zombie
    time.sleep(0.2)
    st = open(f'/proc/{old}/stat').read() if os.path.exists(f'/proc/{old}') else ''
    assert not st, 'old worker still exists: ' + st
    rc, _, _ = S.stop()
    assert rc == 0
    print('part5 ok')


def test_fds():
    S = Server(w=3, t=2, q=4)
    for wid, pid in S.pids.items():
        f = fds_of(pid)
        assert f == [0, 1, 2] + f[3:] and len(f) == 5, (wid, f)
    a = S.client(); a.cmd('NICK a'); a.expect('OK NICK')
    a.cmd('JOIN r'); a.expect('OK JOIN r 0'); a.expect('EVENT r 1 JOIN a')
    for wid, pid in S.pids.items():
        assert len(fds_of(pid)) == 5
    mfd = len(fds_of(S.p.pid))
    cs = [S.client() for _ in range(20)]
    time.sleep(0.2)
    assert len(fds_of(S.p.pid)) == mfd + 20
    for c in cs: c.close()
    time.sleep(0.3)
    assert len(fds_of(S.p.pid)) == mfd, (fds_of(S.p.pid), mfd)
    rc, _, _ = S.stop()
    assert rc == 0
    print('fds ok')


def test_shutdown_procs():
    S = Server(w=4, t=2, q=4)
    pids = list(S.pids.values())
    a = S.client()
    rc, _, _ = S.stop(signal.SIGTERM)
    assert rc == 0
    a.expect('BYE'); assert a.eof()
    time.sleep(0.1)
    for p in pids:
        assert not os.path.exists(f'/proc/{p}'), p
    print('shutdown procs ok')


def test_worker_ignores_int():
    S = Server(w=2)
    os.kill(S.pids[0], signal.SIGINT); os.kill(S.pids[1], signal.SIGTERM)
    time.sleep(0.2)
    a = S.client(); a.cmd('NICK a'); a.expect('OK NICK')
    a.cmd('JOIN x'); a.expect('OK JOIN x 0'); a.expect('EVENT x 1 JOIN a')
    assert S.readline(0.3) is None
    rc, _, _ = S.stop()
    assert rc == 0
    print('worker ignores INT/TERM ok')


def test_master_killed():
    S = Server(w=3)
    pids = list(S.pids.values())
    os.kill(S.pids[1], signal.SIGSTOP)
    S.p.kill(); S.p.wait()
    time.sleep(0.5)
    for p in [S.pids[0], S.pids[2]]:
        assert not os.path.exists(f'/proc/{p}') or 'Z' in open(f'/proc/{p}/stat').read().split()[2], p
    os.kill(S.pids[1], signal.SIGCONT)
    time.sleep(0.5)
    for p in pids:
        ok = not os.path.exists(f'/proc/{p}')
        if not ok:
            st = open(f'/proc/{p}/stat').read().split()[2]
            ok = st == 'Z'
        assert ok, p
    print('master killed ok')


if __name__ == '__main__':
    tests = [v for k, v in list(globals().items()) if k.startswith('test_')]
    sel = sys.argv[1:]
    for t in tests:
        if not sel or t.__name__ in sel:
            t()

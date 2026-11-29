import os, signal, time, sys, threading, random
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


def test_kill_during_delay():
    S = Server(w=2, t=4, s=500)
    cs = setup(S, 4, room='r')
    x = S.client(); x.cmd('NICK x'); x.expect('OK NICK'); x.cmd('JOIN s'); x.expect('OK JOIN s 1'); x.readline()
    for i, c in enumerate(cs):
        c.cmd(f'SAY r m{i}')
    x.cmd('SAY s other')
    time.sleep(0.1)
    os.kill(S.pids[0], signal.SIGKILL)
    for c in cs:
        c.expect('RESET r'); c.expect('ERR SAY failed')
    x.expect('OK SAY s 2'); x.expect('EVENT s 2 MSG x other')
    l = S.readline(5); assert l.startswith('WORKER 0')
    print('kill during delay ok')
    S.stop()


def test_kill_during_shutdown():
    S = Server(w=2, t=2, s=800)
    a, b = setup(S, 2, room='r')
    c = S.client(); c.cmd('NICK c'); c.expect('OK NICK'); c.cmd('JOIN s'); c.expect('OK JOIN s 1'); c.readline()
    a.cmd('SAY r hello')
    c.cmd('SAY s fine')
    time.sleep(0.1)
    S.p.send_signal(signal.SIGINT)
    time.sleep(0.1)
    os.kill(S.pids[0], signal.SIGKILL)
    a.expect('RESET r'); a.expect('ERR SAY failed'); a.expect('BYE'); assert a.eof()
    b.expect('RESET r'); b.expect('BYE'); assert b.eof()
    c.expect('OK SAY s 2'); c.expect('EVENT s 2 MSG c fine'); c.expect('BYE')
    assert S.p.wait(10) == 0
    assert S.readline(0.5) is None  # no new WORKER line
    print('kill during shutdown ok')


def test_upload_fds():
    S = Server(w=1)
    a, = setup(S, 1, room='r')
    a.send('PUT r f 100\n' + 'x' * 10)
    time.sleep(0.2)
    n = len(fds_of(S.pids[0]))
    assert n == 6, n
    a.send('x' * 90); a.expect('OK PUT r f'); a.expect('EVENT r 2 FILE u0 f 100')
    time.sleep(0.1)
    assert len(fds_of(S.pids[0])) == 5
    os.kill(S.pids[0], signal.SIGKILL)
    l = S.readline(5); pid = int(l.split()[2])
    a.expect('RESET r')
    assert len(fds_of(pid)) == 5, fds_of(pid)
    assert os.listdir(f'{S.dir}/r') == []
    print('upload fds ok')
    S.stop()


def test_crash_stress():
    S = Server(w=3, t=3, q=4, s=2)
    N = 12
    cs = setup(S, N)
    stop = [False]
    errs = []

    def run(i):
        c = cs[i]
        rnd = random.Random(i)
        member = set()
        try:
            while not stop[0]:
                r = 'r%d' % rnd.randrange(6)
                if r in member and rnd.random() < 0.7:
                    c.cmd(f'SAY {r} hi')
                elif r in member:
                    c.cmd(f'LEAVE {r}')
                else:
                    c.cmd(f'JOIN {r}')
                while True:
                    l = c.readline(10)
                    assert l is not None, 'timeout'
                    p = l.split()
                    if p[0] == 'RESET':
                        member.discard(p[1]); continue
                    if p[0] == 'EVENT':
                        assert p[1] in member or (p[3] in ('JOIN', 'LEAVE') and p[4] == f'u{i}'), (i, l, member)
                        continue
                    if p[0] in ('OK', 'ERR'):
                        if p[0] == 'OK' and p[1] == 'JOIN': member.add(p[2])
                        if p[0] == 'OK' and p[1] == 'LEAVE': member.discard(p[2])
                        if p[0] == 'ERR':
                            assert p[2] in ('failed', 'already_member', 'not_member'), l
                        break
        except Exception as e:
            errs.append((i, repr(e)))

    ths = [threading.Thread(target=run, args=(i,)) for i in range(N)]
    for t in ths: t.start()
    kills = 0
    for k in range(15):
        time.sleep(0.2)
        wid = random.randrange(3)
        os.kill(S.pids[wid], signal.SIGKILL)
        kills += 1
        while True:
            l = S.readline(5)
            assert l is not None
            if l.startswith(f'WORKER {wid} '):
                S.pids[wid] = int(l.split()[2]); break
    stop[0] = True
    for t in ths: t.join()
    assert not errs, errs
    time.sleep(0.2)
    # no zombies
    out = os.popen(f'ps -o stat= --ppid {S.p.pid}').read().split()
    assert all('Z' not in s for s in out), out
    assert len(out) == 3, out
    rc, _, _ = S.stop()
    assert rc == 0
    print(f'crash stress ok ({kills} kills)')


def test_many_clients():
    S = Server(w=4, t=4, q=16)
    cs = setup(S, 300)
    for i, c in enumerate(cs):
        c.cmd(f'JOIN g{i % 10}')
    for i, c in enumerate(cs):
        l = c.readline(10); assert l.startswith(f'OK JOIN g{i % 10}'), l
    time.sleep(0.5)
    for c in cs:
        while c.readline(0.01): pass
    cs[0].cmd('SAY g0 broadcast')
    cs[0].expect('OK SAY g0 31')
    for i in range(0, 300, 10):
        cs[i].expect('EVENT g0 31 MSG u0 broadcast')
    for c in cs: c.close()
    time.sleep(0.5)
    rc, _, _ = S.stop()
    assert rc == 0
    print('many clients ok')


if __name__ == '__main__':
    tests = [v for k, v in list(globals().items()) if k.startswith('test_')]
    sel = sys.argv[1:]
    for t in tests:
        if not sel or t.__name__ in sel:
            t()

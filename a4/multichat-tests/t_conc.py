import os, signal, time, sys, threading, random
from mc import *


def setup(S, n, prefix='u'):
    cs = []
    for i in range(n):
        c = S.client(); c.cmd(f'NICK {prefix}{i}'); c.expect('OK NICK'); cs.append(c)
    return cs


def test_delay_parallel_rooms():
    S = Server(w=2, t=4, q=64, s=100)
    cs = setup(S, 8)
    # rooms r0..r7 alternate workers 0,1 -> 4 rooms per worker = T
    for i, c in enumerate(cs):
        c.cmd(f'JOIN r{i}'); l = c.readline(); assert l == f'OK JOIN r{i} {i % 2}', l; c.expect(f'EVENT r{i} 1 JOIN u{i}')
    t0 = time.time()
    for i, c in enumerate(cs):
        c.cmd(f'SAY r{i} hello')
    for i, c in enumerate(cs):
        c.expect(f'OK SAY r{i} 2', 3)
    dt = time.time() - t0
    assert dt < 0.25, dt
    print(f'delay parallel rooms ok ({dt*1000:.0f} ms)')
    S.stop()


def test_delay_same_room_order():
    S = Server(w=1, t=8, q=64, s=50)
    cs = setup(S, 6)
    for i, c in enumerate(cs):
        c.cmd('JOIN room')
        c.expect('OK JOIN room 0')
        c.expect(f'EVENT room {i + 1} JOIN u{i}')
        for j in range(i):
            cs[j].expect(f'EVENT room {i + 1} JOIN u{i}')
    t0 = time.time()
    for i, c in enumerate(cs):
        c.cmd(f'SAY room m{i}')
    got = [[] for _ in cs]
    seqs = {}
    for i, c in enumerate(cs):
        lines = [c.readline(3) for _ in range(7)]
        assert None not in lines, lines
        ok = [l for l in lines if l.startswith('OK SAY')]
        assert len(ok) == 1
        mys = int(ok[0].split()[3])
        ev = [l for l in lines if l.startswith('EVENT')]
        nums = [int(l.split()[2]) for l in ev]
        assert nums == sorted(nums) == list(range(7, 13)), nums
        # reply before own event
        assert lines.index(ok[0]) < lines.index(f'EVENT room {mys} MSG u{i} m{i}')
        got[i] = ev
    assert all(g == got[0] for g in got)
    dt = time.time() - t0
    assert dt < 0.2, dt
    print(f'same room delay ok ({dt*1000:.0f} ms)')
    S.stop()


def test_stress_order():
    """Many clients concurrently JOIN/SAY/LEAVE in shared rooms; check consistency."""
    S = Server(w=3, t=4, q=8, s=5)
    N = 24
    ROOMS = ['a', 'b', 'c', 'd']
    cs = setup(S, N)
    logs = [[] for _ in range(N)]
    errs = []

    def run(i):
        c = cs[i]
        rnd = random.Random(i)
        member = set()
        try:
            for k in range(60):
                r = rnd.choice(ROOMS)
                op = rnd.random()
                if r not in member or op < 0.15:
                    if r in member:
                        cmd = f'LEAVE {r}'; want = f'OK LEAVE {r}'
                    else:
                        cmd = f'JOIN {r}'; want = f'OK JOIN {r}'
                else:
                    cmd = f'SAY {r} x{i}_{k}'; want = f'OK SAY {r}'
                c.cmd(cmd)
                while True:
                    l = c.readline(10)
                    assert l is not None, 'timeout'
                    logs[i].append(l)
                    if l.startswith('OK ') or l.startswith('ERR '):
                        assert l.startswith(want), (cmd, l)
                        break
                if cmd.startswith('JOIN'): member.add(r)
                if cmd.startswith('LEAVE'): member.discard(r)
            c.cmd('QUIT')
            while True:
                l = c.readline(10)
                assert l is not None
                logs[i].append(l)
                if l == 'OK QUIT':
                    break
            assert c.eof()
        except Exception as e:
            errs.append((i, repr(e)))

    ths = [threading.Thread(target=run, args=(i,)) for i in range(N)]
    for t in ths: t.start()
    for t in ths: t.join()
    assert not errs, errs[:3]
    # analysis
    canon = {}
    for i in range(N):
        cur = {}  # room -> last seq seen while member
        inroom = set()
        pending_join = None
        for l in logs[i]:
            p = l.split(' ')
            if p[0] == 'EVENT':
                r, seq = p[1], int(p[2])
                key = (r, seq)
                body = ' '.join(p[3:])
                if key in canon:
                    assert canon[key] == body, (key, canon[key], body)
                else:
                    canon[key] = body
                if p[3] == 'JOIN' and p[4] == f'u{i}':
                    assert r not in inroom
                    inroom.add(r); cur[r] = seq
                    continue
                assert r in inroom, (i, l)
                assert seq == cur[r] + 1, (i, l, cur[r])
                cur[r] = seq
                if p[3] == 'LEAVE' and p[4] == f'u{i}':
                    inroom.discard(r)
    print(f'stress order ok ({len(canon)} events)')
    rc, _, _ = S.stop()
    assert rc == 0


def test_reply_before_other_cmd():
    """If A's reply arrives before B sends, A's event has the smaller number."""
    S = Server(w=2, t=4, q=64, s=20)
    a, b = setup(S, 2)
    for c in (a, b):
        c.cmd('JOIN r'); c.readline(); c.readline()
    a.readline()
    for k in range(20):
        a.cmd(f'SAY r a{k}')
        while True:
            l = a.readline()
            if l.startswith('OK SAY'):
                sa = int(l.split()[3]); break
        b.cmd(f'SAY r b{k}')
        while True:
            l = b.readline()
            if l.startswith('OK SAY'):
                sb = int(l.split()[3]); break
        assert sa < sb
    print('reply ordering ok')
    S.stop()


if __name__ == '__main__':
    tests = [v for k, v in list(globals().items()) if k.startswith('test_')]
    sel = sys.argv[1:]
    for t in tests:
        if not sel or t.__name__ in sel:
            t()

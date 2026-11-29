# MultiChat tests

Requirements: Linux (or WSL), gcc, Python 3.9+. Run everything from this folder.
On WSL, copy the folder into your Linux home first (`cp -r multichat-tests ~/ && cd ~/multichat-tests`):
tests under /mnt/c are slow and the timing tests can fail there.

## 1. Build
    gcc -std=c17 -O2 -pthread a4.c -o multichat-server

## 2. Scenario tests (exact expected output)
Each file in `scenarios/` (hand-written) and `random/` (generated) lists the commands and,
indented under each command, the exact lines every client must receive.

    python3 scen.py run scenarios/*.txt          # 8 hand-written scenarios (incl. handout examples)
    python3 scen.py run random/*.txt             # 100 random scenarios (150-600 steps each)
    python3 scen.py run -v scenarios/06_files.txt   # print every step as it passes

On failure it prints the step, the expected line and the line actually received, e.g.

    FAIL random/random_017.txt
      random_017.txt: step 42: c3> SAY music hello
      c3 expected: OK SAY music 5
      c3 got     : ERR SAY not_member

Open the .txt file and go to that step to see the whole story leading up to it.

## 3. Make more random tests
    python3 scen.py gen --seed 1234 --steps 400 > my_test.txt     # write one (with expected output)
    python3 scen.py fuzz --count 200 --steps 300                   # generate + run 200, seeds 1..200
    python3 scen.py fuzz --start 5000 --count 500                  # other seeds
Failing scenarios from `fuzz` are saved as failed_seed_N.txt; rerun one with `scen.py run`.

## 4. Stress / timing / crash tests (pass/fail, no expected file)
    ./run_tests.sh                   # all 6 suites below (about 5 minutes)
    ./run_tests.sh t_edge t_files    # some suites
    TSAN=1 ./run_tests.sh            # ThreadSanitizer build, reports data races
    python3 t_crash.py test_crash_stress   # one test (uses ./multichat-server)

| suite | covers |
|---|---|
| t_examples | handout examples, fds of workers/master, shutdown, workers ignore INT/TERM, master killed |
| t_conc | -s delay parallelism, same-room ordering, random concurrent stress, reply ordering |
| t_files | PUT errors (incl. 256 MiB+1 too_large), busy, cancel, 60 MB transfers, GET during events |
| t_edge | parsing, byte-by-byte input, pipelining, long lines, close/reset with pending commands, shutdown cases, idle CPU |
| t_back | slow readers, output limit, paused workers (SIGSTOP), 1 MiB backlog, memory bounds |
| t_crash | SIGKILL during delay/upload/shutdown, repeated kills under load, 300 clients |

## Scenario file format
    # config: -w 2 -t 4 -q 64 -o 1048576 -s 0      server options (runner adds -p and -d)
    c1 connect / c1 close                           open / close a client connection
    c1> NICK alice                                  send a line
    c1> PUT r a.txt 5 |hex=68656c6c6f               PUT line followed by bytes given in hex
    c1> PUT r b.bin 70000 |rand=12:70000            ... followed by 70000 pseudo-random bytes (seed 12)
    c1> !raw 16385                                  send a 16385-byte line (16384 'x' + newline)
    !kill 0                                         SIGKILL worker 0, wait for "WORKER 0 <pid>"
    !shutdown                                       SIGINT the server
      c1< OK NICK                                   a line c1 must receive next
      c1< DATA r a.txt size=5 md5=...               all DATA chunks of a GET joined (chunk sizes are free)
      c1<< EOF                                      server must close c1
      ~any-order                                    lines of this step may arrive in any order per client
      exit 0                                        server exit status after !shutdown
      disk r/a.txt size=5 md5=...                   exact files left in the -d directory (no dot files)

Commands are sent one at a time and each step's output is checked before the next, so the expected
output is exact. Things that only show up under real concurrency (pausing workers, slow readers,
closing with commands still pending) are covered by the suites in section 4 instead.

#!/bin/bash
# Usage:
#   ./run_tests.sh                 # build a4.c and run every suite
#   ./run_tests.sh t_edge t_files  # run only some suites
#   TSAN=1 ./run_tests.sh          # build with ThreadSanitizer and check for races
set -u
cd "$(dirname "$0")"
SRC=${SRC:-a4.c}
if [ "${TSAN:-0}" = "1" ]; then
    gcc -std=c17 -O1 -g -pthread -fsanitize=thread "$SRC" -o multichat-server-tsan || exit 1
    export MCBIN=$PWD/multichat-server-tsan
    echo "Built ThreadSanitizer binary"
else
    gcc -std=c17 -O2 -pthread -Wall -Wextra "$SRC" -o multichat-server || exit 1
    export MCBIN=$PWD/multichat-server
    echo "Built multichat-server"
fi
rm -f /tmp/mcerr_*.log
SUITES=${*:-t_examples t_conc t_files t_edge t_back t_crash}
fail=0
for t in $SUITES; do
    echo "===== $t"
    if ! timeout 900 python3 -u "$t.py"; then
        echo "!!!!! $t FAILED"; fail=1
    fi
done
pkill -f "$MCBIN -p" 2>/dev/null   # leftovers from a failed test
if grep -l "ThreadSanitizer" /tmp/mcerr_*.log 2>/dev/null; then
    echo "!!!!! ThreadSanitizer reported problems (see files above)"; fail=1
fi
rm -rf /tmp/mcstore_*
[ $fail = 0 ] && echo "ALL TESTS PASSED" || echo "SOME TESTS FAILED"
exit $fail

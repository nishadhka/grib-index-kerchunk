#!/bin/bash
# Start the MAM 2024 corpus once MAM 2025 has finished SUCCESSFULLY.
#
#   tmux new-session -d -s chain2024 ./chain_mam2024.sh
#   tmux attach -t chain2024
#
# Waits on the MAM 2025 *supervisor* process, not on build_corpus.py: the
# supervisor sleeps 120 s between retry attempts, so watching build_corpus
# directly would see a gap and fire early.
#
# It refuses to start MAM 2024 unless MAM 2025 left its success marker. If the
# supervisor was killed rather than finishing (which is how the 2026 run died),
# the right move is to finish 2025 first -- so this re-runs the 2025 supervisor,
# which resumes from the commit log, and only then chains onward.
set -u

cd "$(dirname "$(readlink -f "$0")")/../.." || exit 1   # run from ecmwf/ewc-realization

PREV_TAG="ea-swio/v1-49r1-mam2025"
PREV_LOG="build_corpus_ea-swio_v1-49r1-mam2025.log"
MARKER="supervisor: build_corpus exited 0"
CHAIN_LOG=chain_mam2024.log

say() { echo "$(date -u '+%Y-%m-%d %H:%M:%S UTC')  $*" >> "$CHAIN_LOG"; }

say "waiting for MAM 2025 supervisor to finish"
while pgrep -f "run_corpus_supervised.sh $PREV_TAG" > /dev/null; do
    sleep 60
done
say "MAM 2025 supervisor is gone"

# Up to 3 rescue attempts if 2025 did not finish cleanly.
for rescue in 1 2 3; do
    if grep -q "$MARKER" "$PREV_LOG"; then
        say "MAM 2025 completed successfully"
        break
    fi
    say "MAM 2025 has NO success marker (rescue $rescue/3) -- resuming it first"
    ./run_corpus_supervised.sh "$PREV_TAG" 2025-03-01 92
done

if ! grep -q "$MARKER" "$PREV_LOG"; then
    say "ABORT: MAM 2025 still incomplete after 3 rescues; NOT starting MAM 2024"
    exit 1
fi

say "starting MAM 2024: 2024-03-01 +92d"
./run_corpus_supervised.sh ea-swio/v1-49r1-mam2024 2024-03-01 92
rc=$?
say "MAM 2024 supervisor exited $rc"
exit $rc

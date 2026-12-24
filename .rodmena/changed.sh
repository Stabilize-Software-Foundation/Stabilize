set -u
export STABILIZE_TEST_DSN="$DATABASE_URL"
sed -i 's/ORDER BY deliver_at LIMIT/ORDER BY deliver_at, random() LIMIT/' src/stabilize/queue/postgres_claim.py
grep -n 'random()' src/stabilize/queue/postgres_claim.py || exit 1
rc=0
.venv/bin/ruff check src/ tests/ golden_standard_tests/ || rc=1
T="was_waiting_is_not_started or a_join_behind_a_failed_branch or two_terminal_members or leaves_the_choice_open or does_not_take_the_win or order_of_the_cancellations or other_branches_decide"
F="tests/test_mutex_wake.py tests/test_stopped_branches.py tests/test_deferred_choice.py tests/test_restarted_winners.py"
for i in $(seq 40); do
  timeout 300 .venv/bin/python -m pytest -q -n 4 -p no:cacheprovider $F -k "$T" -rfE > /tmp/o.txt 2>&1 || { rc=1; grep -E '^(FAILED|E  )' /tmp/o.txt | cut -c1-400; }
  tail -1 /tmp/o.txt
done
exit $rc

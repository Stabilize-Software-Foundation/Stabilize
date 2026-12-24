set -u
sed -i 's/ORDER BY deliver_at LIMIT/ORDER BY deliver_at, random() LIMIT/' src/stabilize/queue/postgres_claim.py
grep -n 'random()' src/stabilize/queue/postgres_claim.py || exit 1
export STABILIZE_TEST_DSN="$DATABASE_URL" STABILIZE_OLD_RUNNERS="0.33.1=$PWD/.old331/bin/stabilize;0.32.1=$PWD/.old321/bin/stabilize"
export PATH="$PWD/.venv/bin:$PATH"
files=$(ls tests/test_*.py golden_standard_tests/test_*.py | awk -v n="$1" -v of="$2" 'NR % of == n - 1')
rc=0
for pass in 1 2; do
  python -m pytest -q -n 4 --timeout=300 -p no:cacheprovider -rfE $files > /tmp/pass$pass.txt 2>&1 || rc=1
  echo "PASS $pass: $(tail -1 /tmp/pass$pass.txt)"
  grep -E '^(FAILED|ERROR) (tests|golden)' /tmp/pass$pass.txt | cut -c1-600
done
grep -hE '^(E  |tests/.*Error)' /tmp/pass1.txt /tmp/pass2.txt | cut -c1-400 | head -80
exit $rc

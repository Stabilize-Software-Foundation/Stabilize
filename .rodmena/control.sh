set -u
run() { .venv/bin/python -m pytest -q -p no:cacheprovider golden_standard_tests -k sqlite 2>&1 | tail -1; }
X=golden_standard_tests/expected
echo "as expected: $(run)"
for i in $(seq 8); do (timeout 40 sh -c 'while :; do :; done' &) ; done
for i in $(seq 12); do echo "loaded $i: $(run)"; done
sed -i 's/PHASE2A_RETRY_SUCCESS::PHASE2B_TIMEOUT_COMPENSATED/PHASE2B_TIMEOUT_COMPENSATED::PHASE2A_RETRY_SUCCESS/' $X/v2_expected_result.txt
echo "branches swapped, both must pass: $(run)"
sed -i 's/PHASE3_EVENT_RECEIVED::PHASE4_SYNC_GATE_PASSED/PHASE4_SYNC_GATE_PASSED::PHASE3_EVENT_RECEIVED/' $X/v2_expected_result.txt
sed -i 's/BRANCH_A_SUCCESS/BRANCH_X_SUCCESS/' $X/disaster_recovery_expected_result.txt
echo "gate before a branch and a wrong branch, both must fail: $(run)"

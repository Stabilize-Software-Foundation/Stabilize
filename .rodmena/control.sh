set -eu
.venv/bin/python audit/evaluations/check_cancel_order.py 4 25
f=src/stabilize/handlers/complete_workflow.py
sed -i 's/fails = self._should_override_success(execution)/fails = False/' $f
grep -n 'fails = False' $f
.venv/bin/python audit/evaluations/check_cancel_order.py 4 15 > /tmp/o1 2>&1 && r=0 || r=$?
echo "exit $r"
cut -c1-900 /tmp/o1
grep -q "CANCELED instead of TERMINAL" /tmp/o1

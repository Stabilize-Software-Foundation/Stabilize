"""stabilize 0.41.0: the result of a task is dropped, and its workflow stands still, when the lease of its message runs out
while the task executes and the same process gets the message again.

usage: python lost_result.py CONNINFO      (a database in which `stabilize mg-up` has run)
Exit code 1 if the workflow stands still.
"""
import logging
import sys
import time
from datetime import timedelta

import psycopg
from stabilize import (Orchestrator, PostgresQueue, PostgresWorkflowStore, QueueProcessor, StageExecution, Task,
                       TaskExecution, TaskRegistry, TaskResult, Workflow)
from stabilize.queue.processor.config import QueueProcessorConfig

place = sys.argv[1]
logging.basicConfig(level=logging.INFO, format="%(relativeCreated)5d %(threadName)s %(levelname)s %(name)s: %(message)s")
logging.getLogger("stabilize.handlers.run_task.handler").setLevel(logging.DEBUG)
logging.getLogger("bulkman").setLevel(logging.WARNING)
executed = []


class Slow(Task):
    def execute(self, stage):
        executed.append(time.monotonic())
        time.sleep(4)
        return TaskResult.success()


registry = TaskRegistry()
registry.register("slow", Slow)
store = PostgresWorkflowStore(place)
queue = PostgresQueue(place, lock_duration=timedelta(seconds=1))
# No heartbeat stands for one that cannot renew the lease, because the database is away for longer than lock_duration.
processor = QueueProcessor(queue, store=store, task_registry=registry,
                           config=QueueProcessorConfig(max_workers=4, enable_lock_heartbeat=False))
processor.start()
task = TaskExecution.create(name="slow", implementing_class="slow", stage_start=True, stage_end=True)
workflow = Workflow.create(application="lost", name="one", stages=[StageExecution(ref_id="a", type="slow", name="a", tasks=[task])])
Orchestrator(queue, store).start(workflow)
time.sleep(12)
with psycopg.connect(place) as conn:
    status = conn.execute("SELECT status FROM pipeline_executions WHERE id = %s", [workflow.id]).fetchone()[0]
    tasks = conn.execute("SELECT status FROM task_executions WHERE id = %s", [task.id]).fetchone()[0]
    messages = conn.execute("SELECT message_type, attempts FROM queue_messages WHERE payload ->> 'execution_id' = %s", [workflow.id]).fetchall()
    marks = conn.execute("SELECT message_id, handler_type FROM processed_messages WHERE execution_id = %s ORDER BY 1", [workflow.id]).fetchall()
print(f"executed {len(executed)} times, workflow {status}, task {tasks}, messages {messages}, processed {marks}")
processor.stop(timeout=5)
queue.close()
store.close()
sys.exit(status == "RUNNING")

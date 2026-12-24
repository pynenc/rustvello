"""DBOS worker process: ``python dbos_worker.py`` with the ``BENCH_*`` variables set by run.py."""

import bench_tasks

if __name__ == "__main__":
    bench_tasks.serve_dbos()

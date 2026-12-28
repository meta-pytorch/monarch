```python
# myjob.py
from monarch.job import ProcessJob
job = ProcessJob({"hosts": 2})  # two local hosts
```

```bash
monarch apply myjob.job  # module.object
monarch exec hostname    # stream rank 0
monarch exec --all --per-host worker=4 hostname  # per-rank files
monarch kill             # release workers
```

Run `apply` once. Repeat `exec` in the same directory to reuse workers
via `.monarch/job_state.pkl`. Use `monarch context` for multiple jobs.

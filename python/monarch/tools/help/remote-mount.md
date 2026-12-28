```python
job.remote_mount("/home/me/project")  # local → workers, read-only
state = job.state()                    # repeat to refresh edits
```

Requires Linux workers with FUSE. Workers use the mounted `.venv/bin/python`
by default. Pass `python_exe=None` for files only. `job.kill()` unmounts.

```python
job.gather_mount("/tmp/logs", "./logs")  # workers → local, read-only
state = job.state()
```

```bash
tail -f logs/hosts_0/train.log  # one mesh, hosts dimension
```

Requires Linux workers and a macOS or Linux (FUSE) client.
Multiple meshes add `logs/<mesh>/`. `job.kill()` unmounts.

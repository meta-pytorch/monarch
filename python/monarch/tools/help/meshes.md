```python
from monarch.actor import Actor, endpoint, this_host

class Worker(Actor):
    @endpoint
    def square(self, x):
        return x * x

procs = this_host().spawn_procs(per_host={"worker": 4})
try:
    mesh = procs.spawn("workers", Worker)  # one actor per process
    results = mesh.square.call(3).get()    # ValueMesh
    assert mesh.slice(worker=0).square.call_one(3).get() == 9
finally:
    procs.stop().get()
```

Across hosts, replace `this_host()` with e.g. `job.state().trainers`.
Select a single rank with `mesh.flatten("rank").slice(rank=0)`.

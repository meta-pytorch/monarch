```python
from monarch.actor import Actor, endpoint, this_proc

class Counter(Actor):
    def __init__(self):
        self.n = 0

    @endpoint
    def add(self, n):
        self.n += n
        return self.n

c = this_proc().spawn("counter", Counter)
assert c.add.call_one(3).get() == 3
```

Each actor owns its state and handles one call at a time by default.
In async code use `await c.add.call_one(3)`.

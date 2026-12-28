```python
# Given a mesh of actors with an @endpoint method add(n), pick one pattern.
mesh.slice(worker=0).add.call_one(1).get()  # exactly one actor
mesh.add.choose(1).get()                   # one random actor
mesh.add.call(1).get()                     # all → ValueMesh
mesh.add.broadcast(1)                      # all, no reply
for reply in mesh.add.stream(1):           # all, in reply order
    print(reply.get())
```

Use `await` or `.get()` on futures. Dropping a future doesn't cancel the call.

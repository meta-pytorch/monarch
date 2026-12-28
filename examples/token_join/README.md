# Token join examples

Each example pairs two processes that start separately with `accept` and `connect`. One side opens a rendezvous and offers an actor with `accept`. The other side dials the rendezvous's address and offers an actor of its own with `connect`. Each side gets a typed reference to the other's actor. The two examples are mirrors of each other.

- [`late_join`](late_join/README.md): the client dials a running trainer. The trainer opens the rendezvous and offers its probe, and a client that arrives later connects, offering its own root client.
- [`generator_pool`](generator_pool/README.md): the generators dial their client. The client opens the rendezvous and posts one offer per worker before it starts them, and each worker connects, offering its own generator. The client then scatters a batch of prompts across the generators that joined.

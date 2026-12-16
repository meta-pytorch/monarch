# Self-Play RL with Monarch

This package trains Go and chess agents with self-play reinforcement learning
on Monarch actors. Self-play workers search with a native Rust MCTS engine,
replay shards store their games, and a distributed learner trains on replay
batches and publishes new weights over RDMA. Monarch supervision replaces any
failed role while training continues.

The package is maintained in the Monarch repository but is distributed
separately from the core `torchmonarch` package. It uses the installed
`torchmonarch` distribution rather than the Monarch source tree around it.

## Modules

Each top-level source directory has one responsibility. The application
connects the components; the reusable components do not import the
application. Game packages (`go/`, `chess/`) sit on top: they implement the
`Game` interface and own their native engines, presets, and entry points.
Nothing outside a game package imports it, so a new game is a new package.

### `samples/`: shared training data

The source of truth for sample and batch representations shared by self-play,
replay, and training: dense `TrainingBatch` tensors and compact
`PackedTrainingBatch` storage of one game's positions.

[`records.py`](samples/records.py) owns `SampleGameId`, `SampleGame`, and
`SampleInsertBatch`: shared game identities and packed sample collections.
[`transport.py`](samples/transport.py) moves samples over RDMA with one rule:
the RPC caller registers memory, the replay actor does the one-sided read or
write, and the RPC reply is the acknowledgement. Insertion reuses registered
regions, because registration costs about as much as the transfer.

Producers and consumers depend on these types rather than defining separate
sample schemas. Import RDMA support explicitly from `samples.transport`;
the sample schema library does not depend on Monarch.

### `validation/`: field constraints

Validation helpers used by multiple components.
[`validation.py`](validation/validation.py) provides constrained field
annotations and `ValidatedDataclass`. Its inherited `__post_init__` validates
declared constraints at construction, including container elements and
optional fields, using rules cached per class. Plain type annotations do not
trigger runtime type checks. Custom hooks call `super().__post_init__()`
before checking relationships between fields or initializing derived fields.
In-memory configuration objects use this base; persisted records use strict
`msgspec` structs.

This module defines reusable field constraints, not a central collection of
training settings. Each component owns its own configuration.


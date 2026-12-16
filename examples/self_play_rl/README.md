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

### `go/` and `chess/`: game packages

Each game package contains everything specific to one game:

- `game.py` implements `games.base.Game`: rules, action and model-input
  encoding, training augmentation, and predictor and search construction.
  The rules run in the native extension, so search and Python share one
  implementation.
- `src/` is the game's PyO3 extension, built as `<game>._native`, with
  type stubs in `_native.pyi`. It uses the shared `mcts_py` Rust crate.
- `uci_engine.py` (chess) or `gtp_engine.py` (Go) runs a checkpoint as a
  standard engine for external match runners (see [Engines](#engines)).
- `runners/{local,kubernetes}/` hold the game's presets under `configs/`
  and small entry points that call the shared launchers in `launchers/`
  with a default preset or a constructed game.

### `application/`: distributed training

The composition root: the part that creates and connects the other
components. It owns actor meshes, training startup, status collection,
supervision, and recovery policy.

- [`actors/`](application/actors/) wraps the learner, self-play engine,
  and replay shard in Monarch endpoints. It also owns mesh rebinding, the
  client messenger, and the status poller.
- [`training.py`](application/training.py) spawns the role meshes, starts
  training, and replaces a failed role from durable progress.
- [`replay_data_loader.py`](application/replay_data_loader.py) adapts remote
  replay shards to training batches. It handles credit admission, prefetch,
  leader-selected sampling state, and retries after mesh replacement.
  [`replay_pacing.py`](application/replay_pacing.py) is the credit policy that
  limits sample reuse; the learner saves its state in each checkpoint.
- [`recovery.py`](application/recovery.py) selects the checkpoint to resume
  from and owns the retry budget.
- The learner persists frozen CPU checkpoints through `CheckpointStore` in a
  background thread while training continues.
- [`config.py`](application/config.py) defines `RunConfig` and
  `TrainingConfig`. Each Python preset exports a `RunConfig` with concrete job
  and training configuration objects and the `Game` to train. Load only
  trusted presets, because they execute Python code.
- [`benchmarks/`](application/benchmarks/) connects component benchmarks to
  actor meshes and supplies the network/predictor command-line entry point.

### `inference/`: model predictors for search

[`PackedModelPredictor`](inference/predictor.py) turns a trained model into
the callable that native MCTS calls with packed position batches. A game
supplies its packed input layout and GPU pipeline as small hooks. On CUDA, the
predictor captures CUDA graphs for power-of-two batch sizes and for the
maximum batch size when it is built, so search never waits for a capture.
[`executor.py`](inference/executor.py) runs all predictor GPU work, including
graph capture, on one process-wide thread, so a capture never overlaps other
predictor GPU work. Other threads of the process may still use CUDA during a
capture.

### `games/`: the game interface

The shared `Game` interface in [`base.py`](games/base.py): the methods that
generic training and search code calls. A game defines its model, training
input encoding and augmentation, replay tensor layout, predictor, and
self-play engine. Rules methods are part of each concrete game, not of this
interface.

### `mcts/`: the search algorithm

Monte Carlo tree search (MCTS) in Rust: node selection, visit backup, leaf
parallelism, and subtree reuse. `SearchTree` holds one game's tree and the
leaves it is waiting on. Its blocking `search` calls a predictor closure and
`play` keeps the chosen subtree across moves, for the GTP and UCI engines;
each game extension wraps it in a small PyO3 class. Other drivers call
`select` and `apply_prediction` and run predictions themselves. A caller
supplies game rules and predictions through `GameState` and
`ModelPrediction`. This crate has no Python dependency.

### `mcts_engine/`: the self-play engine

Runs many self-play games per worker thread on top of `mcts`, each game a
`SearchTree` driven through `select` and `apply_prediction`. It owns
inference batching across workers by predictor generation, checkpoint-cohort
admission, and snapshots: active games are stored as their action lists plus
policy targets and replayed from the initial state, so recovery works for any
deterministic game. A game supplies its rules, predictor calls, and training
examples through `SelfPlayGame`. `SelfPlayEngine` batches completed games,
swaps checkpoints, and encodes snapshots as bytes. It does no file I/O: the
self-play actor stores each snapshot and the models it pins. This crate has no
Python dependency.

### `mcts_py/`: Python search interface

The Python API for the Rust search library, and the `mcts_py` Rust crate that
game extensions share. PyO3 connects Rust code to the Python interpreter. The
crate owns predictor-callback plumbing, conversion between Python buffers and
native search results, and the `SelfPlayEngine` Python class, a thin wrapper of
`mcts_engine::SelfPlayEngine`. A game supplies only a `SelfPlayGame`, so every
game gets self-play recovery.

Python callers use `MCTSConfig`, the opaque `Predictor` type, `SearchResult`,
`SelfPlayEngine`, `SelfPlaySnapshot`, `SearchTree`, and completed-game types.

### `networks/`: policy-value models

The residual convolutional network that predicts action logits and position
values ([`residual.py`](networks/residual.py)). The model only trains;
[`build_inference`](networks/inference.py) builds a separate inference form
from it: fused BF16 on CUDA, optional FP8 on SM90+ GPUs, or the plain eager
model. The FP8 kernels in [`fp8/`](networks/fp8/) are advanced and safe to
skip. `MCTSConfig.fp8_inference` controls them for self-play: by default Go
19x19 uses them on SM90+ GPUs, where self-play runs about 58% faster, and
other games use BF16. Training is unchanged. [`runtime.py`](networks/runtime.py) provides CPU/CUDA device
selection and warmup helpers.

[`benchmark.py`](networks/benchmark.py) measures synthetic network inference
with eager execution or CUDA graphs, without game or actor dependencies.
Supply the network dimensions explicitly. For a 19x19 Go-shaped network:

```bash
python -m self_play_rl.networks.benchmark \
    --input-channels 17 --board-size 19 --action-count 362
```

[`chess/benchmark.py`](chess/benchmark.py) measures the chess predictor,
including game-specific input handling and output transfer:

```bash
python -m self_play_rl.chess.benchmark --batch-sizes 128 --concurrency 3
```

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

### `self_play/`: self-play models and engine initialization

Actor-independent functions load local models and create or restore native
engines. The application actor consumes the engine's game iterator, adopts
checkpoints, sends samples, and closes the engine. Search settings are
`TrainingConfig.mcts` (an `MCTSConfig`); game rules such as Go's
`min_pass_moves` are arguments of the game, for example
`GoGame(board_size=9, min_pass_moves=8)`. Remote replay calls and mesh
recovery belong to the application, not this library.

[`benchmark.py`](self_play/benchmark.py) measures standalone engine
throughput, checkpoint admission overhead, predictor latency, and inference
utilization without actor allocation. Its defaults come from `MCTSConfig`.

### `replay/`: replay storage and persistence

Stores completed games and samples training positions from them. It owns one
in-memory buffer per actor, immutable full pages (128 games by default),
page-level retention, replay statistics, and one durable manifest per buffer.
Each completed page starts a background write. Only one write runs per actor;
collecting the next page can overlap it. On resize, full pages change owners
without rewriting their data. Sampling is uniform over resident training
positions.

Page writes require atomic replacement and fsync. Startup restore uses a
shared filesystem lock only while it prepares page assignments. Capacity is
rounded up to whole pages; each actor can also hold up to one page minus one
incomplete games in memory. Incomplete games are never persisted and are
discarded on shutdown or recovery. Only the current persistence format is
supported.

Use `ReplayBuffer` and `PageStore` from [`__init__.py`](replay/__init__.py).
[`buffer.py`](replay/buffer.py) owns eviction, deduplication, and the
manifest. [`storage.py`](replay/storage.py) is the in-memory ring of tensors.
[`persistence.py`](replay/persistence.py) stores pages and manifests, and
[`restore.py`](replay/restore.py) assigns saved pages to buffers at startup.
The page size is a `ReplayBuffer` and `ReplayConfig` option, saved in each
manifest; restore rejects a different page size before it replaces the saved
assignment.

[`benchmark.py`](replay/benchmark.py) compares memory-only insertion with
durable page writes. It reports throughput, insertion time
(`insertion_time_percent`), manifest write latency
(`manifest_write_p95_ms`), final drain time, and incomplete games that remain
unpersisted. Each buffer uses its own process. Temporary trial files are
removed after writes finish. Local disk measurements do not predict shared
storage speed.

```bash
python -m self_play_rl.replay.benchmark \
    --root /path/to/storage --page-games 32 128 512 --buffers 1 4 \
    --duration 30 --board-size 19 --positions-per-game 200 --output results.json
```

For a fixed input rate, add `--offered-games-per-second` (per buffer).

### `trainer/`: training

The actor-independent learner. `Trainer` owns the model, optimizer,
distributed data-parallel training, and the training loop. It consumes an
asynchronous batch iterator and uses callbacks for application-specific work.
`train_replay_batch` applies one update, including optional microbatch
accumulation. This module also owns learning-rate schedules and durable
learner state. It does not choose actor placement, make remote replay RPCs,
or pace replay.

[`benchmark.py`](trainer/benchmark.py) measures training-step time and CUDA
memory headroom with synthetic batches, without replay RPCs or actor
allocation.

### `checkpoints/`: durable model state

Checkpoint payloads, serialization, filesystem layout, and lookup.
`CheckpointStore` writes `CheckpointPayload` values atomically, and
`load_model` builds a model from a checkpoint file. `CheckpointRecord` is the
strict on-disk schema: loading rejects unknown, missing, or mistyped fields.
Live weight distribution belongs to `model_weights/`, not this library.

### `model_weights/`: live weight publication

Versioned model snapshots exported through Monarch RDMA. `ModelWeightExporter`
owns two persistent weight slots. `ModelWeightCatalog` supplies stable buffer
handles, and `ModelWeightSource` copies a slot into a consumer's model.
Publications pass only the source ID and version; the version selects the
slot. `ModelWeightReader` owns installed handles, the latest announcement, and
one lock that prevents publication acknowledgements from returning during a
weight read.

Publications carry only the source ID and version, not configuration;
consumers select settings from the version.

Each publication acknowledgement waits for active older reads and promises
not to start another read of an older version. The learner calls
`ModelWeightExporter.acknowledge(version)` when every reader has
acknowledged, and `stage` refuses the next version until then. Pinned games
keep local models; they do not retain remote slots. Unlike file checkpoint
storage, this transport component requires Monarch RDMA.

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

## Engines

Evaluation runs each checkpoint as a standard engine under an external match
runner: `python -m self_play_rl.chess.uci_engine --checkpoint PATH` speaks UCI
(for fastchess or cutechess-cli), and `python -m self_play_rl.go.gtp_engine
--checkpoint PATH --board-size N` speaks GTP (for gogui-twogtp or gomill).
Both use CUDA when it is available; pass `--device` to choose. The runner owns
openings, clocks, adjudication, scoring, and statistics; for Go, use a
referee engine such as KataGo to score finished games. Each engine process
plays one game, so it batches only the leaves of that game
(`--leaf-parallelism`).

Match runners (fastchess, gogui-twogtp) and opponents (Stockfish, KataGo) are
separate executables; they are not Python package dependencies.


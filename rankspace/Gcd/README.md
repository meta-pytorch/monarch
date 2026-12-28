# `gcd` implementation proof

`gcd(x, 0)` succeeds and returns `x` for every `usize` value on Linux x86_64.
The proof refers to the existing function in `../src/lib.rs`; the extracted
and translated implementations are build artifacts.

`GcdProof.lean` proves the equality, `GcdContract.lean` fixes its statement,
and `GcdAudit.lean` records its permitted axioms. The trusted base includes
Rust's MIR extraction, Charon, Aeneas, and the pinned primitive models. The
proof covers the helper, not rank-overlap detection or its callers.

`../BUCK` defines `gcd_proof`, a `lean_library` that extracts `crate::gcd`
with Charon, translates it with Aeneas, and compiles the translation with
these proofs. Compiling the library checks both proof modules, and `GcdAudit`
fails the build unless the theorems depend only on `propext`,
`Classical.choice`, and `Quot.sound`:

```bash
buck2 build @fbcode//mode/dev-nosan fbcode//monarch/rankspace:gcd_proof
```

The target selects Linux x86_64 `dev-nosan` for Sandcastle's diff, land, and
continuous schedules. The proof library depends on the production crate
through translation, so Target Determinator selects it when either the Rust
source or the proofs change.

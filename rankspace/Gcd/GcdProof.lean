/-
Copyright (c) Meta Platforms, Inc. and affiliates.
All rights reserved.

This source code is licensed under the BSD-style license found in the
LICENSE file in the root directory of this source tree.
-/

import Gcd.Funs

open Aeneas Aeneas.Std

namespace GcdProof

/-- The extracted implementation returns its first argument when the second is zero. -/
theorem gcd_zero (x : Std.Usize) : rankspace.gcd x 0#usize = Result.ok x := by
  unfold rankspace.gcd rankspace.gcd_loop
  unfold loop
  simp [rankspace.gcd_loop.body]

end GcdProof

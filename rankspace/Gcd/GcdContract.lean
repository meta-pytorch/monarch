/-
Copyright (c) Meta Platforms, Inc. and affiliates.
All rights reserved.

This source code is licensed under the BSD-style license found in the
LICENSE file in the root directory of this source tree.
-/

import Gcd.GcdProof

open Aeneas Aeneas.Std

namespace GcdContract

/-- The proof must establish this exact property of the extracted function. -/
theorem gcd_zero (x : Std.Usize) : rankspace.gcd x 0#usize = Result.ok x :=
  GcdProof.gcd_zero x

end GcdContract

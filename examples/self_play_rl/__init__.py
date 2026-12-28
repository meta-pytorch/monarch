# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from pkgutil import extend_path

# Source workspaces can use native extensions from the installed package.
__path__ = extend_path(__path__, __name__)

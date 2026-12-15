# Copyright 2025 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Test case for .S[...] subslice expressions."""

from koladata import kd


def my_model(x):
  return x.S[..., :-1] + x.S[..., 1:]


MODEL = kd.fn(my_model)

INPUTS = [
    {
        'x': kd.slice([[1, 2, 3], [4, 5, 6]]),
    },
    {
        'x': kd.slice([[10, 20], [30, 40, 50]]),
    },
]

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

"""Internal operators for working with functors."""

from arolla import arolla
from koladata.expr import view
from koladata.operators import optools
from koladata.operators import qtype_utils
from koladata.types import qtypes

P = arolla.P


@optools.add_to_registry(via_cc_operator_package=True)
@optools.as_backend_operator(
    'koda_internal.functor.get_bound_functor_qtype',
    qtype_inference_expr=arolla.QTYPE,
    qtype_constraints=[
        arolla.optools.constraints.expect_qtype(P.prefix_args_qtype),
    ],
    view=view.ArollaView,
)
def get_bound_functor_qtype(prefix_args_qtype):  # pylint: disable=unused-argument
  """Returns the bound functor derived QType for a prefix args tuple QType."""
  raise NotImplementedError('implemented in the backend')


@optools.add_to_registry(via_cc_operator_package=True)
@optools.as_backend_operator(
    'koda_internal.functor.is_bound_functor_qtype',
    qtype_inference_expr=arolla.OPTIONAL_UNIT,
    qtype_constraints=[arolla.optools.constraints.expect_qtype(P.x)],
    view=view.ArollaView,
)
def is_bound_functor_qtype(x):  # pylint: disable=unused-argument
  """Returns present if `x` is a bound functor derived QType."""
  raise NotImplementedError('implemented in the backend')


@optools.add_to_registry(via_cc_operator_package=True)
@optools.as_backend_operator(
    'koda_internal.functor.make_bound_functor',
    qtype_constraints=[qtype_utils.expect_data_slice(P.fn)],
    qtype_inference_expr=get_bound_functor_qtype(P.prefix_args),
)
def make_bound_functor(fn, *prefix_args):  # pylint: disable=unused-argument
  """Wraps `(fn, *prefix_args)` in the bound functor derived QType."""
  raise NotImplementedError('implemented in the backend')


@optools.add_to_registry(via_cc_operator_package=True)
@optools.as_backend_operator(
    'koda_internal.functor.pack_as_literal',
    qtype_inference_expr=qtypes.DATA_SLICE,
)
def pack_as_literal(arg):  # pylint: disable=unused-argument
  """Packs the given value as a quoted expr literal."""
  raise NotImplementedError('implemented in the backend')

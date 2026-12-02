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

from absl.testing import absltest
from arolla import arolla
from koladata.expr import input_container
from koladata.expr import view
from koladata.operators import kde_operators
from koladata.types import qtypes

I = input_container.InputContainer('I')
koda_internal_functor = kde_operators.internal.functor


class KodaInternalFunctorGetBoundFunctorQTypeTest(absltest.TestCase):

  def test_eval(self):
    for prefix_qtypes in (
        (),
        (arolla.INT32,),
        (arolla.INT32, qtypes.DATA_SLICE),
    ):
      qt = arolla.eval(
          koda_internal_functor.get_bound_functor_qtype(
              arolla.make_tuple_qtype(*prefix_qtypes)
          )
      )
      arolla.testing.assert_qvalue_allequal(
          arolla.eval(koda_internal_functor.is_bound_functor_qtype(qt)),
          arolla.present(),
      )
      self.assertEqual(
          arolla.eval(arolla.M.qtype.decay_derived_qtype(qt)),
          arolla.make_tuple_qtype(qtypes.DATA_SLICE, *prefix_qtypes),
      )

  def test_non_tuple_qtype_error(self):
    with self.assertRaisesRegex(ValueError, 'expected a tuple QType'):
      _ = arolla.eval(
          koda_internal_functor.get_bound_functor_qtype(arolla.INT32)
      )

  def test_non_qtype_error(self):
    with self.assertRaisesRegex(
        ValueError, 'expected QTYPE, got prefix_args_qtype: INT32'
    ):
      _ = koda_internal_functor.get_bound_functor_qtype(arolla.int32(1))

  def test_qtype_signatures(self):
    arolla.testing.assert_qtype_signatures(
        koda_internal_functor.get_bound_functor_qtype,
        [(arolla.QTYPE, arolla.QTYPE)],
        possible_qtypes=(arolla.QTYPE, arolla.INT32, qtypes.DATA_SLICE),
    )

  def test_view(self):
    self.assertFalse(
        view.has_koda_view(koda_internal_functor.get_bound_functor_qtype(I.q))
    )


if __name__ == '__main__':
  absltest.main()

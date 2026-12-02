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
from arolla.derived_qtype import derived_qtype as arolla_derived_qtype
from koladata.expr import input_container
from koladata.expr import view
from koladata.functor import functor_factories
from koladata.operators import kde_operators
from koladata.types import data_slice
from koladata.types import qtypes

M = arolla.M | arolla_derived_qtype.M
ds = data_slice.DataSlice.from_vals
I = input_container.InputContainer('I')
koda_internal_functor = kde_operators.internal.functor


class KodaInternalFunctorIsBoundFunctorQTypeTest(absltest.TestCase):

  def test_true_cases(self):
    fn = functor_factories.expr_fn(I.x)
    bound_zero = koda_internal_functor.make_bound_functor(fn).eval()
    bound_multi = koda_internal_functor.make_bound_functor(
        fn, arolla.int32(2), ds('a')
    ).eval()
    for qt in (bound_zero.qtype, bound_multi.qtype):
      arolla.testing.assert_qvalue_allequal(
          arolla.eval(koda_internal_functor.is_bound_functor_qtype(qt)),
          arolla.present(),
      )

  def test_false_cases(self):
    tuple_qt = arolla.make_tuple_qtype(qtypes.DATA_SLICE, arolla.INT32)
    other_label_qt = arolla.eval(
        M.derived_qtype.get_labeled_qtype(tuple_qt, 'other')
    )
    empty_labeled_qt = arolla.eval(
        M.derived_qtype.get_labeled_qtype(
            arolla.make_tuple_qtype(), 'koladata.functor.bound_functor'
        )
    )
    bad_first_qt = arolla.eval(
        M.derived_qtype.get_labeled_qtype(
            arolla.make_tuple_qtype(arolla.INT32),
            'koladata.functor.bound_functor',
        )
    )
    for qt in (
        qtypes.DATA_SLICE,
        arolla.INT32,
        tuple_qt,
        other_label_qt,
        empty_labeled_qt,
        bad_first_qt,
    ):
      arolla.testing.assert_qvalue_allequal(
          arolla.eval(koda_internal_functor.is_bound_functor_qtype(qt)),
          arolla.missing(),
      )

  def test_non_qtype_error(self):
    with self.assertRaisesRegex(ValueError, 'expected QTYPE, got x: INT32'):
      _ = koda_internal_functor.is_bound_functor_qtype(arolla.int32(1))

  def test_qtype_signatures(self):
    arolla.testing.assert_qtype_signatures(
        koda_internal_functor.is_bound_functor_qtype,
        [(arolla.QTYPE, arolla.OPTIONAL_UNIT)],
        possible_qtypes=(arolla.QTYPE, arolla.INT32, qtypes.DATA_SLICE),
    )

  def test_view(self):
    self.assertFalse(
        view.has_koda_view(koda_internal_functor.is_bound_functor_qtype(I.q))
    )


if __name__ == '__main__':
  absltest.main()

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
from koladata.testing import testing
from koladata.types import data_slice
from koladata.types import qtypes

M = arolla.M | arolla_derived_qtype.M
ds = data_slice.DataSlice.from_vals
I = input_container.InputContainer('I')
koda_internal_functor = kde_operators.internal.functor


class KodaInternalFunctorMakeBoundFunctorTest(absltest.TestCase):

  def test_zero_prefix_args(self):
    fn = functor_factories.expr_fn(I.x)
    bound = koda_internal_functor.make_bound_functor(fn).eval()
    self.assertEqual(
        arolla.eval(M.derived_qtype.get_qtype_label(bound.qtype)),
        'koladata.functor.bound_functor',
    )
    upcast = arolla.eval(M.derived_qtype.upcast(bound.qtype, bound))
    self.assertLen(upcast, 1)
    testing.assert_equal(upcast[0], fn)

  def test_multiple_prefix_args(self):
    fn = functor_factories.expr_fn(I.x)
    bound = koda_internal_functor.make_bound_functor(
        fn, arolla.int32(2), ds('a')
    ).eval()
    self.assertEqual(
        arolla.eval(M.derived_qtype.get_qtype_label(bound.qtype)),
        'koladata.functor.bound_functor',
    )
    upcast = arolla.eval(M.derived_qtype.upcast(bound.qtype, bound))
    self.assertLen(upcast, 3)
    testing.assert_equal(upcast[0], fn)
    self.assertEqual(upcast[1], arolla.int32(2))
    testing.assert_equal(upcast[2], ds('a'))

  def test_non_data_slice_fn_error(self):
    with self.assertRaisesRegex(ValueError, 'expected DATA_SLICE'):
      _ = koda_internal_functor.make_bound_functor(arolla.int32(1))

  def test_non_functor_error(self):
    with self.assertRaisesRegex(
        ValueError, 'expected a functor, got a non-functor DataSlice'
    ):
      _ = koda_internal_functor.make_bound_functor(ds(1)).eval()

  def test_qtype_signatures(self):
    empty_tuple = arolla.make_tuple_qtype()
    int_tuple = arolla.make_tuple_qtype(arolla.INT32)
    ds_tuple = arolla.make_tuple_qtype(qtypes.DATA_SLICE)
    expected_zero = arolla.eval(
        M.derived_qtype.get_labeled_qtype(
            arolla.make_tuple_qtype(qtypes.DATA_SLICE),
            'koladata.functor.bound_functor',
        )
    )
    expected_one_int = arolla.eval(
        M.derived_qtype.get_labeled_qtype(
            arolla.make_tuple_qtype(qtypes.DATA_SLICE, arolla.INT32),
            'koladata.functor.bound_functor',
        )
    )
    expected_one_ds = arolla.eval(
        M.derived_qtype.get_labeled_qtype(
            arolla.make_tuple_qtype(qtypes.DATA_SLICE, qtypes.DATA_SLICE),
            'koladata.functor.bound_functor',
        )
    )
    arolla.testing.assert_qtype_signatures(
        koda_internal_functor.make_bound_functor,
        [
            (qtypes.DATA_SLICE, expected_zero),
            (qtypes.DATA_SLICE, empty_tuple, expected_zero),
            (qtypes.DATA_SLICE, int_tuple, expected_one_int),
            (qtypes.DATA_SLICE, ds_tuple, expected_one_ds),
        ],
        possible_qtypes=(
            arolla.INT32,
            qtypes.DATA_SLICE,
            empty_tuple,
            int_tuple,
            ds_tuple,
        ),
    )

  def test_view(self):
    self.assertTrue(
        view.has_koda_view(koda_internal_functor.make_bound_functor(I.fn, I.x))
    )


if __name__ == '__main__':
  absltest.main()

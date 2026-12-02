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

import re

from absl.testing import absltest
from arolla import arolla
from arolla.jagged_shape import jagged_shape as arolla_jagged_shape
from koladata.expr import py_expr_eval_py_ext
from koladata.operators import kde_operators
from koladata.operators import qtype_utils
from koladata.types import data_bag
from koladata.types import data_slice
from koladata.types import iterable_qvalue
from koladata.types import jagged_shape
from koladata.types import qtypes

koda_internal_functor = kde_operators.internal.functor
koda_internal_parallel = kde_operators.internal.parallel


class KodaQTypesTest(absltest.TestCase):

  def test_expect_data_slice(self):

    @arolla.optools.as_lambda_operator(
        'op1.name',
        qtype_constraints=[qtype_utils.expect_data_slice(arolla.P.x)],
    )
    def _op(x):
      return x

    with self.subTest('success'):
      _op(data_slice.DataSlice.from_vals(arolla.dense_array([1])))

    with self.subTest('failure'):
      with self.assertRaisesRegex(
          ValueError, 'expected DATA_SLICE, got x: INT32'
      ):
        _op(4)

  def test_expect_data_bag(self):

    @arolla.optools.as_lambda_operator(
        'op2.name',
        qtype_constraints=[qtype_utils.expect_data_bag(arolla.P.x)],
    )
    def _op(x):
      return x

    with self.subTest('success'):
      _op(data_bag.DataBag.empty_mutable())

    with self.subTest('failure'):
      with self.assertRaisesRegex(
          ValueError, 'expected DATA_BAG, got x: INT32'
      ):
        _op(4)

  def test_expect_data_slice_or_data_bag(self):

    @arolla.optools.as_lambda_operator(
        'op2.name',
        qtype_constraints=[
            qtype_utils.expect_data_slice_or_data_bag(arolla.P.x)
        ],
    )
    def _op(x):
      return x

    with self.subTest('success'):
      _op(data_slice.DataSlice.from_vals(arolla.dense_array([1])))
      _op(data_bag.DataBag.empty_mutable())

    with self.subTest('failure'):
      with self.assertRaisesRegex(
          ValueError, 'expected DATA_SLICE or DATA_BAG, got x: INT32'
      ):
        _op(4)

  def test_expect_jagged_shape(self):

    @arolla.optools.as_lambda_operator(
        'op3.name',
        qtype_constraints=[qtype_utils.expect_jagged_shape(arolla.P.x)],
    )
    def _op(x):
      return x

    with self.subTest('success'):
      _op(jagged_shape.create_shape())

    with self.subTest('failure'):
      with self.assertRaisesRegex(
          ValueError, 'expected JAGGED_SHAPE, got x: INT32'
      ):
        _op(4)

  def test_expect_arolla_jagged_shape(self):

    @arolla.optools.as_lambda_operator(
        'op3.name',
        qtype_constraints=[qtype_utils.expect_arolla_jagged_shape(arolla.P.x)],
    )
    def _op(x):
      return x

    with self.subTest('success'):
      _op(
          arolla_jagged_shape.JaggedDenseArrayShape.from_edges(
              arolla.types.DenseArrayEdge.from_sizes([1])
          )
      )

    with self.subTest('failure'):
      with self.assertRaisesRegex(
          ValueError, 'expected JAGGED_DENSE_ARRAY_SHAPE, got x: INT32'
      ):
        _op(4)

    with self.subTest('failure'):
      with self.assertRaisesRegex(
          ValueError,
          'expected JAGGED_DENSE_ARRAY_SHAPE, got x: JAGGED_ARRAY_SHAPE',
      ):
        _op(
            arolla_jagged_shape.JaggedArrayShape.from_edges(
                arolla.types.ArrayEdge.from_sizes([1])
            )
        )

  def test_expect_jagged_shape_or_unspecified(self):

    @arolla.optools.as_lambda_operator(
        'op5.name',
        qtype_constraints=[
            qtype_utils.expect_jagged_shape_or_unspecified(arolla.P.x)
        ],
    )
    def _op(x):
      return x

    with self.subTest('success'):
      _op(jagged_shape.create_shape())
      _op(arolla.unspecified())

    with self.subTest('failure'):
      with self.assertRaisesRegex(
          ValueError, 'expected JAGGED_SHAPE or UNSPECIFIED, got x: INT32'
      ):
        _op(4)

  def test_expect_data_slice_args(self):
    @arolla.optools.as_lambda_operator(
        'op4.name',
        qtype_constraints=[qtype_utils.expect_data_slice_args(arolla.P.x)],
    )
    def _op(*x):
      return x

    with self.subTest('success'):
      _op()
      _op(data_slice.DataSlice.from_vals(1))
      _op(data_slice.DataSlice.from_vals(1), data_slice.DataSlice.from_vals(2))

    with self.subTest('failure'):
      with self.assertRaisesRegex(
          ValueError,
          re.escape(
              'expected all arguments to be DATA_SLICEs, got *x: (DATA_SLICE,'
              ' INT32)'
          ),
      ):
        _op(data_slice.DataSlice.from_vals(1), arolla.int32(1))

  def test_expect_data_slice_kwargs(self):
    @arolla.optools.as_lambda_operator(
        'op4.name',
        qtype_constraints=[qtype_utils.expect_data_slice_kwargs(arolla.P.x)],
    )
    def _op(x):
      return x

    with self.subTest('success'):
      _op(arolla.namedtuple())
      _op(arolla.namedtuple(a=data_slice.DataSlice.from_vals(1)))
      _op(
          arolla.namedtuple(
              a=data_slice.DataSlice.from_vals(1),
              b=data_slice.DataSlice.from_vals(2),
          )
      )

    with self.subTest('failure'):
      with self.assertRaisesRegex(
          ValueError,
          re.escape(
              'expected all keyword arguments to be DATA_SLICE, got **x: {b:'
              ' INT32}'
          ),
      ):
        _op(
            arolla.namedtuple(
                a=data_slice.DataSlice.from_vals(1), b=arolla.int32(1)
            )
        )

  def test_expect_data_bag_args(self):
    @arolla.optools.as_lambda_operator(
        'op4.name',
        qtype_constraints=[qtype_utils.expect_data_bag_args(arolla.P.x)],
    )
    def _op(*x):
      return x

    with self.subTest('success'):
      _op()
      _op(data_bag.DataBag.empty())
      _op(data_bag.DataBag.empty(), data_bag.DataBag.empty())

    with self.subTest('failure'):
      with self.assertRaisesRegex(
          ValueError,
          re.escape(
              'expected all arguments to be DATA_BAGs, got'
              ' *x: (DATA_BAG, INT32)'
          ),
      ):
        _op(data_bag.DataBag.empty(), arolla.int32(1))

  def test_expect_non_deterministic(self):
    @arolla.optools.as_lambda_operator(
        'op4.name',
        qtype_constraints=[
            qtype_utils.expect_non_deterministic(arolla.P.non_deterministic)
        ],
    )
    def _op(non_deterministic):
      del non_deterministic  # unused
      return 123

    with self.subTest('success'):
      _op(
          py_expr_eval_py_ext.eval_expr(
              arolla.abc.bind_op(
                  'koda_internal.non_deterministic',
                  arolla.L[
                      py_expr_eval_py_ext.NON_DETERMINISTIC_TOKEN_LEAF_KEY
                  ],
                  arolla.literal(arolla.int64(0)),
              )
          )
      )

    with self.subTest('failure'):
      with self.assertRaisesRegex(
          ValueError,
          'expected NON_DETERMINISTIC_TOKEN, got non_deterministic: DATA_SLICE',
      ):
        _op(data_slice.DataSlice.from_vals(123))

  def test_expect_iterable(self):

    @arolla.optools.as_lambda_operator(
        'op1.name',
        qtype_constraints=[qtype_utils.expect_iterable(arolla.P.x)],
    )
    def _op(x):
      return x

    with self.subTest('success'):
      _op(iterable_qvalue.Iterable(1, 2, 3))

    with self.subTest('failure'):
      with self.assertRaisesRegex(
          ValueError, 'expected an iterable type, got x: INT32'
      ):
        _op(4)

    with self.subTest('failure on unspecified'):
      with self.assertRaisesRegex(
          ValueError, 'expected an iterable type, got x: UNSPECIFIED'
      ):
        _op(arolla.unspecified())

    with self.subTest('failure on sequence'):
      with self.assertRaisesRegex(
          ValueError,
          re.escape('expected an iterable type, got x: SEQUENCE[INT32]'),
      ):
        _op(arolla.types.Sequence(1, 2, 3))

  def test_expect_iterable_or_unspecified(self):

    @arolla.optools.as_lambda_operator(
        'op1.name',
        qtype_constraints=[
            qtype_utils.expect_iterable_or_unspecified(arolla.P.x)
        ],
    )
    def _op(x):
      return x

    with self.subTest('success'):
      _op(iterable_qvalue.Iterable(1, 2, 3))
      _op(arolla.unspecified())

    with self.subTest('failure'):
      with self.assertRaisesRegex(
          ValueError, 'expected an iterable type or unspecified, got x: INT32'
      ):
        _op(4)

    with self.subTest('failure on sequence'):
      with self.assertRaisesRegex(
          ValueError,
          re.escape(
              'expected an iterable type or unspecified, got x: SEQUENCE[INT32]'
          ),
      ):
        _op(arolla.types.Sequence(1, 2, 3))

  def test_expect_tuple(self):
    @arolla.optools.as_lambda_operator(
        'op4.name',
        qtype_constraints=[qtype_utils.expect_tuple(arolla.P.x)],
    )
    def _op(x):
      return x

    with self.subTest('success'):
      _op(arolla.tuple())
      _op(arolla.tuple(data_slice.DataSlice.from_vals(1)))
      _op(
          arolla.tuple(
              data_slice.DataSlice.from_vals(1),
              arolla.int32(1),
          )
      )

    with self.subTest('failure'):
      with self.assertRaisesRegex(
          ValueError,
          'expected a tuple, got x: INT32',
      ):
        _op(arolla.int32(1))

    @arolla.optools.as_lambda_operator(
        'op4.tuple_with_fields',
        qtype_constraints=[
            qtype_utils.expect_tuple(
                arolla.P.x, qtypes.DATA_SLICE, qtypes.DATA_SLICE
            )
        ],
    )
    def _op_fields(x):
      return x

    with self.subTest('fields_success'):
      _op_fields(
          arolla.tuple(
              data_slice.DataSlice.from_vals(1),
              data_slice.DataSlice.from_vals(2),
          )
      )

    with self.subTest('fields_failure'):
      with self.assertRaisesRegex(
          ValueError,
          re.escape(
              'expected a tuple of (DATA_SLICE, DATA_SLICE), got x:'
              ' tuple<DATA_SLICE,INT32>'
          ),
      ):
        _op_fields(
            arolla.tuple(
                data_slice.DataSlice.from_vals(1),
                arolla.int32(1),
            )
        )

    with self.subTest('too_many_fields_failure'):
      with self.assertRaisesRegex(
          ValueError,
          re.escape(
              'expected a tuple of (DATA_SLICE, DATA_SLICE), got x:'
              ' tuple<DATA_SLICE,DATA_SLICE,DATA_SLICE>'
          ),
      ):
        _op_fields(
            arolla.tuple(
                data_slice.DataSlice.from_vals(1),
                data_slice.DataSlice.from_vals(2),
                data_slice.DataSlice.from_vals(3),
            )
        )

    with self.subTest('too_few_fields_failure'):
      with self.assertRaisesRegex(
          ValueError,
          re.escape(
              'expected a tuple of (DATA_SLICE, DATA_SLICE), got x:'
              ' tuple<DATA_SLICE>'
          ),
      ):
        _op_fields(
            arolla.tuple(
                data_slice.DataSlice.from_vals(1),
            )
        )

  def test_expect_namedtuple(self):
    @arolla.optools.as_lambda_operator(
        'op4.name',
        qtype_constraints=[qtype_utils.expect_namedtuple(arolla.P.x)],
    )
    def _op(x):
      return x

    with self.subTest('success'):
      _op(arolla.namedtuple())
      _op(arolla.namedtuple(a=data_slice.DataSlice.from_vals(1)))
      _op(
          arolla.namedtuple(
              a=data_slice.DataSlice.from_vals(1),
              b=arolla.int32(1),
          )
      )

    with self.subTest('failure'):
      with self.assertRaisesRegex(
          ValueError,
          'expected a namedtuple, got x: tuple<DATA_SLICE>',
      ):
        _op(arolla.tuple(data_slice.DataSlice.from_vals(1)))

  def test_expect_executor(self):
    @arolla.optools.as_lambda_operator(
        'op4.name',
        qtype_constraints=[qtype_utils.expect_executor(arolla.P.x)],
    )
    def _op(x):
      return x

    with self.subTest('success'):
      _op(koda_internal_parallel.get_eager_executor())

    with self.subTest('failure'):
      with self.assertRaisesRegex(
          ValueError,
          'expected an executor, got x: DATA_SLICE',
      ):
        _op(data_slice.DataSlice.from_vals(1))

    # Make sure we can serialize operators using expect_executor.
    _ = arolla.s11n.dumps(_op)

  def test_expect_future(self):
    @arolla.optools.as_lambda_operator(
        'op4.name',
        qtype_constraints=[qtype_utils.expect_future(arolla.P.x)],
    )
    def _op(x):
      return x

    with self.subTest('success'):
      _op(koda_internal_parallel.as_future(data_slice.DataSlice.from_vals(1)))

    with self.subTest('failure'):
      with self.assertRaisesRegex(
          ValueError,
          'expected a future, got x: DATA_SLICE',
      ):
        _op(data_slice.DataSlice.from_vals(1))

    # Make sure we can serialize operators using expect_future.
    _ = arolla.s11n.dumps(_op)

  def test_expect_stream(self):
    @arolla.optools.as_lambda_operator(
        'op4.name',
        qtype_constraints=[qtype_utils.expect_stream(arolla.P.x)],
    )
    def _op(x):
      return x

    stream_qtype = arolla.eval(
        koda_internal_parallel.get_stream_qtype(arolla.INT32)
    )

    with self.subTest('success'):
      _op(arolla.M.annotation.qtype(arolla.L.x, stream_qtype))

    with self.subTest('failure'):
      with self.assertRaisesRegex(
          ValueError,
          'expected a stream, got x: DATA_SLICE',
      ):
        _op(data_slice.DataSlice.from_vals(1))

    # Make sure we can serialize operators using expect_stream.
    _ = arolla.s11n.dumps(_op)

  def test_expect_stream_or_future(self):
    @arolla.optools.as_lambda_operator(
        'generic_op',
        qtype_constraints=[qtype_utils.expect_stream_or_future(arolla.P.x)],
    )
    def _generic_op(x):
      return x

    @arolla.optools.as_lambda_operator(
        'specific_op',
        qtype_constraints=[
            qtype_utils.expect_stream_or_future(
                arolla.P.x, value_qtype=arolla.INT32
            )
        ],
    )
    def _specific_op(x):
      return x

    stream_int32 = arolla.eval(
        koda_internal_parallel.get_stream_qtype(arolla.INT32)
    )
    future_int32 = arolla.eval(
        koda_internal_parallel.get_future_qtype(arolla.INT32)
    )
    stream_float32 = arolla.eval(
        koda_internal_parallel.get_stream_qtype(arolla.FLOAT32)
    )
    future_float32 = arolla.eval(
        koda_internal_parallel.get_future_qtype(arolla.FLOAT32)
    )

    with self.subTest('success'):
      _generic_op(arolla.M.annotation.qtype(arolla.L.x, stream_int32))
      _generic_op(arolla.M.annotation.qtype(arolla.L.x, future_int32))
      _generic_op(arolla.M.annotation.qtype(arolla.L.x, stream_float32))
      _generic_op(arolla.M.annotation.qtype(arolla.L.x, future_float32))
      _specific_op(arolla.M.annotation.qtype(arolla.L.x, stream_int32))
      _specific_op(arolla.M.annotation.qtype(arolla.L.x, future_int32))

    with self.subTest('failure'):
      with self.assertRaisesRegex(
          ValueError,
          re.escape('expected a stream or a future, got x: DATA_SLICE'),
      ):
        _generic_op(arolla.M.annotation.qtype(arolla.L.x, qtypes.DATA_SLICE))
      with self.assertRaisesRegex(
          ValueError,
          re.escape(
              'expected a stream or a future of INT32, got x: DATA_SLICE'
          ),
      ):
        _specific_op(arolla.M.annotation.qtype(arolla.L.x, qtypes.DATA_SLICE))
      with self.assertRaisesRegex(
          ValueError,
          re.escape(
              'expected a stream or a future of INT32, got x: STREAM[FLOAT32]'
          ),
      ):
        _specific_op(arolla.M.annotation.qtype(arolla.L.x, stream_float32))
      with self.assertRaisesRegex(
          ValueError,
          re.escape(
              'expected a stream or a future of INT32, got x: FUTURE[FLOAT32]'
          ),
      ):
        _specific_op(arolla.M.annotation.qtype(arolla.L.x, future_float32))

    # Make sure we can serialize operators using expect_stream_or_future.
    _ = arolla.s11n.dumps(_generic_op)
    _ = arolla.s11n.dumps(_specific_op)

  def test_expect_parallel_transform_config(self):
    @arolla.optools.as_lambda_operator(
        'op4.name',
        qtype_constraints=[
            qtype_utils.expect_parallel_transform_config(arolla.P.x)
        ],
    )
    def _op(x):
      return x

    with self.subTest('success'):
      _op(koda_internal_parallel.create_transform_config(None))

    with self.subTest('failure'):
      with self.assertRaisesRegex(
          ValueError,
          'expected a parallel transform config, got x: DATA_SLICE',
      ):
        _op(data_slice.DataSlice.from_vals(1))

    # Make sure we can serialize operators using expect_executor.
    _ = arolla.s11n.dumps(_op)

  def test_expect_functor_or_bound_functor(self):
    @arolla.optools.as_lambda_operator(
        'op4.name',
        qtype_constraints=[
            qtype_utils.expect_functor_or_bound_functor(arolla.P.x)
        ],
    )
    def _op(x):
      return x

    ds_val = data_slice.DataSlice.from_vals(1)
    with self.subTest('success'):
      _op(ds_val)
      _op(koda_internal_functor.make_bound_functor(ds_val))
      _op(koda_internal_functor.make_bound_functor(ds_val, arolla.int32(2)))

    with self.subTest('failure'):
      with self.assertRaisesRegex(
          ValueError,
          'expected a functor or bound functor, got x: INT32',
      ):
        _op(arolla.int32(1))
      with self.assertRaisesRegex(
          ValueError,
          re.escape(
              'expected a functor or bound functor, got x: tuple<DATA_SLICE>'
          ),
      ):
        _op(arolla.tuple(ds_val))
      with self.assertRaisesRegex(
          ValueError,
          'expected a functor or bound functor, got x: UNSPECIFIED',
      ):
        _op(arolla.unspecified())

    # Make sure we can serialize operators using this constraint.
    _ = arolla.s11n.dumps(_op)


if __name__ == '__main__':
  absltest.main()

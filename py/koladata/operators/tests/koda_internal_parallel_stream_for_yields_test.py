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
from koladata.expr import expr_eval
from koladata.expr import input_container
from koladata.expr import view
from koladata.functor import functor_factories
from koladata.functor.parallel import clib as _
from koladata.operators import kde_operators
from koladata.operators import optools
from koladata.types import data_slice
from koladata.types import py_boxing

ds = data_slice.DataSlice.from_vals
I = input_container.InputContainer('I')
M = arolla.M
kde_internal = kde_operators.internal
default_executor = expr_eval.eval(kde_internal.parallel.get_default_executor())


def stream_make(*args, **kwargs):
  return arolla.abc.aux_eval_op(
      'koda_internal.parallel.stream_make', *args, **kwargs
  )


def _stream_for_yields(
    executor,
    stream,
    body_fn,
    finalize_fn,
    condition_fn,
    yields,
    **state,
):
  return kde_internal.parallel._stream_for_yields(
      executor,
      stream,
      py_boxing.as_qvalue_or_expr(body_fn),
      py_boxing.as_qvalue_or_expr(finalize_fn),
      py_boxing.as_qvalue_or_expr(condition_fn),
      arolla.text('yields'),
      py_boxing.as_qvalue_or_expr(yields),
      M.namedtuple.make(
          **{k: py_boxing.as_qvalue_or_expr(v) for k, v in state.items()}
      ),
      optools.unified_non_deterministic_arg(),
  )


class KodaInternalParallelStreamForYieldsTest(absltest.TestCase):

  def test_bound_functors(self):
    bound_body = kde_internal.functor.make_bound_functor(
        functor_factories.trace_py_fn(
            lambda scale, item, *, total: M.namedtuple.make(
                yields=item * scale, total=total + item
            )
        ),
        ds(10),
    )
    bound_finalize = kde_internal.functor.make_bound_functor(
        functor_factories.trace_py_fn(
            lambda bonus, *, total: M.namedtuple.make(yields=total + bonus)
        ),
        ds(90),
    )
    bound_cond = kde_internal.functor.make_bound_functor(
        functor_factories.trace_py_fn(lambda limit, *, total: total < limit),
        ds(5),
    )
    res = expr_eval.eval(
        _stream_for_yields(
            default_executor,
            stream_make(1, 2),
            bound_body,
            bound_finalize,
            bound_cond,
            yields=0,
            total=0,
        )
    ).read_all(timeout=1)
    self.assertEqual(res, [0, 10, 20, 93])

    res_stop = expr_eval.eval(
        _stream_for_yields(
            default_executor,
            stream_make(2, 3, 4),
            bound_body,
            bound_finalize,
            bound_cond,
            yields=0,
            total=0,
        )
    ).read_all(timeout=1)
    self.assertEqual(res_stop, [0, 20, 30])

  def test_bound_functor_error(self):
    bad_bound = kde_internal.functor.make_bound_functor(
        functor_factories.expr_fn(I.self), ds(1)
    )
    with self.assertRaisesRegex(
        ValueError, 'error occurred while calling `body_fn`'
    ):
      expr_eval.eval(
          _stream_for_yields(
              default_executor,
              stream_make(1),
              bad_bound,
              arolla.unspecified(),
              arolla.unspecified(),
              yields=0,
          )
      ).read_all(timeout=1)

  def test_view(self):
    self.assertTrue(
        view.has_koda_view(
            _stream_for_yields(
                I.executor,
                I.stream,
                I.body_fn,
                I.finalize_fn,
                I.condition_fn,
                yields=I.yields,
            )
        )
    )


if __name__ == '__main__':
  absltest.main()

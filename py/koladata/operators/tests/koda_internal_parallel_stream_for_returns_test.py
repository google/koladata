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


def _stream_for_returns(
    executor,
    stream,
    body_fn,
    finalize_fn,
    condition_fn,
    returns,
    **state,
):
  return kde_internal.parallel._stream_for_returns(
      executor,
      stream,
      py_boxing.as_qvalue_or_expr(body_fn),
      py_boxing.as_qvalue_or_expr(finalize_fn),
      py_boxing.as_qvalue_or_expr(condition_fn),
      py_boxing.as_qvalue_or_expr(returns),
      M.namedtuple.make(
          **{k: py_boxing.as_qvalue_or_expr(v) for k, v in state.items()}
      ),
      optools.unified_non_deterministic_arg(),
  )


class KodaInternalParallelStreamForReturnsTest(absltest.TestCase):

  def test_bound_functors(self):
    bound_body = kde_internal.functor.make_bound_functor(
        functor_factories.trace_py_fn(
            lambda scale, item, *, returns: M.namedtuple.make(
                returns=returns + item * scale
            )
        ),
        ds(10),
    )
    bound_finalize = kde_internal.functor.make_bound_functor(
        functor_factories.trace_py_fn(
            lambda bonus, *, returns: M.namedtuple.make(
                returns=returns + bonus
            )
        ),
        ds(5),
    )
    bound_cond = kde_internal.functor.make_bound_functor(
        functor_factories.trace_py_fn(
            lambda limit, *, returns: returns < limit
        ),
        ds(35),
    )
    # Normal completion: runs bound body_fn + bound finalize_fn.
    res = expr_eval.eval(
        _stream_for_returns(
            default_executor,
            stream_make(1, 2),
            bound_body,
            bound_finalize,
            bound_cond,
            returns=0,
        )
    ).read_all(timeout=1)
    self.assertEqual(res, [35])

    # Early stop via bound condition_fn (skips remaining items and finalize_fn).
    res_stop = expr_eval.eval(
        _stream_for_returns(
            default_executor,
            stream_make(1, 2, 3, 4),
            bound_body,
            bound_finalize,
            bound_cond,
            returns=0,
        )
    ).read_all(timeout=1)
    self.assertEqual(res_stop, [60])

    # Unspecified finalize_fn and condition_fn with bound body_fn.
    res_body_only = expr_eval.eval(
        _stream_for_returns(
            default_executor,
            stream_make(1, 2),
            bound_body,
            arolla.unspecified(),
            arolla.unspecified(),
            returns=0,
        )
    ).read_all(timeout=1)
    self.assertEqual(res_body_only, [30])

  def test_bound_functor_error(self):
    bad_bound = kde_internal.functor.make_bound_functor(
        functor_factories.expr_fn(I.self), ds(1)
    )
    with self.assertRaisesRegex(
        ValueError, 'error occurred while calling `body_fn`'
    ):
      expr_eval.eval(
          _stream_for_returns(
              default_executor,
              stream_make(1),
              bad_bound,
              arolla.unspecified(),
              arolla.unspecified(),
              returns=0,
          )
      ).read_all(timeout=1)

    # Public kd.streams.foreach rejects internal bound functors.
    with self.assertRaisesRegex(
        ValueError, 'expected DATA_SLICE, got body_fn:'
    ):
      _ = kde_operators.kde.streams.foreach(
          stream_make(1), bad_bound, returns=0
      )
    plain_body = functor_factories.expr_fn(I.self)
    with self.assertRaisesRegex(
        ValueError, 'expected DATA_SLICE, got finalize_fn:'
    ):
      _ = kde_operators.kde.streams.foreach(
          stream_make(1), plain_body, finalize_fn=bad_bound, returns=0
      )
    with self.assertRaisesRegex(
        ValueError, 'expected DATA_SLICE, got condition_fn:'
    ):
      _ = kde_operators.kde.streams.foreach(
          stream_make(1), plain_body, condition_fn=bad_bound, returns=0
      )

  def test_view(self):
    self.assertTrue(
        view.has_koda_view(
            _stream_for_returns(
                I.executor,
                I.stream,
                I.body_fn,
                I.finalize_fn,
                I.condition_fn,
                returns=I.returns,
            )
        )
    )


if __name__ == '__main__':
  absltest.main()

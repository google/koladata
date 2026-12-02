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

"""Tests for DataSlice Py_tp_dealloc override."""

import gc
import sys
import weakref

from absl.testing import absltest
from arolla import arolla
from koladata.types import data_bag
from koladata.types import data_slice
from koladata.types import list_item
from koladata.types import schema_constants
from koladata.types import testing_clib

ds = data_slice.DataSlice.from_vals
bag = data_bag.DataBag.empty_mutable
is_cheap = testing_clib.is_cheap_to_destroy_data_slice

_MAX_CHEAP_BYTES = 256 * 1024


class DataSliceDeallocTest(absltest.TestCase):

  def test_is_cheap_scalar_and_bag(self):
    self.assertTrue(is_cheap(ds(42)))

    shared_db = bag()
    item = ds(42).with_bag(shared_db)
    self.assertTrue(is_cheap(item))
    del shared_db
    self.assertFalse(is_cheap(item))

    # Sharing DataSlice::Internal makes destroying either handle cheap.
    rewrapped = testing_clib.rewrap_data_slice(item)
    self.assertTrue(is_cheap(item))
    self.assertTrue(is_cheap(rewrapped))
    del rewrapped
    self.assertFalse(is_cheap(item))

  def test_is_cheap_expr_quote(self):
    quote = arolla.quote(arolla.L.x)
    for x, share_fn in (
        (ds(quote), testing_clib.rewrap_data_slice),
        (ds([quote]), lambda s: s.no_bag()),
    ):
      self.assertFalse(is_cheap(x))
      shared = share_fn(x)
      self.assertTrue(is_cheap(x))
      del shared
      self.assertFalse(is_cheap(x))

  def test_is_cheap_text_and_bytes(self):
    for unit in ('a', b'b'):
      self.assertTrue(is_cheap(ds(unit * _MAX_CHEAP_BYTES)))
      self.assertFalse(is_cheap(ds(unit * (_MAX_CHEAP_BYTES + 1))))
      self.assertTrue(is_cheap(ds([unit * 100])))
      self.assertFalse(is_cheap(ds([unit * (_MAX_CHEAP_BYTES + 1)])))

  def test_is_cheap_slices_and_shape(self):
    small = ds([1] * 5_000, schema_constants.INT32)
    self.assertTrue(is_cheap(small))
    shared_db = bag()
    self.assertTrue(is_cheap(small.with_bag(shared_db)))
    self.assertFalse(is_cheap(small.with_bag(bag())))

    large = ds([1] * 70_000, schema_constants.INT32)
    self.assertFalse(is_cheap(large))
    shared_impl = large.no_bag()
    self.assertTrue(is_cheap(large))
    del shared_impl
    self.assertFalse(is_cheap(large))

    # JaggedShape edges are intentionally not checked (so shared large 2D
    # shapes stay on-GIL); update if JaggedShape uniqueness is added.
    self.assertTrue(is_cheap(ds([[]] * 40_000, schema_constants.INT32)))

    # Isolated types_buffer and Unit (VoidBuffer) size boundaries.
    self.assertTrue(
        is_cheap(testing_clib.make_empty_with_types_buffer(_MAX_CHEAP_BYTES))
    )
    self.assertFalse(
        is_cheap(
            testing_clib.make_empty_with_types_buffer(_MAX_CHEAP_BYTES + 1)
        )
    )
    self.assertTrue(is_cheap(ds([arolla.present()] * _MAX_CHEAP_BYTES)))
    self.assertFalse(is_cheap(ds([arolla.present()] * (_MAX_CHEAP_BYTES + 1))))

  def test_sole_owned_databag_destroys_without_gil(self):
    for name, factory in (
        ('DataSlice', lambda: ds([1, 2, 3]).with_bag(data_bag.DataBag.empty())),
        ('DataItem', lambda: ds(42).with_bag(data_bag.DataBag.empty())),
        ('ListItem', lambda: bag().list([1, 2]).freeze_bag()),
    ):
      with self.subTest(case=name):
        obj = factory()
        testing_clib.attach_gil_observer(obj.get_bag())
        with_gil, without_gil = testing_clib.gil_observer_counts()
        del obj
        self.assertEqual(
            testing_clib.gil_observer_counts(), (with_gil, without_gil + 1)
        )

  def test_weakref_cleared_on_dealloc(self):
    db = bag()
    for name, factory in (
        ('DataSlice', lambda: ds([1, 2, 3])),
        ('DataItem', lambda: ds(42)),
        ('ListItem', lambda: db.list([1, 2])),
    ):
      with self.subTest(case=name):
        cleared = False

        def on_finalize(_):
          nonlocal cleared
          cleared = True

        obj = factory()
        ref = weakref.ref(obj, on_finalize)
        self.assertIs(ref(), obj)
        del obj
        self.assertIsNone(ref())
        self.assertTrue(cleared)

  def test_heaptype_refcount_balanced(self):
    db = bag()
    for cls, factory in (
        (data_slice.DataSlice, lambda: ds([1, 2, 3])),
        (list_item.ListItem, lambda: db.list([1, 2])),
    ):
      with self.subTest(cls=cls.__name__):
        gc.collect()
        base_rc = sys.getrefcount(cls)
        objs = [factory() for _ in range(10)]
        self.assertEqual(type(objs[0]), cls)
        del objs
        gc.collect()
        self.assertEqual(sys.getrefcount(cls), base_rc)

  def test_misregistered_qtype_dealloc(self):
    qtype = arolla.make_namedtuple_qtype(_ds_dealloc_test_field=arolla.INT32)
    cls = data_slice.DataSlice
    arolla.abc.register_qvalue_specialization(qtype, cls)
    try:
      gc.collect()
      base_rc = sys.getrefcount(cls)
      obj = arolla.namedtuple(_ds_dealloc_test_field=arolla.int32(1))
      self.assertIs(type(obj), cls)
      del obj
      gc.collect()
      self.assertEqual(sys.getrefcount(cls), base_rc)
    finally:
      arolla.abc.remove_qvalue_specialization(qtype)


if __name__ == '__main__':
  absltest.main()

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

"""Tests for DataBag Py_tp_dealloc override."""

import gc
import sys
import weakref

from absl.testing import absltest
from arolla import arolla
from koladata.types import data_bag
from koladata.types import data_slice
from koladata.types import testing_clib


class DataBagDeallocTest(absltest.TestCase):

  def test_sole_owned_databag_destroys_without_gil(self):
    db = data_bag.DataBag.empty()
    testing_clib.attach_gil_observer(db)
    with_gil, without_gil = testing_clib.gil_observer_counts()
    del db
    self.assertEqual(
        testing_clib.gil_observer_counts(), (with_gil, without_gil + 1)
    )

  def test_weakref_cleared_on_dealloc(self):
    ds = data_slice.DataSlice.from_vals(1).with_bag(
        data_bag.DataBag.empty_mutable()
    )
    cleared = False

    def on_finalize(_):
      nonlocal cleared
      cleared = True

    db = ds.get_bag()
    ref = weakref.ref(db, on_finalize)
    self.assertIs(ref(), db)
    del db
    self.assertIsNone(ref())
    self.assertTrue(cleared)

  def test_heaptype_refcount_balanced(self):
    cls = data_bag.DataBag
    gc.collect()
    base_rc = sys.getrefcount(cls)
    objs = [data_bag.DataBag.empty_mutable() for _ in range(10)]
    self.assertEqual(type(objs[0]), cls)
    del objs
    gc.collect()
    self.assertEqual(sys.getrefcount(cls), base_rc)

  def test_misregistered_qtype_dealloc(self):
    qtype = arolla.make_namedtuple_qtype(_db_dealloc_test_field=arolla.INT32)
    cls = data_bag.DataBag
    arolla.abc.register_qvalue_specialization(qtype, cls)
    try:
      gc.collect()
      base_rc = sys.getrefcount(cls)
      obj = arolla.namedtuple(_db_dealloc_test_field=arolla.int32(1))
      self.assertIs(type(obj), cls)
      del obj
      gc.collect()
      self.assertEqual(sys.getrefcount(cls), base_rc)
    finally:
      arolla.abc.remove_qvalue_specialization(qtype)


if __name__ == '__main__':
  absltest.main()

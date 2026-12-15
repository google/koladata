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

"""Tests for Koda caching clib."""

from absl.testing import absltest
from absl.testing import parameterized
from koladata import kd
from koladata.caching import clib


class LruCacheTest(parameterized.TestCase):

  def test_item_get_and_set(self):
    cache = clib.LruCache(10, extract_and_track_size=False)
    k1 = kd.uuid(x=1)
    v1 = kd.item(42)

    kd.testing.assert_equivalent(cache[k1], kd.item(None))

    cache[k1] = v1
    kd.testing.assert_equivalent(cache[k1], kd.item(42))

    cache[k1] = kd.item(100)
    kd.testing.assert_equivalent(cache[k1], kd.item(100))

  def test_item_invalid_key_type(self):
    cache = clib.LruCache(10, extract_and_track_size=False)
    with self.assertRaisesRegex(ValueError, 'ObjectId expected'):
      _ = cache[kd.item(123)]
    with self.assertRaises(TypeError):
      _ = cache[123]
    with self.assertRaisesRegex(ValueError, 'ObjectId expected'):
      _ = cache[kd.item('not_an_object_id')]
    with self.assertRaisesRegex(ValueError, 'ObjectId expected'):
      cache[kd.item(123)] = kd.item(1)

  def test_missing_item_key(self):
    cache = clib.LruCache(10, extract_and_track_size=False)
    kd.testing.assert_equivalent(cache[kd.item(None)], kd.item(None))

    cache[kd.item(None)] = kd.item(42)
    kd.testing.assert_equivalent(cache[kd.item(None)], kd.item(None))

  def test_slice_get_and_set(self):
    cache = clib.LruCache(10, extract_and_track_size=False)
    k1 = kd.uuid(x=1)
    k2 = kd.uuid(x=2)
    k3 = kd.uuid(x=3)

    kd.testing.assert_equivalent(
        cache[kd.slice([k1, k2, k3])], kd.slice([None, None, None])
    )

    cache[kd.slice([k1, k2])] = kd.slice([10, 20])
    kd.testing.assert_equivalent(cache[k1], kd.item(10))
    kd.testing.assert_equivalent(cache[k2], kd.item(20))
    kd.testing.assert_equivalent(cache[k3], kd.item(None))

    kd.testing.assert_equivalent(
        cache[kd.slice([k1, k2, k3])], kd.slice([10, 20, None])
    )

  def test_slice_multidimensional(self):
    cache = clib.LruCache(10, extract_and_track_size=False)
    k1, k2, k3, k4 = kd.uuid(k=1), kd.uuid(k=2), kd.uuid(k=3), kd.uuid(k=4)
    keys_slice = kd.slice([[k1, k2], [k3, k4]])
    values_slice = kd.slice([[1, 2], [3, 4]])

    cache[keys_slice] = values_slice
    kd.testing.assert_equivalent(cache[keys_slice], values_slice)

  def test_slice_empty_and_unknown(self):
    cache = clib.LruCache(10, extract_and_track_size=False)
    kd.testing.assert_equivalent(cache[kd.slice([])], kd.slice([]))
    kd.testing.assert_equivalent(
        cache[kd.slice([None, None])], kd.slice([None, None])
    )

    cache[kd.slice([], kd.OBJECT)] = kd.slice([])

  def test_slice_invalid_key_type(self):
    cache = clib.LruCache(10, extract_and_track_size=False)
    with self.assertRaisesRegex(ValueError, 'ObjectId expected'):
      _ = cache[kd.slice([1, 2])]
    with self.assertRaisesRegex(ValueError, 'ObjectId expected'):
      cache[kd.slice([1, 2])] = kd.slice([3, 4])

  def test_slice_broadcasting(self):
    cache = clib.LruCache(10, extract_and_track_size=False)
    k1, k2, k3 = kd.uuid(b=1), kd.uuid(b=2), kd.uuid(b=3)
    cache[kd.slice([k1, k2, k3])] = kd.item(99)
    kd.testing.assert_equivalent(
        cache[kd.slice([k1, k2, k3])], kd.slice([99, 99, 99])
    )

  def test_slice_set_ignores_missing_values(self):
    cache = clib.LruCache(10, extract_and_track_size=False)
    k1, k2 = kd.uuid(m=1), kd.uuid(m=2)
    cache[k1] = kd.item(10)
    cache[kd.slice([k1, k2])] = kd.slice([None, 20])

    kd.testing.assert_equivalent(cache[k1], kd.item(10))
    kd.testing.assert_equivalent(cache[k2], kd.item(20))

  def test_schema_aggregation(self):
    cache = clib.LruCache(10, extract_and_track_size=False)
    k1, k2 = kd.uuid(s=1), kd.uuid(s=2)
    cache[k1] = kd.item(10, kd.INT32)
    cache[k2] = kd.item('hello', kd.STRING)

    kd.testing.assert_equivalent(
        cache[kd.slice([k1, k2])], kd.slice([10, 'hello'], kd.OBJECT)
    )

  def test_caching_objects_with_databags(self):
    cache = clib.LruCache(10, extract_and_track_size=False)
    k1, k2 = kd.uuid(o=1), kd.uuid(o=2)
    obj1 = kd.obj(alpha=100, beta='hello')
    obj2 = kd.obj(alpha=200, beta='world')

    cache[k1] = obj1
    cache[k2] = obj2

    res1 = cache[k1]
    kd.testing.assert_equivalent(res1.alpha, kd.item(100))
    kd.testing.assert_equivalent(res1.beta, kd.item('hello'))

    res_slice = cache[kd.slice([k1, k2])]
    kd.testing.assert_equivalent(res_slice.alpha, kd.slice([100, 200]))
    kd.testing.assert_equivalent(
        res_slice.beta, kd.slice(['hello', 'world'])
    )

  def test_clear(self):
    cache = clib.LruCache(10, extract_and_track_size=False)
    k1, k2 = kd.uuid(c=1), kd.uuid(c=2)
    cache[kd.slice([k1, k2])] = kd.slice([1, 2])
    kd.testing.assert_equivalent(
        cache[kd.slice([k1, k2])], kd.slice([1, 2])
    )

    cache.clear()
    kd.testing.assert_equivalent(
        cache[kd.slice([k1, k2])], kd.slice([None, None])
    )

  def test_lru_eviction(self):
    cache = clib.LruCache(capacity=2, extract_and_track_size=False)
    k1, k2, k3 = kd.uuid(e=1), kd.uuid(e=2), kd.uuid(e=3)

    cache[k1] = kd.item('first')
    cache[k2] = kd.item('second')

    # Access k1 so k2 becomes least recently used.
    _ = cache[k1]

    cache[k3] = kd.item('third')

    kd.testing.assert_equivalent(cache[k1], kd.item('first'))
    kd.testing.assert_equivalent(cache[k2], kd.item(None))
    kd.testing.assert_equivalent(cache[k3], kd.item('third'))

  def test_extract_and_track_size_lru_eviction(self):
    cache = clib.LruCache(capacity=2000, extract_and_track_size=True)
    k1, k2, k3 = kd.uuid(v=1), kd.uuid(v=2), kd.uuid(v=3)

    cache[k1] = kd.item('a')
    cache[k2] = kd.item('b')

    kd.testing.assert_equivalent(cache[k1], kd.item('a'))
    kd.testing.assert_equivalent(cache[k2], kd.item('b'))

    # k3 size exceeds capacity; both k1 and k2 will be evicted.
    cache[k3] = kd.item('c' * 2000)

    kd.testing.assert_equivalent(cache[k1], kd.item(None))
    kd.testing.assert_equivalent(cache[k2], kd.item(None))
    kd.testing.assert_equivalent(cache[k3], kd.item('c' * 2000))

  def test_extract_and_track_size_databag_size_eviction(self):
    # db1 size is ~100-200 bytes
    db1 = kd.mutable_bag()
    small_obj = db1.obj(x=1)
    k1a = kd.uuid(s=1)
    k1b = kd.uuid(s=10)

    # db2 size exceeds 5000 bytes
    db2 = kd.mutable_bag()
    large_text = 'a' * 5000
    large_obj = db2.obj(text=large_text)
    k2 = kd.uuid(s=2)

    cache = clib.LruCache(capacity=2000, extract_and_track_size=True)
    cache[k1a] = small_obj
    cache[k1b] = small_obj
    kd.testing.assert_equivalent(cache[k1a].x, kd.item(1))
    kd.testing.assert_equivalent(cache[k1b].x, kd.item(1))

    # Storing large_obj exceeds 2000 bytes, causing eviction of both k1a, k1b.
    cache[k2] = large_obj
    kd.testing.assert_equivalent(cache[k1a], kd.item(None))
    kd.testing.assert_equivalent(cache[k1b], kd.item(None))
    kd.testing.assert_equivalent(cache[k2].text, kd.item(large_text))

  def test_extract_and_track_size_extraction_behavior(self):
    db = kd.mutable_bag()
    obj = db.obj(x=1, y=2)
    _ = db.obj(z=100)

    cache = clib.LruCache(capacity=10000, extract_and_track_size=True)
    k1 = kd.uuid(x=1)
    cache[k1] = obj

    res = cache[k1]
    kd.testing.assert_equivalent(res.x, kd.item(1))
    kd.testing.assert_equivalent(res.y, kd.item(2))
    kd.testing.assert_equivalent(obj.extract().get_bag(), res.get_bag())

  def test_merge_conflict(self):
    obj1 = kd.obj(x=1, y=2)
    obj2 = kd.obj(z=100)
    obj3 = kd.obj(z='abc', itemid=obj2.get_itemid())

    cache = clib.LruCache(capacity=10000, extract_and_track_size=True)
    cache[kd.uuid(x=1)] = obj1
    cache[kd.uuid(x=2)] = obj2
    cache[kd.uuid(x=3)] = obj3

    kd.testing.assert_equivalent(cache[kd.uuid(x=3)].z, kd.item('abc'))

    res = cache[kd.uuid(x=kd.slice([1, 2]))]
    kd.testing.assert_equivalent(res.S[0].x, kd.item(1))
    kd.testing.assert_equivalent(res.S[0].y, kd.item(2))
    kd.testing.assert_equivalent(res.S[1].z, kd.item(100))

    with self.assertRaisesRegex(
        ValueError, "the values of attribute 'z' are different: 100 vs 'abc'"
    ):
      _ = cache[kd.uuid(x=kd.slice([1, 2, 3]))]

  def test_extract_and_track_size_get_result_is_whole(self):
    cache = clib.LruCache(capacity=10000, extract_and_track_size=True)
    k1, k2 = kd.uuid(w=1), kd.uuid(w=2)
    cache[kd.slice([k1, k2])] = kd.slice([kd.obj(x=1), kd.obj(x=2)])

    res = cache[kd.slice([k1, k2])]
    # Whole slices skip extraction and return the exact same DataBag.
    self.assertEqual(
        res.extract().get_bag().fingerprint, res.get_bag().fingerprint
    )


if __name__ == '__main__':
  absltest.main()

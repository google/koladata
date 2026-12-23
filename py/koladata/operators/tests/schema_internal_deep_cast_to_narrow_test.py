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
from absl.testing import parameterized
from arolla import arolla
from koladata.expr import input_container
from koladata.expr import view
from koladata.operators import kde_operators
from koladata.operators.tests.util import qtypes
from koladata.testing import testing
from koladata.types import data_bag
from koladata.types import data_slice
from koladata.types import literal_operator
from koladata.types import schema_constants

I = input_container.InputContainer('I')

ds = data_slice.DataSlice.from_vals
kd = kde_operators.kd
kde = kde_operators.kde

DATA_SLICE = qtypes.DATA_SLICE
INT32 = schema_constants.INT32
INT64 = schema_constants.INT64
FLOAT32 = schema_constants.FLOAT32
FLOAT64 = schema_constants.FLOAT64
BOOLEAN = schema_constants.BOOLEAN
MASK = schema_constants.MASK
BYTES = schema_constants.BYTES
STRING = schema_constants.STRING
ITEMID = schema_constants.ITEMID
SCHEMA = schema_constants.SCHEMA
OBJECT = schema_constants.OBJECT
NONE = schema_constants.NONE

INT32_MIN = -(1 << 31)
INT32_MAX = (1 << 31) - 1

DB = data_bag.DataBag.empty_mutable()
ENTITY = DB.new(x=1)


class SchemaInternalDeepCastToNarrowTest(parameterized.TestCase):

  @parameterized.parameters(
      # Primitive implicit widening.
      (ds(1), INT32, ds(1)),
      (ds(1), INT64, ds(1, INT64)),
      (ds(1), FLOAT32, ds(1.0, FLOAT32)),
      (ds(1), FLOAT64, ds(1.0, FLOAT64)),
      (ds(1, INT64), FLOAT32, ds(1.0, FLOAT32)),
      (ds(1.5, FLOAT32), FLOAT64, ds(1.5, FLOAT64)),
      (ds(None), INT64, ds(None, INT64)),
      (ds(None), STRING, ds(None, STRING)),
      (ds(None), ITEMID, ds(None, ITEMID)),
      (ds(None), OBJECT, ds(None, OBJECT)),
      (ds(None), ENTITY.get_schema(), ds(None, ENTITY.get_schema())),
      (
          kd.new(x=ds(None)),
          kd.uu_schema(x=OBJECT),
          kd.uu_schema(x=OBJECT).new(x=ds(None, OBJECT)),
      ),
      # Narrowing OBJECT primitives and schemas at root.
      (kd.to_object(INT32), SCHEMA, INT32),
      (ds(1, OBJECT), INT64, ds(1, INT64)),
      (ds([1, 2.5], OBJECT), FLOAT64, ds([1.0, 2.5], FLOAT64)),
      (ds(None, OBJECT), STRING, ds(None, STRING)),
      (ds(None, OBJECT), ITEMID, ds(None, ITEMID)),
      (ds(None, OBJECT), NONE, ds(None, NONE)),
      (ds(None, OBJECT), ENTITY.get_schema(), ds(None, ENTITY.get_schema())),
      # Casting to OBJECT at root.
      (ds(1), OBJECT, ds(1, OBJECT)),
      (ds([1, 'a'], OBJECT), OBJECT, ds([1, 'a'], OBJECT)),
      # Structs with compatible widening.
      (ENTITY, ENTITY.get_schema(), ENTITY),
      (ENTITY.embed_schema(), ENTITY.get_schema(), ENTITY),
      (
          kd.list([1, 2, 3], item_schema=INT32),
          kd.schema.list_schema(INT64),
          kd.list([1, 2, 3], item_schema=INT64),
      ),
      (
          kd.list([1, 2.5], item_schema=OBJECT),
          kd.schema.list_schema(FLOAT64),
          kd.list([1.0, 2.5], item_schema=FLOAT64),
      ),
      (
          kd.dict({1: 2, 3: 4}),
          kd.schema.dict_schema(INT64, FLOAT64),
          kd.dict({1: 2.0, 3: 4.0}, key_schema=INT64, value_schema=FLOAT64),
      ),
      (
          kd.new(ref=ENTITY.get_itemid()),
          kd.uu_schema(ref=ITEMID),
          kd.uu_schema(ref=ITEMID).new(ref=ENTITY.get_itemid()),
      ),
      (
          kd.new(s=INT32),
          kd.uu_schema(s=SCHEMA),
          kd.uu_schema(s=SCHEMA).new(s=INT32),
      ),
      (
          kd.new(s=kd.to_object(INT32)),
          kd.uu_schema(s=SCHEMA),
          kd.uu_schema(s=SCHEMA).new(s=INT32),
      ),
      (
          kd.new(x=ds(None, OBJECT)),
          kd.uu_schema(x=INT64),
          kd.uu_schema(x=INT64).new(x=ds(None, INT64)),
      ),
      (
          kd.new(x=ds(None, OBJECT)),
          kd.uu_schema(x=ITEMID),
          kd.uu_schema(x=ITEMID).new(x=ds(None, ITEMID)),
      ),
  )
  def test_eval(self, x, schema, expected):
    res = kd.schema.internal_deep_cast_to_narrow(x, schema)
    testing.assert_equivalent(res, expected)

  def test_same_schema_id(self):
    bag1 = data_bag.DataBag.empty_mutable()
    bag2 = data_bag.DataBag.empty_mutable()
    entity = bag1.new(x=1)
    schema = entity.get_schema().with_bag(bag2)
    schema.x = INT64
    testing.assert_equivalent(
        kd.schema.internal_deep_cast_to_narrow(entity, schema),
        kd.new(x=ds(1, INT64)),
        schemas_equality=False,
    )

    # Incompatible same-schema-ID narrowing is rejected unless
    # allow_numeric_narrowing=True.
    e_i64 = bag1.new(x=ds(7, INT64))
    schema_i32 = e_i64.get_schema().with_bag(bag2)
    schema_i32.x = INT32
    with self.assertRaisesRegex(ValueError, 'cannot be cast to entity schema'):
      kd.schema.internal_deep_cast_to_narrow(e_i64, schema_i32)
    testing.assert_equivalent(
        kd.schema.internal_deep_cast_to_narrow(
            e_i64, schema_i32, allow_numeric_narrowing=True
        ),
        kd.new(x=ds(7, INT32)),
        schemas_equality=False,
    )

  def test_object_target_smoke(self):
    inner = kd.new(v=10)
    root = kd.new(x=1, inner=inner)
    res_obj = kd.schema.internal_deep_cast_to_narrow(root, OBJECT)
    expected_inner = kd.obj(itemid=inner.get_itemid(), v=ds(10, OBJECT))
    testing.assert_equivalent(
        res_obj,
        kd.obj(itemid=root.get_itemid(), x=ds(1, OBJECT), inner=expected_inner),
        ids_equality=True,
    )

    target = kd.schema.new_schema(x=INT64, inner=OBJECT)
    testing.assert_equivalent(
        kd.schema.internal_deep_cast_to_narrow(root, target),
        target.new(
            itemid=root.get_itemid(), x=ds(1, INT64), inner=expected_inner
        ),
        ids_equality=True,
    )

  def test_root_object_heterogeneous_smoke(self):
    a1 = kd.new(v=5)
    a2 = kd.new(w='hi')
    o1 = kd.obj(x=1, a=a1)
    o2 = kd.obj(x=2.5, a=a2)
    target = kd.schema.new_schema(x=FLOAT64, a=OBJECT)
    res = kd.schema.internal_deep_cast_to_narrow(
        kd.slice([o1, o2, None]), target
    )
    testing.assert_equivalent(
        res,
        kd.slice([
            target.new(
                itemid=o1.get_itemid(),
                x=ds(1.0, FLOAT64),
                a=kd.obj(itemid=a1.get_itemid(), v=ds(5, OBJECT)),
            ),
            target.new(
                itemid=o2.get_itemid(),
                x=ds(2.5, FLOAT64),
                a=kd.obj(itemid=a2.get_itemid(), w=ds('hi', OBJECT)),
            ),
            None,
        ]),
        ids_equality=True,
    )

  def test_dict_as_entity(self):
    target = kd.schema.new_schema(x=INT64, y=STRING, z=OBJECT)
    z_val = kd.new(v=42)
    d = kd.dict(
        {'x': 1, 'y': 'hello', 'z': z_val, 'extra': 99}, value_schema=OBJECT
    )
    res = kd.schema.internal_deep_cast_to_narrow(
        d, target, allow_dict_as_entity=True
    )
    testing.assert_equivalent(
        res,
        target.new(
            itemid=res.get_itemid(),
            x=ds(1, INT64),
            y=ds('hello', STRING),
            z=kd.obj(itemid=z_val.get_itemid(), v=ds(42, OBJECT)),
        ),
        ids_equality=True,
    )

    with self.subTest('non_string_object_key_ignored'):
      d_obj_keys = kd.dict(
          {'x': 1, 2: 'ignored'}, key_schema=OBJECT, value_schema=OBJECT
      )
      res_obj = kd.schema.internal_deep_cast_to_narrow(
          d_obj_keys, kd.schema.new_schema(x=INT64), allow_dict_as_entity=True
      )
      testing.assert_equal(res_obj.x.no_bag(), ds(1, INT64))

  def test_dict_as_entity_narrowing_error(self):
    target = kd.schema.new_schema(x=INT64)
    d = kd.dict({'x': '123'}, value_schema=OBJECT)
    with self.assertRaisesRegex(
        ValueError, 'unsupported narrowing cast from STRING to INT64'
    ):
      kd.schema.internal_deep_cast_to_narrow(
          d, target, allow_dict_as_entity=True
      )

  def test_named_schema_and_metadata(self):
    target = kd.with_metadata(kd.named_schema('Foo', x=FLOAT64), doc='test')
    res = kd.schema.internal_deep_cast_to_narrow(kd.new(x=1), target)
    testing.assert_equivalent(res, target.new(x=1.0))
    testing.assert_equivalent(
        kd.get_metadata(res.get_schema()), kd.get_metadata(target)
    )

  def test_nofollow_schemas_raise(self):
    inner = kd.new(v=1)
    nf_inner = kd.nofollow(inner)
    for name, src, target in (
        ('root_to_object', nf_inner, OBJECT),
        ('root_target_nofollow', inner, nf_inner.get_schema()),
    ):
      with self.subTest(name):
        with self.assertRaisesRegex(ValueError, 'NoFollow schema'):
          kd.schema.internal_deep_cast_to_narrow(src, target)

  @parameterized.parameters(
      (ds(1, INT64), INT32),
      (ds(None, INT64), INT32),
      (ds(1.5, FLOAT64), FLOAT32),
      (ds(1.5, FLOAT32), INT32),
      (ds(1.5, FLOAT32), INT64),
      (ds(1.5, FLOAT64), INT32),
      (ds(1), STRING),
      (ds('1'), INT32),
      (ds(None, STRING), INT32),
      (ds(True), INT32),
      (ds(1), BOOLEAN),
      (ds(True), MASK),
      (ds(arolla.present()), BOOLEAN),
      (ds(b'abc'), STRING),
      (ds('abc'), BYTES),
      (ENTITY, ITEMID),
      (ENTITY, NONE),
      (ENTITY.get_itemid(), OBJECT),
      (ds(None, ITEMID), OBJECT),
      (INT32, OBJECT),
      (ds(None, SCHEMA), OBJECT),
      (ENTITY.get_schema(), OBJECT),
      # OBJECT with incompatible primitive / entity / schema values.
      (ds([1, '2'], OBJECT), STRING),
      (ds(1.5, OBJECT), INT64),
      (ds('123', OBJECT), INT32),
      (ds(1, OBJECT), ITEMID),
      (ENTITY.embed_schema(), ITEMID),
      (ds(1, OBJECT), NONE),
      (kd.obj(kd.new(a=1)), INT32),
      (kd.to_object(1), SCHEMA),
      (kd.slice([ENTITY.get_schema()], OBJECT), SCHEMA),
      (kd.to_object(ds(1, INT64)), INT32),
  )
  def test_narrowing_errors(self, x, schema):
    for name, src, dst in (
        ('root', x, schema),
        ('nested', kd.new(x=x), kd.schema.new_schema(x=schema)),
    ):
      with self.subTest(name):
        with self.assertRaises(ValueError):
          kd.schema.internal_deep_cast_to_narrow(src, dst)

  @parameterized.parameters(
      (
          kd.list([kd.obj(x=1), kd.obj(x='2')], item_schema=OBJECT),
          kd.schema.list_schema(kd.schema.new_schema(x=STRING)),
      ),
      (
          kd.slice([kd.obj(x=1), kd.obj(x=2.5)]),
          kd.schema.new_schema(x=INT64),
      ),
      (
          kd.list([1, '2'], item_schema=OBJECT),
          kd.schema.list_schema(STRING),
      ),
      (
          kd.list([1.5], item_schema=OBJECT),
          kd.schema.list_schema(INT64),
      ),
  )
  def test_nested_dynamic_object_errors(self, x, schema):
    with self.assertRaises(ValueError):
      kd.schema.internal_deep_cast_to_narrow(x, schema)

  def test_deep_diff_error_message(self):
    with self.assertRaisesRegex(
        ValueError,
        r'DataSlice with schema ENTITY\(x=INT64\).*\n\ncannot be cast to'
        r' entity schema ENTITY\(x=INT32\).*;\n\nmodified:\n'
        r'old_schema\.x:\nDataItem\(INT64, schema: SCHEMA\)\n'
        r'-> new_schema\.x:\nDataItem\(INT32, schema: SCHEMA\)',
    ):
      kd.schema.internal_deep_cast_to_narrow(
          kd.new(x=ds(1, INT64)), kd.schema.new_schema(x=INT32)
      )

  @parameterized.parameters(
      (
          ds(
              [
                  1.5,
                  None,
                  -2.25,
                  1.0 / 3.0,
                  1e308,
                  -1e308,
                  float('inf'),
                  float('-inf'),
                  float('nan'),
              ],
              FLOAT64,
          ),
          FLOAT32,
          ds(
              [
                  1.5,
                  None,
                  -2.25,
                  1.0 / 3.0,
                  float('inf'),
                  float('-inf'),
                  float('inf'),
                  float('-inf'),
                  float('nan'),
              ],
              FLOAT32,
          ),
      ),
      (ds(None, INT64), INT32, ds(None, INT32)),
      (
          kd.new(x=ds(None, INT64)),
          kd.uu_schema(x=INT32),
          kd.uu_schema(x=INT32).new(x=None),
      ),
      (
          kd.dict({1: 1.5, 2: -2.25}, key_schema=INT64, value_schema=FLOAT64),
          kd.schema.dict_schema(INT32, FLOAT32),
          kd.dict({1: 1.5, 2: -2.25}, key_schema=INT32, value_schema=FLOAT32),
      ),
      (
          ds([INT32_MIN, 0, None, INT32_MAX], INT64),
          INT32,
          ds([INT32_MIN, 0, None, INT32_MAX], INT32),
      ),
      (ds(42, INT64), INT32, ds(42, INT32)),
      (
          ds([1, ds(2.5, FLOAT64)], OBJECT),
          FLOAT32,
          ds([1.0, 2.5], FLOAT32),
      ),
      (
          ds([ds(1, INT64), 2], OBJECT),
          INT32,
          ds([1, 2], INT32),
      ),
      (
          kd.new(
              f=ds(1.5, FLOAT64),
              i=ds(INT32_MAX, INT64),
              o_f=ds(2.5, FLOAT64).embed_schema(),
              o_i=ds(INT32_MIN, INT64).embed_schema(),
          ),
          kd.uu_schema(f=FLOAT32, i=INT32, o_f=FLOAT32, o_i=INT32),
          kd.uu_schema(f=FLOAT32, i=INT32, o_f=FLOAT32, o_i=INT32).new(
              f=ds(1.5, FLOAT32),
              i=ds(INT32_MAX, INT32),
              o_f=ds(2.5, FLOAT32),
              o_i=ds(INT32_MIN, INT32),
          ),
      ),
  )
  def test_allow_numeric_narrowing(self, x, target, expected):
    res = kd.schema.internal_deep_cast_to_narrow(
        x, target, allow_numeric_narrowing=True
    )
    testing.assert_equivalent(res, expected)

  def test_allow_numeric_narrowing_int64_overflow(self):
    for bad_val in (INT32_MIN - 1, INT32_MAX + 1):
      for x, target in (
          (ds(bad_val, INT64), INT32),
          (ds([1, bad_val], INT64), INT32),
          (kd.new(x=ds(bad_val, INT64)), kd.schema.new_schema(x=INT32)),
          (ds([1, ds(bad_val, INT64)], OBJECT), INT32),
          (
              kd.dict({bad_val: 1.0}, key_schema=INT64, value_schema=FLOAT64),
              kd.schema.dict_schema(INT32, FLOAT32),
          ),
      ):
        with self.assertRaisesRegex(ValueError, r'cannot cast .* to int32'):
          kd.schema.internal_deep_cast_to_narrow(
              x, target, allow_numeric_narrowing=True
          )

  def test_allow_numeric_narrowing_errors(self):
    for x, target in (
        (ds(1.5, FLOAT32), INT32),
        (ds(1.5, FLOAT64), INT32),
        (ds(1.5, FLOAT64), INT64),
        (ds(1.5, OBJECT), INT32),
        (ds([1, '2'], OBJECT), INT32),
        (ds('1', STRING), INT32),
        (ds(True, BOOLEAN), INT32),
        (kd.new(x=ds(1.5, FLOAT64)), kd.schema.new_schema(x=INT32)),
    ):
      with self.assertRaises(ValueError):
        kd.schema.internal_deep_cast_to_narrow(
            x, target, allow_numeric_narrowing=True
        )
    with self.assertRaisesRegex(ValueError, 'cannot find a common schema'):
      kd.schema.internal_deep_cast_to_narrow(
          kd.obj(x=1), INT32, allow_numeric_narrowing=True
      )
    with self.assertRaisesRegex(
        ValueError,
        'unsupported narrowing cast to STRING for the given OBJECT DataSlice',
    ):
      kd.schema.internal_deep_cast_to_narrow(
          ds([1, '2'], OBJECT), STRING, allow_numeric_narrowing=True
      )

  def test_invalid_allow_numeric_narrowing_flag_error(self):
    for bad_flag in (ds(None, BOOLEAN), ds([True]), ds(1)):
      with self.subTest(bad_flag=bad_flag):
        with self.assertRaisesRegex(ValueError, 'allow_numeric_narrowing'):
          kd.schema.internal_deep_cast_to_narrow(
              ds(1), INT32, allow_numeric_narrowing=bad_flag
          )

  def test_attr_flags(self):
    inner_schema = kd.uu_schema(a=FLOAT64, c=STRING)
    outer_schema = kd.uu_schema(x=INT64, y=inner_schema)
    testing.assert_equivalent(
        kd.schema.internal_deep_cast_to_narrow(
            kd.new(x=1, y=kd.new(a=2, b=3)),
            outer_schema,
            allow_removing_attrs=True,
            allow_new_attrs=True,
        ),
        outer_schema.new(x=1, y=inner_schema.new(a=2.0)),
    )

    s = kd.slice([kd.obj(x=1, y=2), kd.obj(x=3)])
    target = kd.schema.new_schema(x=INT64)
    for name, src, dst, err_regex in (
        ('removing_attrs', kd.new(x=1, y=2), target, 'cannot be cast'),
        (
            'new_attrs',
            kd.new(x=1),
            kd.schema.new_schema(x=INT64, y=INT64),
            'cannot be cast',
        ),
        (
            'dynamic_object_removing_attrs',
            s,
            target,
            "attribute 'y' is missing",
        ),
    ):
      with self.subTest(name):
        with self.assertRaisesRegex(ValueError, err_regex):
          kd.schema.internal_deep_cast_to_narrow(src, dst)
    res = kd.schema.internal_deep_cast_to_narrow(
        s, target, allow_removing_attrs=True
    )
    testing.assert_equal(res.x.no_bag(), ds([1, 3], INT64))

  def test_not_schema_error(self):
    with self.assertRaisesRegex(
        ValueError, "schema's schema must be SCHEMA, got: INT32"
    ):
      kd.schema.internal_deep_cast_to_narrow(ds(1), ds(1))

  def test_qtype_signatures(self):
    arolla.testing.assert_qtype_signatures(
        kde.schema.internal_deep_cast_to_narrow,
        [(DATA_SLICE,) * n for n in range(3, 8)],
        # Limit the allowed qtypes to speed up the test.
        possible_qtypes=(
            qtypes.DATA_SLICE,
            qtypes.DATA_BAG,
            arolla.INT64,
        ),
    )

  def test_boxing(self):
    testing.assert_equal(
        kde.schema.internal_deep_cast_to_narrow(1, INT64),
        arolla.abc.bind_op(
            kde.schema.internal_deep_cast_to_narrow,
            literal_operator.literal(ds(1)),
            literal_operator.literal(INT64),
            literal_operator.literal(ds(False)),
            literal_operator.literal(ds(False)),
            literal_operator.literal(ds(False)),
            literal_operator.literal(ds(False)),
        ),
    )

  def test_view(self):
    self.assertTrue(
        view.has_koda_view(kde.schema.internal_deep_cast_to_narrow(I.x, I.y))
    )

  def test_repr(self):
    self.assertEqual(
        repr(kde.schema.internal_deep_cast_to_narrow(I.x, I.schema)),
        'kd.schema.internal_deep_cast_to_narrow(I.x, I.schema,'
        ' allow_removing_attrs=DataItem(False, schema: BOOLEAN),'
        ' allow_new_attrs=DataItem(False, schema: BOOLEAN),'
        ' allow_dict_as_entity=DataItem(False, schema: BOOLEAN),'
        ' allow_numeric_narrowing=DataItem(False, schema: BOOLEAN))',
    )


if __name__ == '__main__':
  absltest.main()

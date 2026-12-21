// Copyright 2025 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
#include "koladata/internal/op_utils/deep_clone.h"

#include <cstdint>
#include <functional>
#include <initializer_list>
#include <optional>
#include <utility>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/status/status.h"
#include "absl/status/status_matchers.h"
#include "absl/types/span.h"
#include "arolla/dense_array/dense_array.h"
#include "arolla/qtype/qtype_traits.h"
#include "arolla/util/bytes.h"
#include "arolla/util/text.h"
#include "koladata/internal/data_bag.h"
#include "koladata/internal/data_item.h"
#include "koladata/internal/data_slice.h"
#include "koladata/internal/dtype.h"
#include "koladata/internal/object_id.h"
#include "koladata/internal/schema_attrs.h"
#include "koladata/internal/testing/deep_op_utils.h"
#include "koladata/internal/testing/matchers.h"
#include "koladata/internal/uuid_object.h"
#include "koladata/internal/uuid_schemas.h"
#include "koladata/test_utils.h"

namespace koladata::internal {
namespace {

using ::absl_testing::StatusIs;
using ::arolla::CreateDenseArray;
using ::koladata::internal::testing::DataBagEqual;
using ::testing::HasSubstr;

using testing::deep_op_utils::DeepOpTest;
using testing::deep_op_utils::test_param_values;

class DeepCloneTest : public DeepOpTest {};

INSTANTIATE_TEST_SUITE_P(MainOrFallback, DeepCloneTest,
                         ::testing::ValuesIn(test_param_values));

TEST_P(DeepCloneTest, ShallowEntitySlice) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto obj_ids = AllocateEmptyObjects(3);
  auto a0 = obj_ids[0];
  auto a1 = obj_ids[1];
  auto a2 = obj_ids[2];
  auto int_dtype = DataItem(schema::kInt32);
  auto schema = AllocateSchema();

  TriplesT schema_triples = {{schema, {{"x", int_dtype}, {"y", int_dtype}}}};
  TriplesT data_triples = {{a0, {{"x", DataItem(1)}, {"y", DataItem(4)}}},
                           {a1, {{"x", DataItem(2)}, {"y", DataItem(5)}}},
                           {a2, {{"x", DataItem(3)}, {"y", DataItem(6)}}}};
  SetSchemaTriples(*db, schema_triples);
  SetDataTriples(*db, data_triples);
  SetSchemaTriples(*db, GenSchemaTriplesFoTests());
  SetDataTriples(*db, GenDataTriplesForTest());

  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(auto result_slice, DeepCloneOp(result_db.get())(
                                              obj_ids, schema, *GetMainDb(db),
                                              {GetFallbackDb(db).get()}));
  EXPECT_EQ(result_slice.size(), 3);
  EXPECT_NE(result_slice[0], a0);
  EXPECT_NE(result_slice[1], a1);
  EXPECT_NE(result_slice[2], a2);
  TriplesT expected_data_triples = {
      {result_slice[0], {{"x", DataItem(1)}, {"y", DataItem(4)}}},
      {result_slice[1], {{"x", DataItem(2)}, {"y", DataItem(5)}}},
      {result_slice[2], {{"x", DataItem(3)}, {"y", DataItem(6)}}}};
  TriplesT expected_schema_triples = {
      {schema, {{"x", int_dtype}, {"y", int_dtype}}}};
  auto expected_db = DataBagImpl::CreateEmptyDatabag();
  SetDataTriples(*expected_db, expected_data_triples);
  SetSchemaTriples(*expected_db, expected_schema_triples);
  ASSERT_NE(result_db.get(), db.get());
  EXPECT_THAT(result_db, DataBagEqual(expected_db));
  EXPECT_EQ(result_slice.allocation_ids().size(),
            obj_ids.allocation_ids().size());
}

TEST_P(DeepCloneTest, DeepEntitySlice) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto obj_ids = AllocateEmptyObjects(6);
  auto a0 = obj_ids[0];
  auto a1 = obj_ids[1];
  auto a2 = obj_ids[2];
  auto b0 = obj_ids[3];
  auto b1 = obj_ids[4];
  auto b2 = obj_ids[5];
  auto ds =
      DataSliceImpl::Create(arolla::CreateDenseArray<DataItem>({a0, a1, a2}));
  auto schema_a = AllocateSchema();
  auto schema_b = AllocateSchema();
  TriplesT data_triples = {{a0, {{"self", a0}, {"b", b0}}},
                           {a1, {{"self", a1}, {"b", b1}}},
                           {a2, {{"self", a2}, {"b", b2}}},
                           {b0, {{"self", b0}}},
                           {b1, {{"self", b1}}},
                           {b2, {{"self", b2}}}};
  TriplesT schema_triples = {{schema_a, {{"self", schema_a}, {"b", schema_b}}},
                             {schema_b, {{"self", schema_b}}}};
  SetDataTriples(*db, data_triples);
  SetSchemaTriples(*db, schema_triples);
  SetSchemaTriples(*db, GenSchemaTriplesFoTests());
  SetDataTriples(*db, GenDataTriplesForTest());

  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(auto result_slice, DeepCloneOp(result_db.get())(
                                              ds, schema_a, *GetMainDb(db),
                                              {GetFallbackDb(db).get()}));

  EXPECT_EQ(result_slice.size(), 3);
  EXPECT_EQ(result_slice.allocation_ids().size(), ds.allocation_ids().size());
  EXPECT_NE(result_slice[0], a0);
  EXPECT_NE(result_slice[1], a1);
  EXPECT_NE(result_slice[2], a2);
  ASSERT_OK_AND_ASSIGN(auto result_b, result_db->GetAttr(result_slice, "b"));
  ASSERT_OK_AND_ASSIGN(auto result_b_schema,
                       result_db->GetSchemaAttr(schema_a, "b"));
  EXPECT_EQ(result_b_schema, schema_b);
  EXPECT_NE(result_b[0], b0);
  EXPECT_NE(result_b[1], b1);
  EXPECT_NE(result_b[2], b2);
  auto expected_db = DataBagImpl::CreateEmptyDatabag();
  TriplesT expected_data_triples = {
      {result_slice[0], {{"self", result_slice[0]}, {"b", result_b[0]}}},
      {result_slice[1], {{"self", result_slice[1]}, {"b", result_b[1]}}},
      {result_slice[2], {{"self", result_slice[2]}, {"b", result_b[2]}}},
      {result_b[0], {{"self", result_b[0]}}},
      {result_b[1], {{"self", result_b[1]}}},
      {result_b[2], {{"self", result_b[2]}}},
  };
  TriplesT expected_schema_triples = {
      {schema_a, {{"self", schema_a}, {"b", result_b_schema}}},
      {result_b_schema, {{"self", result_b_schema}}},
  };
  SetDataTriples(*expected_db, expected_data_triples);
  SetSchemaTriples(*expected_db, expected_schema_triples);
  ASSERT_NE(result_db.get(), db.get());
  EXPECT_THAT(result_db, DataBagEqual(expected_db));
}

TEST_P(DeepCloneTest, DeepEntitySliceBigAlloc) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto alloc_id = Allocate(1000 * 1000);
  auto oth_alloc_id = Allocate(10 * kSmallAllocMaxCapacity);
  auto a0 = DataItem(alloc_id.ObjectByOffset(0));
  auto a1 = DataItem(alloc_id.ObjectByOffset(1));
  auto a2 = DataItem(alloc_id.ObjectByOffset(237));
  auto b0 = DataItem(alloc_id.ObjectByOffset(300 * 1000));
  auto b1 = DataItem(oth_alloc_id.ObjectByOffset(0));
  auto b2 = DataItem(oth_alloc_id.ObjectByOffset(kSmallAllocMaxCapacity + 1));
  auto ds =
      DataSliceImpl::Create(arolla::CreateDenseArray<DataItem>({a0, a1, a2}));
  auto schema_a = AllocateSchema();
  auto schema_b = AllocateSchema();
  TriplesT data_triples = {{a0, {{"self", a0}, {"b", b0}}},
                           {a1, {{"self", a1}, {"b", b1}}},
                           {a2, {{"self", a2}, {"b", b2}}},
                           {b0, {{"self", b0}}},
                           {b1, {{"self", b1}}},
                           {b2, {{"self", b2}}}};
  TriplesT schema_triples = {
      {schema_a,
       {{schema::kSchemaNameAttr, DataItem(arolla::Text("schema_a"))},
        {"self", schema_a},
        {"b", schema_b}}},
      {schema_b, {{"self", schema_b}}}};
  SetDataTriples(*db, data_triples);
  SetSchemaTriples(*db, schema_triples);
  SetSchemaTriples(*db, GenSchemaTriplesFoTests());
  SetDataTriples(*db, GenDataTriplesForTest());

  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(auto result_slice, DeepCloneOp(result_db.get())(
                                              ds, schema_a, *GetMainDb(db),
                                              {GetFallbackDb(db).get()}));

  EXPECT_EQ(result_slice.size(), 3);
  EXPECT_EQ(result_slice.allocation_ids().size(), 1);
  EXPECT_NE(result_slice[0], a0);
  EXPECT_NE(result_slice[1], a1);
  EXPECT_NE(result_slice[2], a2);
  ASSERT_OK_AND_ASSIGN(auto result_b, result_db->GetAttr(result_slice, "b"));
  ASSERT_OK_AND_ASSIGN(auto result_b_schema,
                       result_db->GetSchemaAttr(schema_a, "b"));
  EXPECT_EQ(result_b_schema, schema_b);
  EXPECT_NE(result_b[0], b0);
  EXPECT_NE(result_b[1], b1);
  EXPECT_NE(result_b[2], b2);
  auto expected_db = DataBagImpl::CreateEmptyDatabag();
  TriplesT expected_data_triples = {
      {result_slice[0], {{"self", result_slice[0]}, {"b", result_b[0]}}},
      {result_slice[1], {{"self", result_slice[1]}, {"b", result_b[1]}}},
      {result_slice[2], {{"self", result_slice[2]}, {"b", result_b[2]}}},
      {result_b[0], {{"self", result_b[0]}}},
      {result_b[1], {{"self", result_b[1]}}},
      {result_b[2], {{"self", result_b[2]}}},
  };
  SetDataTriples(*expected_db, expected_data_triples);
  SetSchemaTriples(*expected_db, schema_triples);
  ASSERT_NE(result_db.get(), db.get());
  EXPECT_THAT(result_db, DataBagEqual(expected_db));

  EXPECT_EQ(result_slice[0].value<ObjectId>().Offset(),
            a0.value<ObjectId>().Offset());
  EXPECT_EQ(result_slice[1].value<ObjectId>().Offset(),
            a1.value<ObjectId>().Offset());
  EXPECT_EQ(result_slice[2].value<ObjectId>().Offset(),
            a2.value<ObjectId>().Offset());
  EXPECT_EQ(result_b[0].value<ObjectId>().Offset(),
            b0.value<ObjectId>().Offset());
  EXPECT_EQ(result_b[1].value<ObjectId>().Offset(),
            b1.value<ObjectId>().Offset());
  EXPECT_EQ(result_b[2].value<ObjectId>().Offset(),
            b2.value<ObjectId>().Offset());
  EXPECT_NE(AllocationId(result_slice[0].value<ObjectId>()),
            AllocationId(result_b[1].value<ObjectId>()));
  EXPECT_EQ(AllocationId(result_slice[1].value<ObjectId>()),
            AllocationId(result_slice[0].value<ObjectId>()));
  EXPECT_EQ(AllocationId(result_slice[2].value<ObjectId>()),
            AllocationId(result_slice[0].value<ObjectId>()));
  EXPECT_EQ(AllocationId(result_b[0].value<ObjectId>()),
            AllocationId(result_slice[0].value<ObjectId>()));
  EXPECT_EQ(AllocationId(result_b[2].value<ObjectId>()),
            AllocationId(result_b[1].value<ObjectId>()));
}

TEST_P(DeepCloneTest, ShallowListsSlice) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto lists = AllocateEmptyLists(3);
  auto values =
      DataSliceImpl::Create(CreateDenseArray<int32_t>({1, 2, 3, 4, 5, 6, 7}));
  auto edge = test::EdgeFromSplitPoints({0, 3, 5, 7});
  ASSERT_OK(db->ExtendLists(lists, values, edge));
  auto list_schema = AllocateSchema();
  TriplesT schema_triples = {
      {list_schema,
       {{schema::kListItemsSchemaAttr, DataItem(schema::kInt32)}}}};
  SetSchemaTriples(*db, schema_triples);
  SetSchemaTriples(*db, GenSchemaTriplesFoTests());
  SetDataTriples(*db, GenDataTriplesForTest());

  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(
      auto result_slice,
      DeepCloneOp(result_db.get())(lists, list_schema, *GetMainDb(db),
                                   {GetFallbackDb(db).get()}));
  EXPECT_EQ(result_slice.size(), 3);
  EXPECT_EQ(result_slice.allocation_ids().size(),
            lists.allocation_ids().size());
  EXPECT_NE(result_slice[0], lists[0]);
  EXPECT_NE(result_slice[1], lists[1]);
  EXPECT_NE(result_slice[2], lists[2]);
  EXPECT_TRUE(result_slice[0].is_list());
  EXPECT_TRUE(result_slice[1].is_list());
  EXPECT_TRUE(result_slice[2].is_list());
  auto expected_db = DataBagImpl::CreateEmptyDatabag();
  TriplesT expected_schema_triples = {
      {list_schema,
       {{schema::kListItemsSchemaAttr, DataItem(schema::kInt32)}}}};
  ASSERT_OK(expected_db->ExtendLists(result_slice, values, edge));
  SetSchemaTriples(*expected_db, expected_schema_triples);
  ASSERT_NE(result_db.get(), db.get());
  EXPECT_THAT(result_db, DataBagEqual(*expected_db));
}

TEST_P(DeepCloneTest, DeepListsSlice) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto lists = AllocateEmptyLists(3);
  auto values = AllocateEmptyObjects(7);
  auto edge = test::EdgeFromSplitPoints({0, 3, 5, 7});
  ASSERT_OK(db->ExtendLists(lists, values, edge));
  auto item_schema = AllocateSchema();
  auto list_schema = AllocateSchema();
  TriplesT data_triples = {
      {values[0], {{"x", DataItem(1)}}}, {values[1], {{"x", DataItem(2)}}},
      {values[2], {{"x", DataItem(3)}}}, {values[3], {{"x", DataItem(4)}}},
      {values[4], {{"x", DataItem(5)}}}, {values[5], {{"x", DataItem(6)}}},
      {values[6], {{"x", DataItem(7)}}}};
  TriplesT schema_triples = {
      {list_schema, {{schema::kListItemsSchemaAttr, item_schema}}},
      {item_schema, {{"x", DataItem(schema::kInt32)}}}};
  SetDataTriples(*db, data_triples);
  SetSchemaTriples(*db, schema_triples);
  SetSchemaTriples(*db, GenSchemaTriplesFoTests());
  SetDataTriples(*db, GenDataTriplesForTest());

  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(
      auto result_slice,
      DeepCloneOp(result_db.get())(lists, list_schema, *GetMainDb(db),
                                   {GetFallbackDb(db).get()}));
  EXPECT_EQ(result_slice.size(), 3);
  EXPECT_EQ(result_slice.allocation_ids().size(),
            lists.allocation_ids().size());
  EXPECT_NE(result_slice[0], lists[0]);
  EXPECT_NE(result_slice[1], lists[1]);
  EXPECT_NE(result_slice[2], lists[2]);
  EXPECT_TRUE(result_slice[0].is_list());
  EXPECT_TRUE(result_slice[1].is_list());
  EXPECT_TRUE(result_slice[2].is_list());
  ASSERT_OK_AND_ASSIGN(
      auto result_item_schema,
      result_db->GetSchemaAttr(list_schema, schema::kListItemsSchemaAttr));
  EXPECT_EQ(result_item_schema, item_schema);
  ASSERT_OK_AND_ASSIGN((auto [result_values, _]),
                       result_db->ExplodeLists(result_slice));
  EXPECT_EQ(result_values.present_count(), values.present_count());
  auto expected_db = DataBagImpl::CreateEmptyDatabag();
  TriplesT expected_data_triples = {{result_values[0], {{"x", DataItem(1)}}},
                                    {result_values[1], {{"x", DataItem(2)}}},
                                    {result_values[2], {{"x", DataItem(3)}}},
                                    {result_values[3], {{"x", DataItem(4)}}},
                                    {result_values[4], {{"x", DataItem(5)}}},
                                    {result_values[5], {{"x", DataItem(6)}}},
                                    {result_values[6], {{"x", DataItem(7)}}}};
  TriplesT expected_schema_triples = {
      {list_schema, {{schema::kListItemsSchemaAttr, result_item_schema}}},
      {result_item_schema, {{"x", DataItem(schema::kInt32)}}}};
  ASSERT_OK(expected_db->ExtendLists(result_slice, result_values, edge));
  SetDataTriples(*expected_db, expected_data_triples);
  SetSchemaTriples(*expected_db, expected_schema_triples);
  ASSERT_NE(result_db.get(), db.get());
  EXPECT_THAT(result_db, DataBagEqual(*expected_db));
}

TEST_P(DeepCloneTest, ShallowDictsSlice) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto dicts = AllocateEmptyDicts(3);
  auto dicts_expanded = DataSliceImpl::Create(CreateDenseArray<DataItem>(
      {dicts[0], dicts[0], dicts[0], dicts[1], dicts[1], dicts[2], dicts[2]}));
  auto keys =
      DataSliceImpl::Create(CreateDenseArray<int64_t>({1, 2, 3, 1, 5, 3, 7}));
  auto values =
      DataSliceImpl::Create(CreateDenseArray<float>({1, 2, 3, 4, 5, 6, 7}));
  ASSERT_OK(db->SetInDict(dicts_expanded, keys, values));
  auto dict_schema = AllocateSchema();
  TriplesT schema_triples = {
      {dict_schema,
       {{schema::kDictKeysSchemaAttr, DataItem(schema::kInt64)},
        {schema::kDictValuesSchemaAttr, DataItem(schema::kFloat32)}}}};
  SetSchemaTriples(*db, schema_triples);
  SetSchemaTriples(*db, GenSchemaTriplesFoTests());
  SetDataTriples(*db, GenDataTriplesForTest());

  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(
      auto result_slice,
      DeepCloneOp(result_db.get())(dicts, dict_schema, *GetMainDb(db),
                                   {GetFallbackDb(db).get()}));
  EXPECT_EQ(result_slice.size(), 3);
  EXPECT_EQ(result_slice.allocation_ids().size(),
            dicts.allocation_ids().size());
  EXPECT_NE(result_slice[0], dicts[0]);
  EXPECT_NE(result_slice[1], dicts[1]);
  EXPECT_NE(result_slice[2], dicts[2]);
  EXPECT_TRUE(result_slice[0].is_dict());
  EXPECT_TRUE(result_slice[1].is_dict());
  EXPECT_TRUE(result_slice[2].is_dict());
  auto expected_db = DataBagImpl::CreateEmptyDatabag();
  auto result_dicts_expanded = DataSliceImpl::Create(CreateDenseArray<DataItem>(
      {result_slice[0], result_slice[0], result_slice[0], result_slice[1],
       result_slice[1], result_slice[2], result_slice[2]}));
  ASSERT_OK(expected_db->SetInDict(result_dicts_expanded, keys, values));
  TriplesT expected_schema_triples = {
      {dict_schema,
       {{schema::kDictKeysSchemaAttr, DataItem(schema::kInt64)},
        {schema::kDictValuesSchemaAttr, DataItem(schema::kFloat32)}}}};
  SetSchemaTriples(*expected_db, expected_schema_triples);
  ASSERT_NE(result_db.get(), db.get());
  EXPECT_THAT(result_db, DataBagEqual(*expected_db));
}

TEST_P(DeepCloneTest, DeepDictsSlice) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto dicts = AllocateEmptyDicts(3);
  auto keys = AllocateEmptyObjects(4);
  auto values = AllocateEmptyObjects(7);
  auto dicts_expanded = DataSliceImpl::Create(CreateDenseArray<DataItem>(
      {dicts[0], dicts[0], dicts[0], dicts[1], dicts[1], dicts[2], dicts[2]}));
  auto keys_expanded = DataSliceImpl::Create(CreateDenseArray<DataItem>(
      {keys[0], keys[1], keys[2], keys[0], keys[3], keys[2], keys[3]}));
  ASSERT_OK(db->SetInDict(dicts_expanded, keys_expanded, values));
  auto key_schema = AllocateSchema();
  auto value_schema = AllocateSchema();
  auto dict_schema = AllocateSchema();
  TriplesT data_triples = {{keys[0], {{"name", DataItem("a")}}},
                           {keys[1], {{"name", DataItem("b")}}},
                           {keys[2], {{"name", DataItem("c")}}},
                           {keys[3], {{"name", DataItem("d")}}},
                           {values[0], {{"x", DataItem(1)}}},
                           {values[1], {{"x", DataItem(2)}}},
                           {values[2], {{"x", DataItem(3)}}},
                           {values[3], {{"x", DataItem(4)}}},
                           {values[4], {{"x", DataItem(5)}}},
                           {values[5], {{"x", DataItem(6)}}},
                           {values[6], {{"x", DataItem(7)}}}};
  TriplesT schema_triples = {{key_schema, {{"name", DataItem(schema::kBytes)}}},
                             {value_schema, {{"x", DataItem(schema::kInt32)}}},
                             {dict_schema,
                              {{schema::kDictKeysSchemaAttr, key_schema},
                               {schema::kDictValuesSchemaAttr, value_schema}}}};
  SetDataTriples(*db, data_triples);
  SetSchemaTriples(*db, schema_triples);
  SetSchemaTriples(*db, GenSchemaTriplesFoTests());
  SetDataTriples(*db, GenDataTriplesForTest());

  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(
      auto result_slice,
      DeepCloneOp(result_db.get())(dicts, dict_schema, *GetMainDb(db),
                                   {GetFallbackDb(db).get()}));
  EXPECT_EQ(result_slice.size(), 3);
  EXPECT_EQ(result_slice.allocation_ids().size(),
            dicts.allocation_ids().size());
  EXPECT_NE(result_slice[0], dicts[0]);
  EXPECT_NE(result_slice[1], dicts[1]);
  EXPECT_NE(result_slice[2], dicts[2]);
  EXPECT_TRUE(result_slice[0].is_dict());
  EXPECT_TRUE(result_slice[1].is_dict());
  EXPECT_TRUE(result_slice[2].is_dict());
  auto expected_db = DataBagImpl::CreateEmptyDatabag();
  auto result_dicts_expanded = DataSliceImpl::Create(CreateDenseArray<DataItem>(
      {result_slice[0], result_slice[0], result_slice[0], result_slice[1],
       result_slice[1], result_slice[2], result_slice[2]}));
  ASSERT_OK_AND_ASSIGN((auto [result_keys_multiset, _]),
                       result_db->GetDictKeys(result_slice));
  EXPECT_EQ(result_keys_multiset.present_count(), keys_expanded.size());
  ASSERT_OK_AND_ASSIGN(auto result_key_names,
                       result_db->GetAttr(result_keys_multiset, "name"));
  auto result_keys_builder = arolla::DenseArrayBuilder<ObjectId>(4);
  for (int64_t i = 0; i < result_key_names.size(); ++i) {
    EXPECT_TRUE(result_key_names[i].holds_value<arolla::Bytes>());
    int pos = result_key_names[i].value<arolla::Bytes>().at(0) - 'a';
    EXPECT_TRUE(pos >= 0 && pos < 4);
    EXPECT_TRUE(result_keys_multiset[i].holds_value<ObjectId>());
    result_keys_builder.Set(pos, result_keys_multiset[i].value<ObjectId>());
  }
  auto result_keys =
      DataSliceImpl::Create(std::move(result_keys_builder).Build());
  EXPECT_EQ(result_keys.present_count(), 4);
  auto result_keys_expanded = DataSliceImpl::Create(CreateDenseArray<DataItem>(
      {result_keys[0], result_keys[1], result_keys[2], result_keys[0],
       result_keys[3], result_keys[2], result_keys[3]}));
  ASSERT_OK_AND_ASSIGN(
      auto result_values,
      result_db->GetFromDict(result_dicts_expanded, result_keys_expanded));
  EXPECT_EQ(result_values.present_count(), values.present_count());
  ASSERT_OK_AND_ASSIGN(
      auto result_key_schema,
      result_db->GetSchemaAttr(dict_schema, schema::kDictKeysSchemaAttr));
  ASSERT_OK_AND_ASSIGN(
      auto result_value_schema,
      result_db->GetSchemaAttr(dict_schema, schema::kDictValuesSchemaAttr));

  ASSERT_OK(expected_db->SetInDict(result_dicts_expanded, result_keys_expanded,
                                   result_values));
  TriplesT resultdata_triples = {{result_keys[0], {{"name", DataItem("a")}}},
                                 {result_keys[1], {{"name", DataItem("b")}}},
                                 {result_keys[2], {{"name", DataItem("c")}}},
                                 {result_keys[3], {{"name", DataItem("d")}}},
                                 {result_values[0], {{"x", DataItem(1)}}},
                                 {result_values[1], {{"x", DataItem(2)}}},
                                 {result_values[2], {{"x", DataItem(3)}}},
                                 {result_values[3], {{"x", DataItem(4)}}},
                                 {result_values[4], {{"x", DataItem(5)}}},
                                 {result_values[5], {{"x", DataItem(6)}}},
                                 {result_values[6], {{"x", DataItem(7)}}}};
  TriplesT expected_schema_triples = {
      {dict_schema,
       {{schema::kDictKeysSchemaAttr, result_key_schema},
        {schema::kDictValuesSchemaAttr, result_value_schema}}},
      {result_key_schema, {{"name", DataItem(schema::kBytes)}}},
      {result_value_schema, {{"x", DataItem(schema::kInt32)}}}};
  SetSchemaTriples(*expected_db, expected_schema_triples);
  SetDataTriples(*expected_db, resultdata_triples);
  ASSERT_NE(result_db.get(), db.get());
  EXPECT_THAT(result_db, DataBagEqual(*expected_db));
}

TEST_P(DeepCloneTest, ObjectsSlice) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto obj_ids = AllocateEmptyObjects(10);
  auto a0 = obj_ids[0];
  auto a1 = obj_ids[1];
  auto a2 = obj_ids[2];
  auto a3 = obj_ids[3];
  auto a4 = obj_ids[4];
  auto a5 = obj_ids[5];
  auto dicts = AllocateEmptyDicts(3);
  auto lists = AllocateEmptyLists(2);
  ASSERT_OK(db->SetInDict(dicts[0], DataItem("a"), DataItem(1)));
  ASSERT_OK(db->SetInDict(dicts[1], a2, a3));
  ASSERT_OK(db->ExtendList(
      lists[0], DataSliceImpl::Create(CreateDenseArray<DataItem>({a4, a5}))));
  ASSERT_OK(db->ExtendList(
      lists[1], DataSliceImpl::Create(CreateDenseArray<int32_t>({0, 1, 2}))));
  auto item_schema = AllocateSchema();
  auto key_schema = AllocateSchema();
  auto dict0_schema = AllocateSchema();
  auto dict1_schema = AllocateSchema();
  auto list0_schema = AllocateSchema();
  auto list1_schema = AllocateSchema();
  TriplesT data_triples = {
      {a0, {{schema::kSchemaAttr, item_schema}, {"x", DataItem(1)}}},
      {a1, {{schema::kSchemaAttr, item_schema}, {"x", DataItem(2)}}},
      {a2, {{"name", DataItem("k0")}}},
      {a3, {{"x", DataItem(10)}}},
      {a4, {{schema::kSchemaAttr, item_schema}, {"x", DataItem(3)}}},
      {a5, {{schema::kSchemaAttr, item_schema}, {"x", DataItem(4)}}},
      {dicts[0], {{schema::kSchemaAttr, dict0_schema}}},
      {dicts[1], {{schema::kSchemaAttr, dict1_schema}}},
      {lists[0], {{schema::kSchemaAttr, list0_schema}}},
      {lists[1], {{schema::kSchemaAttr, list1_schema}}},
  };
  TriplesT schema_triples = {
      {item_schema, {{"x", DataItem(schema::kInt32)}}},
      {key_schema, {{"name", DataItem(schema::kBytes)}}},
      {dict0_schema,
       {{schema::kDictKeysSchemaAttr, DataItem(schema::kBytes)},
        {schema::kDictValuesSchemaAttr, DataItem(schema::kInt32)}}},
      {dict1_schema,
       {{schema::kDictKeysSchemaAttr, key_schema},
        {schema::kDictValuesSchemaAttr, item_schema}}},
      {list0_schema, {{schema::kListItemsSchemaAttr, item_schema}}},
      {list1_schema,
       {{schema::kListItemsSchemaAttr, DataItem(schema::kInt32)}}}};
  SetDataTriples(*db, data_triples);
  SetSchemaTriples(*db, schema_triples);
  SetDataTriples(*db, GenDataTriplesForTest());
  SetSchemaTriples(*db, GenSchemaTriplesFoTests());

  auto ds = DataSliceImpl::Create(CreateDenseArray<DataItem>(
      {a0, a1, DataItem(), DataItem(3), DataItem("a"), dicts[0], dicts[1],
       lists[0], lists[1]}));
  auto schema = AllocateSchema();
  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(
      auto result_slice,
      DeepCloneOp(result_db.get())(ds, DataItem(schema::kObject),
                                   *GetMainDb(db), {GetFallbackDb(db).get()}));
  auto result_a0 = result_slice[0];
  auto result_a1 = result_slice[1];
  auto result_dict0 = result_slice[5];
  auto result_dict1 = result_slice[6];
  auto result_list0 = result_slice[7];
  auto result_list1 = result_slice[8];
  ASSERT_OK_AND_ASSIGN((auto [result_a2_slice, _]),
                       result_db->GetDictKeys(result_dict1));
  EXPECT_TRUE(result_dict0.holds_value<ObjectId>());
  ASSERT_GT(result_a2_slice.size(), 0);
  auto result_a2 = result_a2_slice[0];
  ASSERT_OK_AND_ASSIGN(auto result_a3,
                       result_db->GetFromDict(result_dict1, result_a2));
  ASSERT_OK_AND_ASSIGN(auto result_a4, result_db->GetFromList(result_list0, 0));
  ASSERT_OK_AND_ASSIGN(auto result_a5, result_db->GetFromList(result_list0, 1));
  EXPECT_EQ(result_slice.size(), ds.size());
  for (int64_t i = 2; i <= 4; ++i) {
    EXPECT_EQ(result_slice[i], ds[i]);
  }
  EXPECT_NE(result_a0, a0);
  EXPECT_NE(result_a1, a1);
  EXPECT_NE(result_dict0, dicts[0]);
  EXPECT_NE(result_dict1, dicts[1]);
  EXPECT_NE(result_list0, lists[0]);
  EXPECT_NE(result_list1, lists[1]);
  ASSERT_OK_AND_ASSIGN(auto result_dict0_schema,
                       result_db->GetAttr(result_dict0, schema::kSchemaAttr));
  ASSERT_OK_AND_ASSIGN(auto result_dict1_schema,
                       result_db->GetAttr(result_dict1, schema::kSchemaAttr));
  ASSERT_OK_AND_ASSIGN(auto result_list0_schema,
                       result_db->GetAttr(result_list0, schema::kSchemaAttr));
  ASSERT_OK_AND_ASSIGN(auto result_list1_schema,
                       result_db->GetAttr(result_list1, schema::kSchemaAttr));
  ASSERT_OK_AND_ASSIGN(auto result_item_schema,
                       result_db->GetAttr(result_a0, schema::kSchemaAttr));
  ASSERT_OK_AND_ASSIGN(auto result_key_schema,
                       result_db->GetSchemaAttr(result_dict1_schema,
                                                schema::kDictKeysSchemaAttr));
  EXPECT_EQ(result_dict0_schema, dict0_schema);
  EXPECT_EQ(result_dict1_schema, dict1_schema);
  EXPECT_EQ(result_list0_schema, list0_schema);
  EXPECT_EQ(result_list1_schema, list1_schema);
  EXPECT_EQ(result_item_schema, item_schema);
  EXPECT_EQ(result_key_schema, key_schema);
  auto expected_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK(expected_db->SetInDict(result_dict0, DataItem("a"), DataItem(1)));
  ASSERT_OK(expected_db->SetInDict(result_dict1, result_a2, result_a3));
  ASSERT_OK(expected_db->ExtendList(
      result_list0, DataSliceImpl::Create(
                        CreateDenseArray<DataItem>({result_a4, result_a5}))));
  ASSERT_OK(expected_db->ExtendList(
      result_list1,
      DataSliceImpl::Create(CreateDenseArray<int32_t>({0, 1, 2}))));
  TriplesT expected_data_triples = {
      {result_a0,
       {{schema::kSchemaAttr, result_item_schema}, {"x", DataItem(1)}}},
      {result_a1,
       {{schema::kSchemaAttr, result_item_schema}, {"x", DataItem(2)}}},
      {result_a2, {{"name", DataItem("k0")}}},
      {result_a3, {{"x", DataItem(10)}}},
      {result_a4, {{"x", DataItem(3)}}},
      {result_a5, {{"x", DataItem(4)}}},
      {result_dict0, {{schema::kSchemaAttr, result_dict0_schema}}},
      {result_dict1, {{schema::kSchemaAttr, result_dict1_schema}}},
      {result_list0, {{schema::kSchemaAttr, result_list0_schema}}},
      {result_list1, {{schema::kSchemaAttr, result_list1_schema}}},
  };
  TriplesT expected_schema_triples = {
      {result_item_schema, {{"x", DataItem(schema::kInt32)}}},
      {result_key_schema, {{"name", DataItem(schema::kBytes)}}},
      {result_dict0_schema,
       {{schema::kDictKeysSchemaAttr, DataItem(schema::kBytes)},
        {schema::kDictValuesSchemaAttr, DataItem(schema::kInt32)}}},
      {result_dict1_schema,
       {{schema::kDictKeysSchemaAttr, result_key_schema},
        {schema::kDictValuesSchemaAttr, result_item_schema}}},
      {result_list0_schema,
       {{schema::kListItemsSchemaAttr, result_item_schema}}},
      {result_list1_schema,
       {{schema::kListItemsSchemaAttr, DataItem(schema::kInt32)}}}};
  SetDataTriples(*expected_db, expected_data_triples);
  SetSchemaTriples(*expected_db, expected_schema_triples);
  EXPECT_NE(result_db.get(), db.get());
  EXPECT_THAT(result_db, DataBagEqual(*expected_db));
}

TEST_P(DeepCloneTest, ImplicitSchema) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto obj_ids = AllocateEmptyObjects(3);
  ASSERT_OK_AND_ASSIGN(
      auto schema_ids,
      CreateUuidWithMainObject<ObjectId::kUuidImplicitSchemaFlag>(
          obj_ids, schema::kImplicitSchemaSeed));
  auto schema0 = schema_ids[0];
  auto schema1 = schema_ids[1];
  auto schema2 = schema_ids[2];
  auto a0 = obj_ids[0];
  auto a1 = obj_ids[1];
  auto a2 = obj_ids[2];

  TriplesT data_triples = {{a0,
                            {{schema::kSchemaAttr, schema0},
                             {"x", DataItem(1)},
                             {"y", DataItem(4)}}},
                           {a1,
                            {{schema::kSchemaAttr, schema1},
                             {"x", DataItem(2)},
                             {"y", DataItem(5)}}},
                           {a2,
                            {{schema::kSchemaAttr, schema2},
                             {"x", DataItem(3)},
                             {"y", DataItem(6)}}}};
  TriplesT schema_triples = {
      {schema0,
       {{"x", DataItem(schema::kInt32)}, {"y", DataItem(schema::kInt32)}}},
      {schema1,
       {{"x", DataItem(schema::kInt32)}, {"y", DataItem(schema::kInt32)}}},
      {schema2,
       {{"x", DataItem(schema::kInt32)}, {"y", DataItem(schema::kInt32)}}}};
  SetDataTriples(*db, data_triples);
  SetSchemaTriples(*db, schema_triples);
  SetSchemaTriples(*db, GenSchemaTriplesFoTests());
  SetDataTriples(*db, GenDataTriplesForTest());

  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(
      auto result_slice,
      DeepCloneOp(result_db.get())(obj_ids, DataItem(schema::kObject),
                                   *GetMainDb(db), {GetFallbackDb(db).get()}));
  EXPECT_EQ(result_slice.size(), 3);
  EXPECT_NE(result_slice[0], a0);
  EXPECT_NE(result_slice[1], a1);
  EXPECT_NE(result_slice[2], a2);
  ASSERT_OK_AND_ASSIGN(
      auto result_schema0,
      result_db->GetAttr(result_slice[0], schema::kSchemaAttr));
  ASSERT_OK_AND_ASSIGN(
      auto result_schema1,
      result_db->GetAttr(result_slice[1], schema::kSchemaAttr));
  ASSERT_OK_AND_ASSIGN(
      auto result_schema2,
      result_db->GetAttr(result_slice[2], schema::kSchemaAttr));
  EXPECT_NE(result_schema0, schema0);
  EXPECT_NE(result_schema1, schema1);
  EXPECT_NE(result_schema2, schema2);
  EXPECT_TRUE(result_schema0.is_implicit_schema());
  EXPECT_TRUE(result_schema1.is_implicit_schema());
  EXPECT_TRUE(result_schema2.is_implicit_schema());
  ASSERT_OK_AND_ASSIGN(
      auto expected_implicit_schemas,
      CreateUuidWithMainObject<internal::ObjectId::kUuidImplicitSchemaFlag>(
          result_slice, schema::kImplicitSchemaSeed));
  EXPECT_EQ(result_schema0, expected_implicit_schemas[0]);
  EXPECT_EQ(result_schema1, expected_implicit_schemas[1]);
  EXPECT_EQ(result_schema2, expected_implicit_schemas[2]);
  EXPECT_NE(result_schema0, result_schema1);
  auto expected_db = DataBagImpl::CreateEmptyDatabag();
  TriplesT expected_data_triples = {{result_slice[0],
                                     {{schema::kSchemaAttr, result_schema0},
                                      {"x", DataItem(1)},
                                      {"y", DataItem(4)}}},
                                    {result_slice[1],
                                     {{schema::kSchemaAttr, result_schema1},
                                      {"x", DataItem(2)},
                                      {"y", DataItem(5)}}},
                                    {result_slice[2],
                                     {{schema::kSchemaAttr, result_schema2},
                                      {"x", DataItem(3)},
                                      {"y", DataItem(6)}}}};
  TriplesT expected_schema_triples = {
      {result_schema0,
       {{"x", DataItem(schema::kInt32)}, {"y", DataItem(schema::kInt32)}}},
      {result_schema1,
       {{"x", DataItem(schema::kInt32)}, {"y", DataItem(schema::kInt32)}}},
      {result_schema2,
       {{"x", DataItem(schema::kInt32)}, {"y", DataItem(schema::kInt32)}}}};
  SetDataTriples(*expected_db, expected_data_triples);
  SetSchemaTriples(*expected_db, expected_schema_triples);
  ASSERT_NE(result_db.get(), db.get());
  EXPECT_THAT(result_db, DataBagEqual(expected_db));
}

TEST_P(DeepCloneTest, NoFollowSchema) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto obj_ids = AllocateEmptyObjects(10);
  auto a0 = obj_ids[0];
  auto a1 = obj_ids[1];
  auto a2 = obj_ids[2];
  auto a3 = obj_ids[3];
  auto a4 = obj_ids[4];
  auto a5 = obj_ids[5];
  auto a6 = obj_ids[6];
  auto l0 = AllocateEmptyLists(1)[0];
  auto s0 = AllocateSchema();
  auto s1 = AllocateSchema();
  auto s2 = AllocateSchema();
  auto s3 = AllocateSchema();
  auto s4 = AllocateSchema();
  auto s5 = AllocateSchema();
  auto s6 = AllocateSchema();
  auto nofollow_s1 =
      DataItem(CreateNoFollowWithMainObject(s1.value<ObjectId>()));
  auto nofollow_s4 =
      DataItem(CreateNoFollowWithMainObject(s4.value<ObjectId>()));
  auto slist = AllocateSchema();
  auto nofollow_slist =
      DataItem(CreateNoFollowWithMainObject(slist.value<ObjectId>()));
  TriplesT data_triples = {
      {a0, {{"x", a1}, {"y", a3}, {"z", a6}}},
      {a1, {{"a", a2}, {"b", DataItem(2)}}},
      {a2, {{"c", DataItem(3)}}},
      {a3, {{"x", a4}, {"y", l0}}},
      {a4, {{schema::kSchemaAttr, nofollow_s4}, {"z", a5}}},
      {a5, {{"x", DataItem(4)}}},
      {a6, {{"z", a6}}},
  };
  TriplesT schema_triples = {
      {s0, {{"x", nofollow_s1}, {"y", s3}, {"z", s6}}},
      {s1, {{"a", s2}, {"b", DataItem(schema::kInt32)}}},
      {s2, {{"c", DataItem(schema::kInt32)}}},
      {s3, {{"x", DataItem(schema::kObject)}, {"y", nofollow_slist}}},
      {s4, {{"z", s5}}},
      {s5, {{"x", DataItem(schema::kInt32)}}},
      {s6, {{"z", s6}}},
      {slist, {{schema::kListItemsSchemaAttr, DataItem(schema::kInt32)}}},
  };
  SetDataTriples(*db, data_triples);
  SetSchemaTriples(*db, schema_triples);
  SetSchemaTriples(*db, GenSchemaTriplesFoTests());
  SetDataTriples(*db, GenDataTriplesForTest());
  ASSERT_OK(db->ExtendList(
      l0, DataSliceImpl::Create(CreateDenseArray<int>({1, 2, 3}))));
  auto ds = DataSliceImpl::Create(/*size=*/1, a0);
  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(auto result_slice,
                       DeepCloneOp(result_db.get())(ds, s0, *GetMainDb(db),
                                                    {GetFallbackDb(db).get()}));
  auto result_a0 = result_slice[0];
  ASSERT_OK_AND_ASSIGN(auto result_a1, result_db->GetAttr(result_a0, "x"));
  ASSERT_OK_AND_ASSIGN(auto result_a3, result_db->GetAttr(result_a0, "y"));
  ASSERT_OK_AND_ASSIGN(auto result_a6, result_db->GetAttr(result_a0, "z"));
  ASSERT_OK_AND_ASSIGN(auto result_a4, result_db->GetAttr(result_a3, "x"));
  ASSERT_OK_AND_ASSIGN(auto result_l0, result_db->GetAttr(result_a3, "y"));
  TriplesT expected_data_triples = {
      {result_a0, {{"x", result_a1}, {"y", result_a3}, {"z", result_a6}}},
      {result_a3, {{"x", result_a4}, {"y", result_l0}}},
      {result_a4, {{schema::kSchemaAttr, nofollow_s4}}},
      {result_a6, {{"z", result_a6}}},
  };
  TriplesT expected_schema_triples = {
      {s0, {{"x", nofollow_s1}, {"y", s3}, {"z", s6}}},
      {s3, {{"x", DataItem(schema::kObject)}, {"y", nofollow_slist}}},
      {s6, {{"z", s6}}},
  };
  auto expected_db = DataBagImpl::CreateEmptyDatabag();
  SetDataTriples(*expected_db, expected_data_triples);
  SetSchemaTriples(*expected_db, expected_schema_triples);
  EXPECT_THAT(result_db, DataBagEqual(expected_db));
}

TEST_P(DeepCloneTest, ObjectReachedWithDifferentSchemas) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto obj_ids = AllocateEmptyObjects(2);
  auto a0 = obj_ids[0];
  auto a1 = obj_ids[1];
  auto s0 = AllocateSchema();
  auto s1 = AllocateSchema();
  auto s2 = AllocateSchema();
  TriplesT data_triples = {{a0, {{"x", a1}, {"y", a1}}}};
  TriplesT schema_triples = {{s0, {{"x", s1}, {"y", s2}}}};
  SetDataTriples(*db, data_triples);
  SetSchemaTriples(*db, schema_triples);
  SetSchemaTriples(*db, GenSchemaTriplesFoTests());
  SetDataTriples(*db, GenDataTriplesForTest());

  auto ds = DataSliceImpl::Create(/*size=*/1, a0);
  auto result_db = DataBagImpl::CreateEmptyDatabag();
  EXPECT_THAT(DeepCloneOp(result_db.get())(ds, s0, *GetMainDb(db),
                                           {GetFallbackDb(db).get()}),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("multiple schemas found for object")));
}

TEST_P(DeepCloneTest, ObjectReachedAsObjectAndEntityWithSameSchema) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto obj_ids = AllocateEmptyObjects(3);
  auto a0 = obj_ids[0];
  auto a1 = obj_ids[1];
  auto a2 = obj_ids[2];
  auto s0 = AllocateSchema();
  auto s1 = AllocateSchema();
  TriplesT data_triples = {
      {a0, {{"obj1", a1}, {"ent1", a1}, {"ent2", a2}, {"obj2", a2}}},
      {a1, {{schema::kSchemaAttr, s1}, {"v", DataItem(1)}}},
      {a2, {{schema::kSchemaAttr, s1}, {"v", DataItem(2)}}},
  };
  TriplesT schema_triples = {
      {s0,
       {{"obj1", DataItem(schema::kObject)},
        {"ent1", s1},
        {"ent2", s1},
        {"obj2", DataItem(schema::kObject)}}},
      {s1, {{"v", DataItem(schema::kInt32)}}},
  };
  SetDataTriples(*db, data_triples);
  SetSchemaTriples(*db, schema_triples);
  SetSchemaTriples(*db, GenSchemaTriplesFoTests());
  SetDataTriples(*db, GenDataTriplesForTest());

  auto ds = DataSliceImpl::Create(/*size=*/1, a0);
  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(auto result_slice,
                       DeepCloneOp(result_db.get())(ds, s0, *GetMainDb(db),
                                                    {GetFallbackDb(db).get()}));
  auto result_a0 = result_slice[0];
  ASSERT_OK_AND_ASSIGN(auto result_a1, result_db->GetAttr(result_a0, "obj1"));
  ASSERT_OK_AND_ASSIGN(auto result_a2, result_db->GetAttr(result_a0, "obj2"));
  TriplesT expected_data_triples = {
      {result_a0,
       {{"obj1", result_a1},
        {"ent1", result_a1},
        {"ent2", result_a2},
        {"obj2", result_a2}}},
      {result_a1, {{schema::kSchemaAttr, s1}, {"v", DataItem(1)}}},
      {result_a2, {{schema::kSchemaAttr, s1}, {"v", DataItem(2)}}},
  };
  auto expected_db = DataBagImpl::CreateEmptyDatabag();
  SetDataTriples(*expected_db, expected_data_triples);
  SetSchemaTriples(*expected_db, schema_triples);
  EXPECT_THAT(result_db, DataBagEqual(expected_db));
}

TEST_P(DeepCloneTest, SchemaSlice) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto s1 = AllocateSchema();
  auto s2 = AllocateSchema();
  auto s3 = AllocateSchema();
  auto s4 = AllocateSchema();
  auto nofollow_s3 =
      DataItem(CreateNoFollowWithMainObject(s3.value<ObjectId>()));
  auto nofollow_s4 =
      DataItem(CreateNoFollowWithMainObject(s4.value<ObjectId>()));
  auto obj_ids = AllocateEmptyObjects(3);
  ASSERT_OK_AND_ASSIGN(
      auto implicit_schema_ids,
      CreateUuidWithMainObject<ObjectId::kUuidImplicitSchemaFlag>(
          obj_ids, schema::kImplicitSchemaSeed));
  auto implicit_schema0 = implicit_schema_ids[0];
  auto implicit_schema1 = implicit_schema_ids[1];

  TriplesT schema_triples = {
      {s1, {{"x", DataItem(schema::kInt32)}, {"y", s3}, {"4", nofollow_s4}}},
      {s2, {{"a", DataItem(schema::kString)}, {"y", nofollow_s3}}},
      {s3, {{"self", s3}, {"implicit", implicit_schema0}}},
      {s4, {{"a", DataItem(schema::kString)}}},
      {implicit_schema0,
       {{"x", DataItem(schema::kInt32)}, {"y", DataItem(schema::kInt32)}}},
      {implicit_schema1,
       {{"x", DataItem(schema::kInt32)}, {"y", DataItem(schema::kInt32)}}},
  };
  SetSchemaTriples(*db, schema_triples);
  SetSchemaTriples(*db, GenSchemaTriplesFoTests());
  SetDataTriples(*db, GenDataTriplesForTest());

  auto ds = DataSliceImpl::Create(
      CreateDenseArray<DataItem>({s1, s2, implicit_schema0, implicit_schema1}));
  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(
      auto result_slice,
      DeepCloneOp(result_db.get())(ds, DataItem(schema::kSchema),
                                   *GetMainDb(db), {GetFallbackDb(db).get()}));
  auto expected_db = DataBagImpl::CreateEmptyDatabag();
  EXPECT_NE(result_db.get(), db.get());
  EXPECT_NE(result_slice[0], s1);
  EXPECT_NE(result_slice[1], s2);
  EXPECT_FALSE(result_slice[2].is_implicit_schema());
  EXPECT_FALSE(result_slice[3].is_implicit_schema());
  EXPECT_NE(result_slice[3], result_slice[2]);
  ASSERT_OK_AND_ASSIGN(auto result_s3,
                       result_db->GetSchemaAttr(result_slice[0], "y"));
  ASSERT_OK_AND_ASSIGN(auto nofollow_result_s4,
                       result_db->GetSchemaAttr(result_slice[0], "4"));
  EXPECT_TRUE(nofollow_result_s4.value<ObjectId>().IsNoFollowSchema());
  auto nofollow_result_s3 =
      DataItem(CreateNoFollowWithMainObject(result_s3.value<ObjectId>()));

  TriplesT expected_schema_triples = {
      {result_slice[0],
       {{"x", DataItem(schema::kInt32)},
        {"y", result_s3},
        {"4", nofollow_result_s4}}},
      {result_slice[1],
       {{"a", DataItem(schema::kString)}, {"y", nofollow_result_s3}}},
      {result_s3, {{"self", result_s3}, {"implicit", result_slice[2]}}},
      {result_slice[2],
       {{"x", DataItem(schema::kInt32)}, {"y", DataItem(schema::kInt32)}}},
      {result_slice[3],
       {{"x", DataItem(schema::kInt32)}, {"y", DataItem(schema::kInt32)}}},
  };
  SetSchemaTriples(*expected_db, expected_schema_triples);
  EXPECT_THAT(result_db, DataBagEqual(*expected_db));
}

TEST_P(DeepCloneTest, NamedSchemaSlice) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto s1 = AllocateSchema();
  auto s2 = AllocateSchema();
  auto s3 = AllocateSchema();
  auto s4 = AllocateSchema();
  auto nofollow_s3 =
      DataItem(CreateNoFollowWithMainObject(s3.value<ObjectId>()));
  auto nofollow_s4 =
      DataItem(CreateNoFollowWithMainObject(s4.value<ObjectId>()));
  auto obj_ids = AllocateEmptyObjects(3);
  ASSERT_OK_AND_ASSIGN(
      auto implicit_schema_ids,
      CreateUuidWithMainObject<ObjectId::kUuidImplicitSchemaFlag>(
          obj_ids, schema::kImplicitSchemaSeed));
  auto implicit_schema0 = implicit_schema_ids[0];
  auto implicit_schema1 = implicit_schema_ids[1];

  TriplesT schema_triples = {
      {s1, {{"x", DataItem(schema::kInt32)}, {"y", s3}, {"4", nofollow_s4}}},
      {s2, {{"a", DataItem(schema::kString)}, {"y", nofollow_s3}}},
      {s3, {{"self", s3}, {"implicit", implicit_schema0}}},
      {s4, {{"a", DataItem(schema::kString)}}},
      {implicit_schema0,
       {{"x", DataItem(schema::kInt32)}, {"y", DataItem(schema::kInt32)}}},
      {implicit_schema1,
       {{"x", DataItem(schema::kInt32)}, {"y", DataItem(schema::kInt32)}}},
  };
  TriplesT schemaname_triples = {
      {s1, {{schema::kSchemaNameAttr, DataItem(arolla::Text("s1"))}}},
      {s2, {{schema::kSchemaNameAttr, DataItem(arolla::Text("s2"))}}},
      {s3, {{schema::kSchemaNameAttr, DataItem(arolla::Text("s3"))}}},
      {s4, {{schema::kSchemaNameAttr, DataItem(arolla::Text("s4"))}}},
      {implicit_schema0,
       {{schema::kSchemaNameAttr, DataItem(arolla::Text("implicit_s0"))}}},
      {implicit_schema1,
       {{schema::kSchemaNameAttr, DataItem(arolla::Text("implicit_s1"))}}},
  };
  SetSchemaTriples(*db, schema_triples);
  SetSchemaTriples(*db, schemaname_triples);
  SetSchemaTriples(*db, GenSchemaTriplesFoTests());
  SetDataTriples(*db, GenDataTriplesForTest());

  auto ds = DataSliceImpl::Create(
      CreateDenseArray<DataItem>({s1, s2, implicit_schema0, implicit_schema1}));
  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(
      auto result_slice,
      DeepCloneOp(result_db.get())(ds, DataItem(schema::kSchema),
                                   *GetMainDb(db), {GetFallbackDb(db).get()}));
  auto expected_db = DataBagImpl::CreateEmptyDatabag();
  EXPECT_NE(result_db.get(), db.get());
  EXPECT_NE(result_slice[0], s1);
  EXPECT_NE(result_slice[1], s2);
  EXPECT_FALSE(result_slice[2].is_implicit_schema());
  EXPECT_FALSE(result_slice[3].is_implicit_schema());
  EXPECT_NE(result_slice[3], result_slice[2]);
  ASSERT_OK_AND_ASSIGN(auto result_s3,
                       result_db->GetSchemaAttr(result_slice[0], "y"));
  ASSERT_OK_AND_ASSIGN(auto nofollow_result_s4,
                       result_db->GetSchemaAttr(result_slice[0], "4"));
  EXPECT_TRUE(nofollow_result_s4.value<ObjectId>().IsNoFollowSchema());
  auto nofollow_result_s3 =
      DataItem(CreateNoFollowWithMainObject(result_s3.value<ObjectId>()));

  TriplesT expected_schema_triples = {
      {result_slice[0],
       {{"x", DataItem(schema::kInt32)},
        {"y", result_s3},
        {"4", nofollow_result_s4}}},
      {result_slice[1],
       {{"a", DataItem(schema::kString)}, {"y", nofollow_result_s3}}},
      {result_s3, {{"self", result_s3}, {"implicit", result_slice[2]}}},
      {result_slice[2],
       {{"x", DataItem(schema::kInt32)}, {"y", DataItem(schema::kInt32)}}},
      {result_slice[3],
       {{"x", DataItem(schema::kInt32)}, {"y", DataItem(schema::kInt32)}}},
  };
  SetSchemaTriples(*expected_db, expected_schema_triples);
  EXPECT_THAT(result_db, DataBagEqual(*expected_db));
}

TEST_P(DeepCloneTest, SchemaMetadata) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto schema = DataItem(AllocateSchema());
  ASSERT_OK_AND_ASSIGN(auto metadata,
                       CreateUuidWithMainObject(schema, schema::kMetadataSeed));
  ASSERT_OK_AND_ASSIGN(
      auto metadata_schema,
      CreateUuidWithMainObject<ObjectId::kUuidImplicitSchemaFlag>(
          metadata, schema::kImplicitSchemaSeed));
  auto a1 = DataItem(AllocateSingleObject());
  TriplesT schema_triples = {
      {schema,
       {{"x", DataItem(schema::kInt32)},
        {schema::kSchemaMetadataAttr, metadata}}},
      {metadata_schema, {{"name", DataItem(schema::kString)}}}};
  TriplesT data_triples = {
      {a1, {{"x", DataItem(2)}}},
      {metadata,
       {{schema::kSchemaAttr, metadata_schema},
        {"name", DataItem(arolla::Text("object with metadata"))}}}};

  SetSchemaTriples(*db, schema_triples);
  SetDataTriples(*db, data_triples);
  SetSchemaTriples(*db, GenSchemaTriplesFoTests());
  SetDataTriples(*db, GenDataTriplesForTest());

  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(auto result_a1,
                       DeepCloneOp(result_db.get())(a1, schema, *GetMainDb(db),
                                                    {GetFallbackDb(db).get()}));

  ASSERT_OK_AND_ASSIGN(
      auto result_metadata,
      result_db->GetSchemaAttr(schema, schema::kSchemaMetadataAttr));
  EXPECT_EQ(result_metadata, metadata);
  ASSERT_OK_AND_ASSIGN(
      auto result_metadata_schema,
      CreateUuidWithMainObject<ObjectId::kUuidImplicitSchemaFlag>(
          result_metadata, schema::kImplicitSchemaSeed));

  TriplesT expected_data_triples = {
      {result_a1, {{"x", DataItem(2)}}},
      {result_metadata,
       {{schema::kSchemaAttr, result_metadata_schema},
        {"name", DataItem(arolla::Text("object with metadata"))}}}};
  TriplesT expected_schema_triples = {
      {schema,
       {{"x", DataItem(schema::kInt32)},
        {schema::kSchemaMetadataAttr, result_metadata}}},
      {result_metadata_schema, {{"name", DataItem(schema::kString)}}}};

  auto expected_db = DataBagImpl::CreateEmptyDatabag();
  SetSchemaTriples(*expected_db, expected_schema_triples);
  SetDataTriples(*expected_db, expected_data_triples);

  ASSERT_NE(result_db.get(), db.get());
  EXPECT_THAT(result_db, DataBagEqual(*expected_db));
}

TEST_P(DeepCloneTest, SchemaMetadata_SchemaSlice) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto schema = DataItem(AllocateSchema());
  ASSERT_OK_AND_ASSIGN(auto metadata,
                       CreateUuidWithMainObject(schema, schema::kMetadataSeed));
  ASSERT_OK_AND_ASSIGN(
      auto metadata_schema,
      CreateUuidWithMainObject<ObjectId::kUuidImplicitSchemaFlag>(
          metadata, schema::kImplicitSchemaSeed));
  TriplesT schema_triples = {
      {schema,
       {{"x", DataItem(schema::kInt32)},
        {schema::kSchemaMetadataAttr, metadata}}},
      {metadata_schema, {{"name", DataItem(schema::kString)}}}};
  TriplesT data_triples = {
      {metadata,
       {{schema::kSchemaAttr, metadata_schema},
        {"name", DataItem(arolla::Text("object with metadata"))}}}};

  SetSchemaTriples(*db, schema_triples);
  SetDataTriples(*db, data_triples);
  SetSchemaTriples(*db, GenSchemaTriplesFoTests());
  SetDataTriples(*db, GenDataTriplesForTest());

  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(
      auto result,
      DeepCloneOp(result_db.get())(schema, DataItem(schema::kSchema),
                                   *GetMainDb(db), {GetFallbackDb(db).get()}));
  ASSERT_OK_AND_ASSIGN(
      auto result_metadata,
      result_db->GetSchemaAttr(result, schema::kSchemaMetadataAttr));
  ASSERT_OK_AND_ASSIGN(auto expected_metadata,
                       CreateUuidWithMainObject(result, schema::kMetadataSeed));
  EXPECT_EQ(result_metadata, expected_metadata);
  ASSERT_OK_AND_ASSIGN(
      auto result_metadata_schema,
      CreateUuidWithMainObject<ObjectId::kUuidImplicitSchemaFlag>(
          result_metadata, schema::kImplicitSchemaSeed));

  TriplesT expected_data_triples = {
      {result_metadata,
       {{schema::kSchemaAttr, result_metadata_schema},
        {"name", DataItem(arolla::Text("object with metadata"))}}}};
  TriplesT expected_schema_triples = {
      {result,
       {{"x", DataItem(schema::kInt32)},
        {schema::kSchemaMetadataAttr, result_metadata}}},
      {result_metadata_schema, {{"name", DataItem(schema::kString)}}}};

  auto expected_db = DataBagImpl::CreateEmptyDatabag();
  SetDataTriples(*expected_db, expected_data_triples);
  SetSchemaTriples(*expected_db, expected_schema_triples);

  ASSERT_NE(result_db.get(), db.get());
  EXPECT_THAT(result_db, DataBagEqual(*expected_db));
}

TEST_P(DeepCloneTest, SchemaMetadata_SchemaSliceNotFirst) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto other_schema = DataItem(AllocateSchema());
  auto schema = DataItem(AllocateSchema());
  ASSERT_OK_AND_ASSIGN(auto metadata,
                       CreateUuidWithMainObject(schema, schema::kMetadataSeed));
  ASSERT_OK_AND_ASSIGN(
      auto metadata_schema,
      CreateUuidWithMainObject<ObjectId::kUuidImplicitSchemaFlag>(
          metadata, schema::kImplicitSchemaSeed));
  TriplesT schema_triples = {
      {other_schema, {{"y", DataItem(schema::kInt32)}}},
      {schema,
       {{"x", DataItem(schema::kInt32)},
        {schema::kSchemaMetadataAttr, metadata}}},
      {metadata_schema, {{"name", DataItem(schema::kString)}}}};
  TriplesT data_triples = {
      {metadata,
       {{schema::kSchemaAttr, metadata_schema},
        {"name", DataItem(arolla::Text("object with metadata"))}}}};

  SetSchemaTriples(*db, schema_triples);
  SetDataTriples(*db, data_triples);
  SetSchemaTriples(*db, GenSchemaTriplesFoTests());
  SetDataTriples(*db, GenDataTriplesForTest());

  auto ds =
      DataSliceImpl::Create(CreateDenseArray<DataItem>({other_schema, schema}));
  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(
      auto result_slice,
      DeepCloneOp(result_db.get())(ds, DataItem(schema::kSchema),
                                   *GetMainDb(db), {GetFallbackDb(db).get()}));
  ASSERT_OK_AND_ASSIGN(
      auto result_metadata,
      result_db->GetSchemaAttr(result_slice[1], schema::kSchemaMetadataAttr));
  ASSERT_OK_AND_ASSIGN(
      auto expected_metadata,
      CreateUuidWithMainObject(result_slice[1], schema::kMetadataSeed));
  EXPECT_EQ(result_metadata, expected_metadata);
  ASSERT_OK_AND_ASSIGN(auto result_metadata_name,
                       result_db->GetAttr(result_metadata, "name"));
  EXPECT_EQ(result_metadata_name,
            DataItem(arolla::Text("object with metadata")));
}

TEST_P(DeepCloneTest, SparseSliceWithItemIds) {
  const int64_t ds_size = 4;

  auto db = DataBagImpl::CreateEmptyDatabag();
  auto ds2 = DataSliceImpl::AllocateEmptyObjects(ds_size);
  auto ds3 = DataSliceImpl::AllocateEmptyObjects(ds_size);
  ASSERT_OK_AND_ASSIGN(
        auto schemas2,
        CreateUuidWithMainObject<internal::ObjectId::kUuidImplicitSchemaFlag>(
            ds2, schema::kImplicitSchemaSeed));
  ASSERT_OK(db->SetAttr(ds2, schema::kSchemaAttr, schemas2));

  ASSERT_OK(db->SetSchemaAttr(schemas2, "a", DataItem(schema::kItemId)));
  ASSERT_OK(db->SetSchemaAttr(schemas2, "b", DataItem(schema::kItemId)));
  ASSERT_OK(db->SetAttr(ds2[2], "a", ds3[0]));
  ASSERT_OK(db->SetAttr(ds2[3], "a", ds3[1]));
  SetSchemaTriples(*db, GenSchemaTriplesFoTests());
  SetDataTriples(*db, GenDataTriplesForTest());

  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(
      auto result,
      DeepCloneOp(result_db.get())(ds2, DataItem(schema::kObject),
                                   *GetMainDb(db), {GetFallbackDb(db).get()}));

  EXPECT_EQ(result.present_count(), 4);
  EXPECT_TRUE(result.dtype() == arolla::GetQType<ObjectId>());
  ASSERT_OK_AND_ASSIGN(auto result_inner0, result_db->GetAttr(result[2], "a"));
  ASSERT_OK_AND_ASSIGN(auto result_inner1, result_db->GetAttr(result[3], "a"));
  ASSERT_OK_AND_ASSIGN(
        auto result_schemas,
        CreateUuidWithMainObject<internal::ObjectId::kUuidImplicitSchemaFlag>(
            result, schema::kImplicitSchemaSeed));
  EXPECT_EQ(result_schemas.present_count(), 4);

  auto expected_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK(expected_db->SetAttr(result, schema::kSchemaAttr, result_schemas));
  TriplesT expected_data_triples = {
      {result[0], {{"a", DataItem()}, {"b", DataItem()}}},
      {result[1], {{"a", DataItem()}, {"b", DataItem()}}},
      {result[2], {{"a", result_inner0}, {"b", DataItem()}}},
      {result[3], {{"a", result_inner1}, {"b", DataItem()}}},
  };
  TriplesT expected_schema_triples = {
      {result_schemas[0],
       {{"a", DataItem(schema::kItemId)}, {"b", DataItem(schema::kItemId)}}},
      {result_schemas[1],
       {{"a", DataItem(schema::kItemId)}, {"b", DataItem(schema::kItemId)}}},
      {result_schemas[2],
       {{"a", DataItem(schema::kItemId)}, {"b", DataItem(schema::kItemId)}}},
      {result_schemas[3],
       {{"a", DataItem(schema::kItemId)}, {"b", DataItem(schema::kItemId)}}},
  };
  SetDataTriples(*expected_db, expected_data_triples);
  SetSchemaTriples(*expected_db, expected_schema_triples);
  EXPECT_THAT(result_db, DataBagEqual(*expected_db));
}

TEST_P(DeepCloneTest, ObjectListReachableAsEntity) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto parent = DataItem(AllocateSingleObject());
  auto list = AllocateEmptyLists(1)[0];
  auto parent_schema = AllocateSchema();
  auto list_schema = AllocateSchema();

  ASSERT_OK(db->ExtendList(
      list, DataSliceImpl::Create(CreateDenseArray<int32_t>({10, 20, 30}))));

  TriplesT schema_triples = {
      {parent_schema, {{"lst", list_schema}}},
      {list_schema,
       {{schema::kListItemsSchemaAttr, DataItem(schema::kInt32)}}}};
  SetSchemaTriples(*db, schema_triples);

  TriplesT data_triples = {
      {parent, {{schema::kSchemaAttr, parent_schema}, {"lst", list}}},
      {list, {{schema::kSchemaAttr, list_schema}}},
  };
  SetDataTriples(*db, data_triples);
  SetSchemaTriples(*db, GenSchemaTriplesFoTests());
  SetDataTriples(*db, GenDataTriplesForTest());

  auto ds = DataSliceImpl::Create(
      CreateDenseArray<DataItem>({parent, list}));
  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(
      auto result_slice,
      DeepCloneOp(result_db.get())(ds, DataItem(schema::kObject),
                                   *GetMainDb(db), {GetFallbackDb(db).get()}));

  auto result_parent = result_slice[0];
  auto result_list = result_slice[1];
  EXPECT_NE(result_parent, parent);
  EXPECT_NE(result_list, list);
  EXPECT_TRUE(result_list.is_list());

  ASSERT_OK_AND_ASSIGN(auto result_list_items,
                       result_db->ExplodeList(result_list));
  EXPECT_EQ(result_list_items.size(), 3);

  ASSERT_OK_AND_ASSIGN(auto result_list_schema_attr,
                       result_db->GetAttr(result_list, schema::kSchemaAttr));
  EXPECT_EQ(result_list_schema_attr, list_schema);

  ASSERT_OK_AND_ASSIGN(auto result_parent_lst,
                       result_db->GetAttr(result_parent, "lst"));
  EXPECT_EQ(result_parent_lst, result_list);

  auto expected_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK(expected_db->ExtendList(
      result_list,
      DataSliceImpl::Create(CreateDenseArray<int32_t>({10, 20, 30}))));
  TriplesT expected_data_triples = {
      {result_parent,
       {{schema::kSchemaAttr, parent_schema}, {"lst", result_list}}},
      {result_list, {{schema::kSchemaAttr, list_schema}}},
  };
  TriplesT expected_schema_triples = {
      {parent_schema, {{"lst", list_schema}}},
      {list_schema,
       {{schema::kListItemsSchemaAttr, DataItem(schema::kInt32)}}}};
  SetDataTriples(*expected_db, expected_data_triples);
  SetSchemaTriples(*expected_db, expected_schema_triples);
  EXPECT_THAT(result_db, DataBagEqual(expected_db));
}

TEST_P(DeepCloneTest, ListSchemaSlice_PrimitiveItems) {
  // LIST[INT32] — list schema is a UUID derived from INT32.
  // After cloning, INT32 doesn't change, so the list schema UUID should be
  // the same as the original (re-derived from the same sub-schema).
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto item_schema = DataItem(schema::kInt32);
  auto list_schema = CreateListSchemaId(item_schema);

  TriplesT schema_triples = {
      {list_schema,
       {{schema::kListItemsSchemaAttr, item_schema}}}};
  SetSchemaTriples(*db, schema_triples);
  SetSchemaTriples(*db, GenSchemaTriplesFoTests());
  SetDataTriples(*db, GenDataTriplesForTest());

  auto ds = DataSliceImpl::Create(/*size=*/1, list_schema);
  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(
      auto result_slice,
      DeepCloneOp(result_db.get())(ds, DataItem(schema::kSchema),
                                   *GetMainDb(db), {GetFallbackDb(db).get()}));
  // The cloned list schema should be re-derived from the same INT32 sub-schema,
  // producing the same UUID.
  auto expected_list_schema = CreateSchemaUuidFromFields(
      schema::kListSchemaSeed,
      {schema::kListItemsSchemaAttr}, {std::cref(item_schema)});
  EXPECT_EQ(result_slice[0], expected_list_schema);
  EXPECT_EQ(result_slice[0], list_schema);
}

TEST_P(DeepCloneTest, ListSchemaSlice_EntityItems) {
  // LIST[EntitySchema] — list schema UUID should be re-derived from the
  // cloned entity schema.
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto entity_schema = AllocateSchema();
  auto item_schema = DataItem(entity_schema);
  auto list_schema = CreateListSchemaId(item_schema);

  TriplesT schema_triples = {
      {list_schema,
       {{schema::kListItemsSchemaAttr, entity_schema}}},
      {entity_schema, {{"x", DataItem(schema::kInt32)}}}};
  SetSchemaTriples(*db, schema_triples);
  SetSchemaTriples(*db, GenSchemaTriplesFoTests());
  SetDataTriples(*db, GenDataTriplesForTest());

  auto ds = DataSliceImpl::Create(/*size=*/1, list_schema);
  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(
      auto result_slice,
      DeepCloneOp(result_db.get())(ds, DataItem(schema::kSchema),
                                   *GetMainDb(db), {GetFallbackDb(db).get()}));
  // The cloned list schema should differ from the original because the entity
  // schema was cloned (got a new allocation).
  EXPECT_NE(result_slice[0], list_schema);

  // Verify the list schema is a proper UUID re-derived from the cloned entity.
  ASSERT_OK_AND_ASSIGN(
      auto result_entity_schema,
      result_db->GetSchemaAttr(result_slice[0], schema::kListItemsSchemaAttr));
  EXPECT_NE(result_entity_schema, entity_schema);
  auto result_item = result_entity_schema;
  auto expected_list_schema = CreateListSchemaId(result_item);
  EXPECT_EQ(result_slice[0], expected_list_schema);

  // Entity attrs should be preserved.
  ASSERT_OK_AND_ASSIGN(
      auto result_x_schema,
      result_db->GetSchemaAttr(result_entity_schema, "x"));
  EXPECT_EQ(result_x_schema, DataItem(schema::kInt32));
}

TEST_P(DeepCloneTest, DictSchemaSlice_PrimitiveKeysValues) {
  // DICT[INT64, FLOAT32] — dict schema is a UUID derived from both key and
  // value schemas. With primitive sub-schemas, the re-derived UUID should
  // match the original.
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto key_schema = DataItem(schema::kInt64);
  auto value_schema = DataItem(schema::kFloat32);
  auto dict_schema = CreateDictSchemaId(key_schema, value_schema);

  TriplesT schema_triples = {
      {dict_schema,
       {{schema::kDictKeysSchemaAttr, key_schema},
        {schema::kDictValuesSchemaAttr, value_schema}}}};
  SetSchemaTriples(*db, schema_triples);
  SetSchemaTriples(*db, GenSchemaTriplesFoTests());
  SetDataTriples(*db, GenDataTriplesForTest());

  auto ds = DataSliceImpl::Create(/*size=*/1, dict_schema);
  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(
      auto result_slice,
      DeepCloneOp(result_db.get())(ds, DataItem(schema::kSchema),
                                   *GetMainDb(db), {GetFallbackDb(db).get()}));
  EXPECT_EQ(result_slice[0], dict_schema);
}

TEST_P(DeepCloneTest, DictSchemaSlice_EntityValues) {
  // DICT[INT64, EntitySchema] — dict schema UUID should be re-derived from
  // the primitive key schema and the cloned entity value schema.
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto key_schema = DataItem(schema::kInt64);
  auto value_entity_schema = AllocateSchema();
  auto value_schema = DataItem(value_entity_schema);
  auto dict_schema = CreateDictSchemaId(key_schema, value_schema);

  TriplesT schema_triples = {
      {dict_schema,
       {{schema::kDictKeysSchemaAttr, key_schema},
        {schema::kDictValuesSchemaAttr, value_entity_schema}}},
      {value_entity_schema, {{"x", DataItem(schema::kInt32)}}}};
  SetSchemaTriples(*db, schema_triples);
  SetSchemaTriples(*db, GenSchemaTriplesFoTests());
  SetDataTriples(*db, GenDataTriplesForTest());

  auto ds = DataSliceImpl::Create(/*size=*/1, dict_schema);
  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(
      auto result_slice,
      DeepCloneOp(result_db.get())(ds, DataItem(schema::kSchema),
                                   *GetMainDb(db), {GetFallbackDb(db).get()}));
  EXPECT_NE(result_slice[0], dict_schema);

  ASSERT_OK_AND_ASSIGN(
      auto result_value_schema,
      result_db->GetSchemaAttr(result_slice[0],
                               schema::kDictValuesSchemaAttr));
  EXPECT_NE(result_value_schema, value_entity_schema);
  ASSERT_OK_AND_ASSIGN(
      auto result_key_schema,
      result_db->GetSchemaAttr(result_slice[0],
                               schema::kDictKeysSchemaAttr));
  EXPECT_EQ(result_key_schema, key_schema);

  // Verify the dict schema UUID was properly re-derived.
  auto expected_dict_schema = CreateDictSchemaId(
      result_key_schema, result_value_schema);
  EXPECT_EQ(result_slice[0], expected_dict_schema);
}

TEST_P(DeepCloneTest, NestedListSchemaSlice) {
  // LIST[LIST[INT32]] — both inner and outer list schemas are UUIDs.
  // Inner: LIST[INT32] with UUID derived from INT32
  // Outer: LIST[inner] with UUID derived from inner's UUID
  // After cloning, INT32 doesn't change, so inner stays the same UUID,
  // and outer is re-derived from that same inner UUID.
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto int_schema = DataItem(schema::kInt32);
  auto inner_list_schema = CreateListSchemaId(int_schema);
  auto outer_list_schema = CreateListSchemaId(inner_list_schema);

  TriplesT schema_triples = {
      {inner_list_schema,
       {{schema::kListItemsSchemaAttr, int_schema}}},
      {outer_list_schema,
       {{schema::kListItemsSchemaAttr, inner_list_schema}}}};
  SetSchemaTriples(*db, schema_triples);
  SetSchemaTriples(*db, GenSchemaTriplesFoTests());
  SetDataTriples(*db, GenDataTriplesForTest());

  auto ds = DataSliceImpl::Create(/*size=*/1, outer_list_schema);
  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(
      auto result_slice,
      DeepCloneOp(result_db.get())(ds, DataItem(schema::kSchema),
                                   *GetMainDb(db), {GetFallbackDb(db).get()}));
  // All sub-schemas are primitive, so UUIDs should be unchanged.
  EXPECT_EQ(result_slice[0], outer_list_schema);

  ASSERT_OK_AND_ASSIGN(
      auto result_inner,
      result_db->GetSchemaAttr(result_slice[0], schema::kListItemsSchemaAttr));
  EXPECT_EQ(result_inner, inner_list_schema);
}

TEST_P(DeepCloneTest, ListSchemaSlice_SharedSubSchema) {
  // Two list schemas sharing the same entity sub-schema.
  // LIST_A[EntitySchema], LIST_B[EntitySchema]
  // After cloning, both should reference the same cloned entity schema,
  // and both UUIDs should be re-derived consistently.
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto entity_schema = AllocateSchema();
  auto entity_item = DataItem(entity_schema);
  auto list_schema_a = CreateListSchemaId(entity_item);
  auto list_schema_b = CreateListSchemaId(entity_item);
  // Same formula, same sub-schema → same UUID.
  EXPECT_EQ(list_schema_a, list_schema_b);

  // Create a wrapper schema that references both list schemas through
  // different paths.
  auto wrapper = AllocateSchema();
  TriplesT schema_triples = {
      {wrapper, {{"list_a", list_schema_a}, {"list_b", list_schema_b}}},
      {list_schema_a,
       {{schema::kListItemsSchemaAttr, entity_schema}}},
      {entity_schema, {{"x", DataItem(schema::kInt32)}}}};
  SetSchemaTriples(*db, schema_triples);
  SetSchemaTriples(*db, GenSchemaTriplesFoTests());
  SetDataTriples(*db, GenDataTriplesForTest());

  auto ds = DataSliceImpl::Create(/*size=*/1, wrapper);
  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(
      auto result_slice,
      DeepCloneOp(result_db.get())(ds, DataItem(schema::kSchema),
                                   *GetMainDb(db), {GetFallbackDb(db).get()}));

  ASSERT_OK_AND_ASSIGN(
      auto result_list_a,
      result_db->GetSchemaAttr(result_slice[0], "list_a"));
  ASSERT_OK_AND_ASSIGN(
      auto result_list_b,
      result_db->GetSchemaAttr(result_slice[0], "list_b"));
  // Both should get the same re-derived UUID.
  EXPECT_EQ(result_list_a, result_list_b);
  EXPECT_NE(result_list_a, list_schema_a);

  // Verify the list schema references the cloned entity schema.
  ASSERT_OK_AND_ASSIGN(
      auto result_entity,
      result_db->GetSchemaAttr(result_list_a, schema::kListItemsSchemaAttr));
  EXPECT_NE(result_entity, entity_schema);
  auto expected_list = CreateListSchemaId(result_entity);
  EXPECT_EQ(result_list_a, expected_list);
}

TEST_P(DeepCloneTest, ListAndDictSchemaSlice_EntityItems) {
  // [LIST[EntitySchemaA], DICT[INT64, EntitySchemaB]] — both UUIDs should be
  // re-derived from the cloned entity schemas.
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto entity_schema_a = AllocateSchema();
  auto entity_schema_b = AllocateSchema();
  auto key_schema = DataItem(schema::kInt64);
  auto list_schema = CreateListSchemaId(entity_schema_a);
  auto dict_schema = CreateDictSchemaId(key_schema, entity_schema_b);

  TriplesT schema_triples = {
      {list_schema, {{schema::kListItemsSchemaAttr, entity_schema_a}}},
      {dict_schema,
       {{schema::kDictKeysSchemaAttr, key_schema},
        {schema::kDictValuesSchemaAttr, entity_schema_b}}},
      {entity_schema_a, {{"x", DataItem(schema::kInt32)}}},
      {entity_schema_b, {{"y", DataItem(schema::kInt32)}}}};
  SetSchemaTriples(*db, schema_triples);
  SetSchemaTriples(*db, GenSchemaTriplesFoTests());
  SetDataTriples(*db, GenDataTriplesForTest());

  auto ds = DataSliceImpl::Create(
      CreateDenseArray<DataItem>({list_schema, dict_schema}));
  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(
      auto result_slice,
      DeepCloneOp(result_db.get())(ds, DataItem(schema::kSchema),
                                   *GetMainDb(db), {GetFallbackDb(db).get()}));

  ASSERT_OK_AND_ASSIGN(
      auto result_entity_schema_a,
      result_db->GetSchemaAttr(result_slice[0], schema::kListItemsSchemaAttr));
  EXPECT_NE(result_entity_schema_a, entity_schema_a);
  EXPECT_EQ(result_slice[0], CreateListSchemaId(result_entity_schema_a));

  ASSERT_OK_AND_ASSIGN(
      auto result_entity_schema_b,
      result_db->GetSchemaAttr(result_slice[1], schema::kDictValuesSchemaAttr));
  EXPECT_NE(result_entity_schema_b, entity_schema_b);
  EXPECT_EQ(result_slice[1],
            CreateDictSchemaId(key_schema, result_entity_schema_b));
}

TEST_P(DeepCloneTest, UnprunedAllocationIdsWithMaskedImplicitSchema) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto objs_a = DataSliceImpl::AllocateEmptyObjects(4);
  auto objs_b = DataSliceImpl::AllocateEmptyObjects(4);
  ASSERT_OK_AND_ASSIGN(
      auto schemas_a,
      CreateUuidWithMainObject<ObjectId::kUuidImplicitSchemaFlag>(
          objs_a, schema::kImplicitSchemaSeed));
  ASSERT_OK_AND_ASSIGN(
      auto schemas_b,
      CreateUuidWithMainObject<ObjectId::kUuidImplicitSchemaFlag>(
          objs_b, schema::kImplicitSchemaSeed));
  ASSERT_OK(db->SetAttr(objs_a, schema::kSchemaAttr, schemas_a));
  ASSERT_OK(db->SetAttr(objs_b, schema::kSchemaAttr, schemas_b));
  ASSERT_OK(db->SetSchemaAttr(schemas_a, "b", DataItem(schema::kObject)));
  ASSERT_OK(db->SetSchemaAttr(schemas_b, "x", DataItem(schema::kInt32)));
  ASSERT_OK(db->SetAttr(objs_a[0], "b", objs_b[0]));
  ASSERT_OK(db->SetAttr(objs_b[0], "x", DataItem(7)));

  // SubSlice preserves allocation_ids() from the parent slice, so `sub` carries
  // `schemas_b`'s stale implicit-schema AllocationId even though only
  // `objs_a[0]` is present.
  auto combined = DataSliceImpl::Create(CreateDenseArray<ObjectId>(
      {objs_a[0].value<ObjectId>(), schemas_b[0].value<ObjectId>()}));
  auto sub = combined.SubSlice(0, 1);
  ASSERT_EQ(sub.allocation_ids().size(), 2);

  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(
      auto result_slice,
      DeepCloneOp(result_db.get())(sub, DataItem(schema::kObject),
                                   *GetMainDb(db), {GetFallbackDb(db).get()}));
  ASSERT_EQ(result_slice.size(), 1);
  EXPECT_NE(result_slice[0], objs_a[0]);
  ASSERT_OK_AND_ASSIGN(auto cloned_b, result_db->GetAttr(result_slice[0], "b"));
  EXPECT_NE(cloned_b, objs_b[0]);
  ASSERT_OK_AND_ASSIGN(auto cloned_x, result_db->GetAttr(cloned_b, "x"));
  EXPECT_EQ(cloned_x, DataItem(7));
  ASSERT_OK_AND_ASSIGN(auto cloned_b_schema,
                       result_db->GetAttr(cloned_b, schema::kSchemaAttr));
  ASSERT_OK_AND_ASSIGN(
      auto expected_b_schema,
      CreateUuidWithMainObject<ObjectId::kUuidImplicitSchemaFlag>(
          cloned_b, schema::kImplicitSchemaSeed));
  EXPECT_EQ(cloned_b_schema, expected_b_schema);
}

TEST_P(DeepCloneTest, UnprunedAllocationIdsInSchemaMetadata) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto objs = DataSliceImpl::AllocateEmptyObjects(4);
  auto other_objs = DataSliceImpl::AllocateEmptyObjects(4);
  ASSERT_OK_AND_ASSIGN(
      auto impl_schemas,
      CreateUuidWithMainObject<ObjectId::kUuidImplicitSchemaFlag>(
          objs, schema::kImplicitSchemaSeed));
  ASSERT_OK_AND_ASSIGN(
      auto meta, CreateUuidWithMainObject(impl_schemas, schema::kMetadataSeed));
  ASSERT_OK_AND_ASSIGN(
      auto meta_schemas,
      CreateUuidWithMainObject<ObjectId::kUuidImplicitSchemaFlag>(
          meta, schema::kImplicitSchemaSeed));
  auto child = DataItem(AllocateSingleObject());
  auto child_schema = AllocateSchema();
  auto other_schema = AllocateSchema();

  ASSERT_OK(db->SetAttr(objs, schema::kSchemaAttr, impl_schemas));
  ASSERT_OK(db->SetAttr(meta, schema::kSchemaAttr, meta_schemas));
  ASSERT_OK(db->SetSchemaAttr(meta_schemas, "tag", DataItem(schema::kString)));
  ASSERT_OK(db->SetAttr(meta[0], "tag", DataItem(arolla::Text("m0"))));
  // Populate the DenseSource for `kSchemaMetadataAttr` on `impl_schemas` with
  // both `meta` and `other_objs` so fetching metadata for `impl_schemas[0]`
  // carries `other_objs`'s stale AllocationId.
  ASSERT_OK(db->SetSchemaAttr(
      impl_schemas, schema::kSchemaMetadataAttr,
      DataSliceImpl::Create(CreateDenseArray<ObjectId>(
          {meta[0].value<ObjectId>(), other_objs[1].value<ObjectId>(),
           other_objs[2].value<ObjectId>(),
           other_objs[3].value<ObjectId>()}))));
  ASSERT_OK_AND_ASSIGN(
      auto fetched_meta,
      db->GetSchemaAttrAllowMissing(impl_schemas.SubSlice(0, 1),
                                    schema::kSchemaMetadataAttr));
  ASSERT_EQ(fetched_meta.allocation_ids().size(), 2);
  ASSERT_OK(db->SetSchemaAttr(impl_schemas, "child", child_schema));
  ASSERT_OK(db->SetAttr(objs[0], "child", child));
  ASSERT_OK(db->SetSchemaAttr(child_schema, "other", other_schema));
  ASSERT_OK(db->SetAttr(child, "other", other_objs[1]));
  ASSERT_OK(db->SetSchemaAttr(other_schema, "x", DataItem(schema::kInt32)));
  ASSERT_OK(db->SetAttr(other_objs[1], "x", DataItem(42)));

  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(
      auto result_slice,
      DeepCloneOp(result_db.get())(objs.SubSlice(0, 1),
                                   DataItem(schema::kObject), *GetMainDb(db),
                                   {GetFallbackDb(db).get()}));
  ASSERT_EQ(result_slice.size(), 1);
  ASSERT_OK_AND_ASSIGN(auto cloned_child,
                       result_db->GetAttr(result_slice[0], "child"));
  ASSERT_OK_AND_ASSIGN(auto cloned_other,
                       result_db->GetAttr(cloned_child, "other"));
  EXPECT_NE(cloned_other, other_objs[1]);
  EXPECT_NE(AllocationId(cloned_other.value<ObjectId>()), AllocationId());
  EXPECT_EQ(AllocationId(cloned_other.value<ObjectId>()).Capacity(),
            AllocationId(other_objs[1].value<ObjectId>()).Capacity());
  EXPECT_EQ(cloned_other.value<ObjectId>().Offset(),
            other_objs[1].value<ObjectId>().Offset());
  ASSERT_OK_AND_ASSIGN(auto cloned_x, result_db->GetAttr(cloned_other, "x"));
  EXPECT_EQ(cloned_x, DataItem(42));
  ASSERT_OK_AND_ASSIGN(
      auto cloned_schema,
      result_db->GetAttr(result_slice[0], schema::kSchemaAttr));
  ASSERT_OK_AND_ASSIGN(
      auto cloned_meta,
      result_db->GetSchemaAttr(cloned_schema, schema::kSchemaMetadataAttr));
  ASSERT_OK_AND_ASSIGN(auto cloned_tag, result_db->GetAttr(cloned_meta, "tag"));
  EXPECT_EQ(cloned_tag, DataItem(arolla::Text("m0")));
}

TEST_P(DeepCloneTest, HeterogeneousObjectAttributeSchemas) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto objs = DataSliceImpl::AllocateEmptyObjects(4);
  ASSERT_OK_AND_ASSIGN(
      auto impl_schemas,
      CreateUuidWithMainObject<ObjectId::kUuidImplicitSchemaFlag>(
          objs, schema::kImplicitSchemaSeed));
  auto schema_a = AllocateSchema();
  auto schema_b = AllocateSchema();
  auto children_a = DataSliceImpl::AllocateEmptyObjects(4);
  auto children_b = DataSliceImpl::AllocateEmptyObjects(4);

  ASSERT_OK(db->SetAttr(objs, schema::kSchemaAttr, impl_schemas));
  ASSERT_OK(db->SetSchemaAttr(
      impl_schemas, "child",
      DataSliceImpl::Create(CreateDenseArray<ObjectId>(
          {schema_a.value<ObjectId>(), schema_b.value<ObjectId>(),
           schema_a.value<ObjectId>(), schema_b.value<ObjectId>()}))));
  ASSERT_OK(db->SetAttr(
      objs, "child",
      DataSliceImpl::Create(CreateDenseArray<ObjectId>(
          {children_a[0].value<ObjectId>(), children_b[1].value<ObjectId>(),
           children_a[2].value<ObjectId>(),
           children_b[3].value<ObjectId>()}))));
  ASSERT_OK(db->SetSchemaAttr(schema_a, "x", DataItem(schema::kInt32)));
  ASSERT_OK(db->SetSchemaAttr(schema_b, "x", DataItem(schema::kInt32)));
  ASSERT_OK(db->SetAttr(children_a[0], "x", DataItem(10)));
  ASSERT_OK(db->SetAttr(children_b[1], "x", DataItem(200)));
  ASSERT_OK(db->SetAttr(children_a[2], "x", DataItem(30)));
  ASSERT_OK(db->SetAttr(children_b[3], "x", DataItem(400)));

  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(
      auto result_slice,
      DeepCloneOp(result_db.get())(objs, DataItem(schema::kObject),
                                   *GetMainDb(db), {GetFallbackDb(db).get()}));
  ASSERT_EQ(result_slice.size(), 4);
  ASSERT_OK_AND_ASSIGN(auto cloned_children,
                       result_db->GetAttr(result_slice, "child"));
  EXPECT_NE(cloned_children[0], children_a[0]);
  EXPECT_NE(cloned_children[1], children_b[1]);
  EXPECT_NE(cloned_children[2], children_a[2]);
  EXPECT_NE(cloned_children[3], children_b[3]);
  ASSERT_OK_AND_ASSIGN(auto cloned_xs,
                       result_db->GetAttr(cloned_children, "x"));
  EXPECT_THAT(cloned_xs, ::testing::ElementsAre(DataItem(10), DataItem(200),
                                                DataItem(30), DataItem(400)));
}

TEST_P(DeepCloneTest, MixedItemIdAndEntityObjectAttributeSchemas) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto objs = DataSliceImpl::AllocateEmptyObjects(4);
  ASSERT_OK_AND_ASSIGN(
      auto impl_schemas,
      CreateUuidWithMainObject<ObjectId::kUuidImplicitSchemaFlag>(
          objs, schema::kImplicitSchemaSeed));
  auto entity_schema = AllocateSchema();
  auto entity_child = DataItem(AllocateSingleObject());
  auto obj_child = DataItem(AllocateSingleObject());
  ASSERT_OK_AND_ASSIGN(
      auto obj_child_schema,
      CreateUuidWithMainObject<ObjectId::kUuidImplicitSchemaFlag>(
          obj_child, schema::kImplicitSchemaSeed));
  auto itemids = DataSliceImpl::AllocateEmptyObjects(4);

  ASSERT_OK(db->SetAttr(objs, schema::kSchemaAttr, impl_schemas));
  ASSERT_OK(db->SetSchemaAttr(
      impl_schemas, "child",
      DataSliceImpl::Create(CreateDenseArray<DataItem>(
          {entity_schema, DataItem(schema::kItemId), DataItem(schema::kObject),
           DataItem(schema::kItemId)}))));
  ASSERT_OK(db->SetAttr(
      objs, "child",
      DataSliceImpl::Create(CreateDenseArray<ObjectId>(
          {entity_child.value<ObjectId>(), itemids[1].value<ObjectId>(),
           obj_child.value<ObjectId>(), itemids[3].value<ObjectId>()}))));
  ASSERT_OK(db->SetSchemaAttr(entity_schema, "x", DataItem(schema::kInt32)));
  ASSERT_OK(db->SetAttr(entity_child, "x", DataItem(10)));
  ASSERT_OK(db->SetAttr(obj_child, schema::kSchemaAttr, obj_child_schema));
  ASSERT_OK(db->SetSchemaAttr(obj_child_schema, "x", DataItem(schema::kInt32)));
  ASSERT_OK(db->SetAttr(obj_child, "x", DataItem(30)));

  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(
      auto result_slice,
      DeepCloneOp(result_db.get())(objs, DataItem(schema::kObject),
                                   *GetMainDb(db), {GetFallbackDb(db).get()}));
  ASSERT_EQ(result_slice.size(), 4);
  ASSERT_OK_AND_ASSIGN(auto cloned_children,
                       result_db->GetAttr(result_slice, "child"));
  EXPECT_NE(cloned_children[0], entity_child);
  EXPECT_EQ(cloned_children[1], itemids[1]);
  EXPECT_NE(cloned_children[2], obj_child);
  EXPECT_EQ(cloned_children[3], itemids[3]);
  ASSERT_OK_AND_ASSIGN(auto x0, result_db->GetAttr(cloned_children[0], "x"));
  ASSERT_OK_AND_ASSIGN(auto x2, result_db->GetAttr(cloned_children[2], "x"));
  EXPECT_EQ(x0, DataItem(10));
  EXPECT_EQ(x2, DataItem(30));
}

TEST_P(DeepCloneTest, AllMissingObjectSubSlice) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto objs = DataSliceImpl::AllocateEmptyObjects(4);
  auto sparse = DataSliceImpl::Create(
      CreateDenseArray<ObjectId>({objs[0].value<ObjectId>(), std::nullopt}));
  auto all_missing = sparse.SubSlice(1, 1);
  ASSERT_EQ(all_missing.present_count(), 0);
  ASSERT_FALSE(all_missing.allocation_ids().empty());

  auto schema = AllocateSchema();
  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(
      auto result_slice,
      DeepCloneOp(result_db.get())(all_missing, schema, *GetMainDb(db),
                                   {GetFallbackDb(db).get()}));
  EXPECT_EQ(result_slice.size(), 1);
  EXPECT_TRUE(result_slice.is_empty_and_unknown());
  EXPECT_TRUE(result_slice.allocation_ids().empty());
}

TEST_P(DeepCloneTest, PartialAttrPresenceInBigImplicitSchemaAllocation) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto objs = DataSliceImpl::AllocateEmptyObjects(4);
  ASSERT_OK_AND_ASSIGN(
      auto impl_schemas,
      CreateUuidWithMainObject<ObjectId::kUuidImplicitSchemaFlag>(
          objs, schema::kImplicitSchemaSeed));
  ASSERT_OK(db->SetAttr(objs, schema::kSchemaAttr, impl_schemas));
  ASSERT_OK(db->SetSchemaAttr(
      impl_schemas, "a",
      DataSliceImpl::Create(CreateDenseArray<schema::DType>(
          {schema::kInt32, std::nullopt, schema::kInt32, std::nullopt}))));
  ASSERT_OK(db->SetSchemaAttr(
      impl_schemas, "b",
      DataSliceImpl::Create(CreateDenseArray<schema::DType>(
          {std::nullopt, schema::kInt32, std::nullopt, schema::kInt32}))));
  ASSERT_OK(db->SetAttr(objs[0], "a", DataItem(10)));
  // Unreferenced attr on objs[1] (absent from impl_schemas[1]) should not be
  // cloned.
  ASSERT_OK(db->SetAttr(objs[1], "a", DataItem(999)));
  ASSERT_OK(db->SetAttr(objs[1], "b", DataItem(20)));
  ASSERT_OK(db->SetAttr(objs[3], "b", DataItem(40)));

  auto result_db = DataBagImpl::CreateEmptyDatabag();
  ASSERT_OK_AND_ASSIGN(
      auto result_slice,
      DeepCloneOp(result_db.get())(objs, DataItem(schema::kObject),
                                   *GetMainDb(db), {GetFallbackDb(db).get()}));
  ASSERT_EQ(result_slice.size(), 4);
  ASSERT_OK_AND_ASSIGN(auto cloned_schemas,
                       result_db->GetAttr(result_slice, schema::kSchemaAttr));
  ASSERT_OK_AND_ASSIGN(
      auto cloned_schema_a,
      result_db->GetSchemaAttrAllowMissing(cloned_schemas, "a"));
  EXPECT_THAT(cloned_schema_a,
              ::testing::ElementsAre(DataItem(schema::kInt32), DataItem(),
                                     DataItem(schema::kInt32), DataItem()));
  ASSERT_OK_AND_ASSIGN(
      auto cloned_schema_b,
      result_db->GetSchemaAttrAllowMissing(cloned_schemas, "b"));
  EXPECT_THAT(cloned_schema_b,
              ::testing::ElementsAre(DataItem(), DataItem(schema::kInt32),
                                     DataItem(), DataItem(schema::kInt32)));
  ASSERT_OK_AND_ASSIGN(auto cloned_a, result_db->GetAttr(result_slice, "a"));
  EXPECT_THAT(cloned_a, ::testing::ElementsAre(DataItem(10), DataItem(),
                                               DataItem(), DataItem()));
  ASSERT_OK_AND_ASSIGN(auto cloned_b, result_db->GetAttr(result_slice, "b"));
  EXPECT_THAT(cloned_b, ::testing::ElementsAre(DataItem(), DataItem(20),
                                               DataItem(), DataItem(40)));
}

TEST_P(DeepCloneTest, EmptyDictsSlice) {
  auto db = DataBagImpl::CreateEmptyDatabag();
  auto dicts = AllocateEmptyDicts(3);
  auto dict_schema = AllocateSchema();
  TriplesT schema_triples = {
      {dict_schema,
       {{schema::kDictKeysSchemaAttr, DataItem(schema::kInt64)},
        {schema::kDictValuesSchemaAttr, DataItem(schema::kFloat32)}}}};
  SetSchemaTriples(*db, schema_triples);

  // Entity-schema empty dicts.
  {
    auto result_db = DataBagImpl::CreateEmptyDatabag();
    ASSERT_OK_AND_ASSIGN(
        auto result_slice,
        DeepCloneOp(result_db.get())(dicts, dict_schema, *GetMainDb(db),
                                     {GetFallbackDb(db).get()}));
    ASSERT_EQ(result_slice.size(), 3);
    for (int i = 0; i < 3; ++i) {
      EXPECT_NE(result_slice[i], dicts[i]);
      EXPECT_TRUE(result_slice[i].is_dict());
    }
    ASSERT_OK_AND_ASSIGN(auto keys_and_edge,
                         result_db->GetDictKeys(result_slice));
    EXPECT_EQ(keys_and_edge.first.size(), 0);
  }

  // Object-schema empty dicts.
  ASSERT_OK(db->SetAttr(dicts, schema::kSchemaAttr,
                        DataSliceImpl::Create(dicts.size(), dict_schema)));
  {
    auto result_db = DataBagImpl::CreateEmptyDatabag();
    ASSERT_OK_AND_ASSIGN(
        auto result_slice,
        DeepCloneOp(result_db.get())(dicts, DataItem(schema::kObject),
                                     *GetMainDb(db),
                                     {GetFallbackDb(db).get()}));
    ASSERT_EQ(result_slice.size(), 3);
    ASSERT_OK_AND_ASSIGN(auto cloned_schemas,
                         result_db->GetAttr(result_slice, schema::kSchemaAttr));
    EXPECT_THAT(cloned_schemas, ::testing::ElementsAre(dict_schema, dict_schema,
                                                       dict_schema));
    ASSERT_OK_AND_ASSIGN(auto keys_and_edge,
                         result_db->GetDictKeys(result_slice));
    EXPECT_EQ(keys_and_edge.first.size(), 0);
  }
}

}  // namespace
}  // namespace koladata::internal

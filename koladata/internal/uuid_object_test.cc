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
#include "koladata/internal/uuid_object.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <random>
#include <utility>
#include <vector>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/container/flat_hash_set.h"
#include "absl/log/check.h"
#include "absl/strings/string_view.h"
#include "arolla/dense_array/dense_array.h"
#include "arolla/memory/optional_value.h"
#include "arolla/qtype/base_types.h"
#include "arolla/qtype/qtype_traits.h"
#include "arolla/util/bytes.h"
#include "arolla/util/fingerprint.h"
#include "arolla/util/text.h"
#include "koladata/internal/data_item.h"
#include "koladata/internal/data_slice.h"
#include "koladata/internal/dtype.h"
#include "koladata/internal/object_id.h"
#include "koladata/internal/testing/matchers.h"

namespace koladata::internal {
namespace {

using ::arolla::OptionalValue;
using ::arolla::Text;
using ::koladata::internal::testing::IsEquivalentTo;
using ::testing::ElementsAreArray;
using ::testing::Not;

TEST(UuidTest, CreateUuidObject) {
  std::vector<ObjectId> uuids = {
      CreateUuidObject(arolla::FingerprintHasher("").Combine(42).Finish()),
      CreateUuidObject(arolla::FingerprintHasher("").Combine(42).Finish(),
                       UuidType::kList),
      CreateUuidObject(arolla::FingerprintHasher("").Combine(42).Finish(),
                       UuidType::kDict)};
  for (size_t i = 0; i < uuids.size(); ++i) {
    EXPECT_FALSE(uuids[i].IsAllocated());
    EXPECT_TRUE(uuids[i].IsUuid());
  }
  EXPECT_TRUE(uuids[1].IsList());
  EXPECT_TRUE(uuids[2].IsDict());

  EXPECT_NE(uuids[0], uuids[1]);
  EXPECT_NE(uuids[0], uuids[2]);
  EXPECT_NE(uuids[1], uuids[2]);
}

TEST(UuidTest, CreateUuidFromFields) {
  DataItem x(5);
  DataItem y(7.0f);
  DataItem q = CreateUuidFromFields("", {"x", "y"}, {x, y});
  ASSERT_EQ(q.dtype(), arolla::GetQType<ObjectId>());
  EXPECT_TRUE(q.value<ObjectId>().IsUuid());
}

TEST(UuidTest, CreateUuidFromFields_List_DataItem) {
  DataItem x(5);
  DataItem y(7.0f);
  DataItem l = CreateUuidFromFields("", {"x", "y"}, {x, y}, UuidType::kList);
  ASSERT_EQ(l.dtype(), arolla::GetQType<ObjectId>());
  EXPECT_TRUE(l.value<ObjectId>().IsUuid());
  EXPECT_TRUE(l.value<ObjectId>().IsList());

  // Not equal to regular uuid.
  EXPECT_NE(l, CreateUuidFromFields("", {"x", "y"}, {x, y}));
  // Not equal to seeded uuid.
  EXPECT_NE(l,
            CreateUuidFromFields("seed", {"x", "y"}, {x, y}, UuidType::kList));
}

TEST(UuidTest, CreateUuidFromFields_List_DataSliceImpl) {
  auto x_slice = DataSliceImpl::Create(
      arolla::CreateDenseArray<int>(std::vector<OptionalValue<int>>{5}));
  auto y_slice = DataSliceImpl::Create(
      arolla::CreateDenseArray<float>(std::vector<OptionalValue<float>>{7.0f}));

  ASSERT_OK_AND_ASSIGN(DataSliceImpl l_slice,
                       CreateUuidFromFields("", {"x", "y"}, {x_slice, y_slice},
                                            UuidType::kList));

  DataItem x(5);
  DataItem y(7.0f);
  // DataSliceImpl result is just broadcasted DataItem result.
  EXPECT_EQ(l_slice[0],
            CreateUuidFromFields("", {"x", "y"}, {x, y}, UuidType::kList));
}

TEST(UuidTest, CreateUuidFromFields_Dict_DataItem) {
  DataItem x(5);
  DataItem y(7.0f);
  DataItem d = CreateUuidFromFields("", {"x", "y"}, {x, y}, UuidType::kDict);
  ASSERT_EQ(d.dtype(), arolla::GetQType<ObjectId>());
  EXPECT_TRUE(d.value<ObjectId>().IsUuid());
  EXPECT_TRUE(d.value<ObjectId>().IsDict());

  // Not equal to regular uuid.
  EXPECT_NE(d, CreateUuidFromFields("", {"x", "y"}, {x, y}));
  // Not equal to seeded uuid.
  EXPECT_NE(d,
            CreateUuidFromFields("seed", {"x", "y"}, {x, y}, UuidType::kDict));
}

TEST(UuidTest, CreateUuidFromFields_Dict_DataSliceImpl) {
  auto x_slice = DataSliceImpl::Create(
      arolla::CreateDenseArray<int>(std::vector<OptionalValue<int>>{5}));
  auto y_slice = DataSliceImpl::Create(
      arolla::CreateDenseArray<float>(std::vector<OptionalValue<float>>{7.0f}));

  ASSERT_OK_AND_ASSIGN(DataSliceImpl d_slice,
                       CreateUuidFromFields("", {"x", "y"}, {x_slice, y_slice},
                                            UuidType::kDict));

  DataItem x(5);
  DataItem y(7.0f);
  // DataSliceImpl result is just broadcasted DataItem result.
  EXPECT_EQ(d_slice[0],
            CreateUuidFromFields("", {"x", "y"}, {x, y}, UuidType::kDict));
}

TEST(UuidTest, CreateUuidFromFields_Seed) {
  DataItem x(5);
  DataItem y(7.0f);
  DataItem seeded_uuid_1 = CreateUuidFromFields("seed_1", {"x", "y"}, {x, y});
  DataItem seeded_uuid_2 = CreateUuidFromFields("seed_2", {"x", "y"}, {x, y});
  DataItem seeded_uuid_2_again =
      CreateUuidFromFields("seed_2", {"x", "y"}, {x, y});

  ASSERT_EQ(seeded_uuid_1.dtype(), arolla::GetQType<ObjectId>());
  EXPECT_TRUE(seeded_uuid_1.value<ObjectId>().IsUuid());
  EXPECT_NE(seeded_uuid_1.value<ObjectId>(), seeded_uuid_2.value<ObjectId>());
  EXPECT_EQ(seeded_uuid_2.value<ObjectId>(),
            seeded_uuid_2_again.value<ObjectId>());
}

TEST(UuidTest, CreateUuidFromFields_MixedTypes) {
  DataItem x(5);
  DataItem y(7.0f);
  DataItem q = CreateUuidFromFields("", {"x", "y"}, {x, y});

  DataItem a(Text("5"));
  DataItem b(7.0);
  DataItem w = CreateUuidFromFields("", {"x", "y"}, {a, b});

  auto x_slice = DataSliceImpl::Create(
      arolla::CreateDenseArray<int>(
          std::vector<OptionalValue<int>>{5, std::nullopt}),
      arolla::CreateDenseArray<Text>(
          std::vector<OptionalValue<Text>>{std::nullopt, Text("5")}));
  auto y_slice = DataSliceImpl::Create(
      arolla::CreateDenseArray<float>(
          std::vector<OptionalValue<float>>{7.0f, std::nullopt}),
      arolla::CreateDenseArray<double>(
          std::vector<OptionalValue<double>>{std::nullopt, 7.0}));

  ASSERT_OK_AND_ASSIGN(
      DataSliceImpl uuid_slice,
      CreateUuidFromFields("", {"x", "y"}, {x_slice, y_slice}));

  EXPECT_EQ(uuid_slice[0], q);
  EXPECT_EQ(uuid_slice[1], w);

  EXPECT_TRUE(uuid_slice.allocation_ids().contains_small_allocation_id());
  EXPECT_TRUE(uuid_slice.allocation_ids().empty());
}

TEST(UuidTest, CreateUuidFromFields_MixedTypes_Seed) {
  DataItem x(5);
  DataItem y(7.0f);
  DataItem q = CreateUuidFromFields("", {"x", "y"}, {x, y});

  DataItem a(Text("5"));
  DataItem b(7.0);
  DataItem w = CreateUuidFromFields("seed", {"x", "y"}, {a, b});

  auto x_slice = DataSliceImpl::Create(
      arolla::CreateDenseArray<int>(
          std::vector<OptionalValue<int>>{5, std::nullopt}),
      arolla::CreateDenseArray<Text>(
          std::vector<OptionalValue<Text>>{std::nullopt, Text("5")}));
  auto y_slice = DataSliceImpl::Create(
      arolla::CreateDenseArray<float>(
          std::vector<OptionalValue<float>>{7.0f, std::nullopt}),
      arolla::CreateDenseArray<double>(
          std::vector<OptionalValue<double>>{std::nullopt, 7.0}));

  ASSERT_OK_AND_ASSIGN(
      DataSliceImpl uuid_slice,
      CreateUuidFromFields("seed", {"x", "y"}, {x_slice, y_slice}));

  EXPECT_NE(uuid_slice[0], q);
  EXPECT_EQ(uuid_slice[1], w);
}

TEST(UuidTest, CreateUuidFromFieldsTypesUsed) {
  {
    DataItem x(5);
    DataItem y(int64_t{5});
    EXPECT_NE(CreateUuidFromFields("", {"x", "y"}, {x, y}),
              CreateUuidFromFields("", {"y", "x"}, {x, y}));
  }
  {
    DataItem x(float{0});
    DataItem y(int32_t{0});
    EXPECT_NE(CreateUuidFromFields("", {"x", "y"}, {x, y}),
              CreateUuidFromFields("", {"y", "x"}, {x, y}));
  }
  {
    DataItem x(Text("5"));
    DataItem y(arolla::Bytes("5"));
    EXPECT_NE(CreateUuidFromFields("", {"x", "y"}, {x, y}),
              CreateUuidFromFields("", {"y", "x"}, {x, y}));
  }
}

TEST(UuidTest, CreateUuidFromFieldsDataItemAllTypesOrderIndependent) {
  DataItem x(1.5f);
  DataItem y(1.5);
  DataItem z(57);
  DataItem q(int64_t{75});
  DataItem w(Text("57"));
  DataItem e(arolla::Bytes("75"));
  DataItem r(AllocateSingleObject());
  DataItem t;
  auto attr_names =
      std::vector<absl::string_view>{"x", "y", "z", "q", "w", "e", "r", "t"};
  auto attr_values = std::vector<std::reference_wrapper<const DataItem>>{
      x, y, z, q, w, e, r, t};
  DataItem item = CreateUuidFromFields("", attr_names, attr_values);
  ASSERT_EQ(item.dtype(), arolla::GetQType<ObjectId>());
  auto id = item.value<ObjectId>();
  EXPECT_TRUE(id.IsUuid());

  for (int64_t i = 0; i != 11; ++i) {
    std::random_device rd;
    std::mt19937 seed1(rd());
    auto seed2 = seed1;
    std::shuffle(attr_names.begin(), attr_names.end(), seed1);
    std::shuffle(attr_values.begin(), attr_values.end(), seed2);
    DataItem item2 = CreateUuidFromFields("", attr_names, attr_values);
    ASSERT_EQ(item2.dtype(), arolla::GetQType<ObjectId>());
    auto id2 = item2.value<ObjectId>();
    EXPECT_TRUE(id2.IsUuid());
    ASSERT_EQ(id2, id);
  }
}

TEST(UuidTest, CreateListUuidFromItemsAndFields) {
  auto list = DataSliceImpl::Create(
      arolla::CreateDenseArray<int>(std::vector<OptionalValue<int>>{5, 7}));
  DataItem x(5);
  DataItem y(7.0f);
  DataItem uuid_a =
      CreateListUuidFromItemsAndFields("", list, {"x", "y"}, {x, y});
  DataItem uuid_b =
      CreateListUuidFromItemsAndFields("", list, {"x", "y"}, {x, y});
  ASSERT_EQ(uuid_a.dtype(), arolla::GetQType<ObjectId>());
  EXPECT_TRUE(uuid_a.value<ObjectId>().IsUuid());
  EXPECT_TRUE(uuid_a.value<ObjectId>().IsList());
  EXPECT_EQ(uuid_a, uuid_b);
}

TEST(UuidTest, CreateListUuidFromItemsAndFieldsSeedIsUsed) {
  auto list = DataSliceImpl::Create(
      arolla::CreateDenseArray<int>(std::vector<OptionalValue<int>>{5, 7}));
  DataItem x(5);
  DataItem y(7.0f);
  DataItem uuid_a =
      CreateListUuidFromItemsAndFields("seed_a", list, {"x", "y"}, {x, y});
  DataItem uuid_b =
      CreateListUuidFromItemsAndFields("seed_b", list, {"x", "y"}, {x, y});
  EXPECT_NE(uuid_a, uuid_b);
}

TEST(UuidTest, CreateListUuidFromItemsAndFieldsOrderInList) {
  auto list_a = DataSliceImpl::Create(
      arolla::CreateDenseArray<int>(std::vector<OptionalValue<int>>{5, 7}));
  auto list_b = DataSliceImpl::Create(
      arolla::CreateDenseArray<int>(std::vector<OptionalValue<int>>{7, 5}));
  DataItem x(5);
  DataItem y(7.0f);
  DataItem uuid_a =
      CreateListUuidFromItemsAndFields("", list_a, {"x", "y"}, {x, y});
  DataItem uuid_b =
      CreateListUuidFromItemsAndFields("", list_b, {"x", "y"}, {x, y});
  EXPECT_NE(uuid_a, uuid_b);
}

TEST(UuidTest, CreateListUuidFromItemsAndFieldsAndFieldsNoAttrs) {
  auto list = DataSliceImpl::Create(
      arolla::CreateDenseArray<int>(std::vector<OptionalValue<int>>{5, 7}));
  DataItem uuid_a = CreateListUuidFromItemsAndFields("", list, {}, {});
  ASSERT_EQ(uuid_a.dtype(), arolla::GetQType<ObjectId>());
  EXPECT_TRUE(uuid_a.value<ObjectId>().IsUuid());
  EXPECT_TRUE(uuid_a.value<ObjectId>().IsList());
}

TEST(UuidTest, CreateListUuidFromItemsAndFieldsMixedTypes) {
  auto list_int = DataSliceImpl::Create(
      arolla::CreateDenseArray<int>(std::vector<OptionalValue<int>>{5, 7}));
  auto list_mixed = DataSliceImpl::Create(
      arolla::CreateDenseArray<int>(
          std::vector<OptionalValue<int>>{5, std::nullopt}),
      arolla::CreateDenseArray<float>(
          std::vector<OptionalValue<float>>{std::nullopt, 7.0f}));
  DataItem uuid_int = CreateListUuidFromItemsAndFields("", list_int, {}, {});
  DataItem uuid_mixed =
      CreateListUuidFromItemsAndFields("", list_mixed, {}, {});
  EXPECT_NE(uuid_int, uuid_mixed);
}

TEST(UuidTest, CreateListUuidFromItemsAndFieldsMixedInts) {
  auto list_int = DataSliceImpl::Create(
      arolla::CreateDenseArray<int>(std::vector<OptionalValue<int>>{5, 7}));
  auto list_mixed = DataSliceImpl::Create(
      arolla::CreateDenseArray<int>(
          std::vector<OptionalValue<int>>{5, std::nullopt}),
      arolla::CreateDenseArray<int64_t>(
          std::vector<OptionalValue<int64_t>>{std::nullopt, 7}));
  DataItem uuid_int = CreateListUuidFromItemsAndFields("", list_int, {}, {});
  DataItem uuid_mixed =
      CreateListUuidFromItemsAndFields("", list_mixed, {}, {});
  EXPECT_NE(uuid_int, uuid_mixed);
}

TEST(UuidTest, CreateDictUuidFromKeysValuesAndFields) {
  auto keys = DataSliceImpl::Create(
      arolla::CreateDenseArray<int>(std::vector<OptionalValue<int>>{5, 7}));
  auto values = DataSliceImpl::Create(
      arolla::CreateDenseArray<int>(std::vector<OptionalValue<int>>{10, 14}));
  DataItem x(5);
  DataItem y(7.0f);
  DataItem z(10);
  DataItem w(14.0f);
  DataItem uuid_a = CreateDictUuidFromKeysValuesAndFields("", keys, values,
                                                          {"x", "y"}, {x, y});
  DataItem uuid_b = CreateDictUuidFromKeysValuesAndFields("", keys, values,
                                                          {"x", "y"}, {x, y});
  ASSERT_EQ(uuid_a.dtype(), arolla::GetQType<ObjectId>());
  EXPECT_TRUE(uuid_a.value<ObjectId>().IsUuid());
  EXPECT_TRUE(uuid_a.value<ObjectId>().IsDict());
  EXPECT_EQ(uuid_a, uuid_b);
}

TEST(UuidTest, CreateDictUuidFromKeysValuesAndFieldsOrderIgnored) {
  auto keys_a = DataSliceImpl::Create(
      arolla::CreateDenseArray<int>(std::vector<OptionalValue<int>>{5, 7}));
  auto keys_b = DataSliceImpl::Create(
      arolla::CreateDenseArray<int>(std::vector<OptionalValue<int>>{7, 5}));
  auto values_a = DataSliceImpl::Create(
      arolla::CreateDenseArray<int>(std::vector<OptionalValue<int>>{10, 14}));
  auto values_b = DataSliceImpl::Create(
      arolla::CreateDenseArray<int>(std::vector<OptionalValue<int>>{14, 10}));
  DataItem x(1);
  DataItem y(2.0f);
  DataItem uuid_a = CreateDictUuidFromKeysValuesAndFields("", keys_a, values_a,
                                                          {"x", "y"}, {x, y});
  DataItem uuid_b = CreateDictUuidFromKeysValuesAndFields("", keys_b, values_b,
                                                          {"y", "x"}, {y, x});
  EXPECT_EQ(uuid_a, uuid_b);
}

TEST(UuidTest, CreateDictUuidFromKeysValuesAndFieldsDifferentMappings) {
  auto keys_a = DataSliceImpl::Create(
      arolla::CreateDenseArray<int>(std::vector<OptionalValue<int>>{5, 7}));
  auto keys_b = DataSliceImpl::Create(
      arolla::CreateDenseArray<int>(std::vector<OptionalValue<int>>{7, 5}));
  auto values_a = DataSliceImpl::Create(
      arolla::CreateDenseArray<int>(std::vector<OptionalValue<int>>{10, 14}));
  DataItem x(1);
  DataItem y(2.0f);
  DataItem uuid_a = CreateDictUuidFromKeysValuesAndFields("", keys_a, values_a,
                                                          {"x", "y"}, {x, y});
  DataItem uuid_b = CreateDictUuidFromKeysValuesAndFields("", keys_b, values_a,
                                                          {"x", "y"}, {x, y});
  EXPECT_NE(uuid_a, uuid_b);
}

TEST(UuidTest, CreateDictUuidFromKeysValuesAndFieldsDifferentAttrs) {
  auto keys = DataSliceImpl::Create(
      arolla::CreateDenseArray<int>(std::vector<OptionalValue<int>>{5, 7}));
  auto values = DataSliceImpl::Create(
      arolla::CreateDenseArray<int>(std::vector<OptionalValue<int>>{10, 14}));
  DataItem x(1);
  DataItem uuid_a =
      CreateDictUuidFromKeysValuesAndFields("", keys, values, {"x"}, {x});
  DataItem uuid_b =
      CreateDictUuidFromKeysValuesAndFields("", keys, values, {"y"}, {x});
  EXPECT_NE(uuid_a, uuid_b);
}

TEST(UuidTest, CreateDictUuidFromKeysValuesAndFieldsDifferentAttrValues) {
  auto keys = DataSliceImpl::Create(
      arolla::CreateDenseArray<int>(std::vector<OptionalValue<int>>{5, 7}));
  auto values = DataSliceImpl::Create(
      arolla::CreateDenseArray<int>(std::vector<OptionalValue<int>>{10, 14}));
  DataItem x(1);
  DataItem y(2.0f);
  DataItem uuid_a =
      CreateDictUuidFromKeysValuesAndFields("", keys, values, {"x"}, {x});
  DataItem uuid_b =
      CreateDictUuidFromKeysValuesAndFields("", keys, values, {"x"}, {y});
  EXPECT_NE(uuid_a, uuid_b);
}

TEST(UuidTest, CreateListUuidFromItemsAndFieldsEmptyList) {
  auto list = DataSliceImpl::CreateEmptyAndUnknownType(0);
  DataItem x(5);
  DataItem y(7.0f);
  DataItem uuid =
      CreateListUuidFromItemsAndFields("", list, {"x", "y"}, {x, y});
  DataItem uuid_list =
      CreateUuidFromFields("", {"x", "y"}, {x, y}, UuidType::kList);
  EXPECT_NE(uuid, uuid_list);
}

TEST(UuidTest, CreateDictUuidFromKeysValuesAndFieldsEmptyList) {
  auto list = DataSliceImpl::CreateEmptyAndUnknownType(0);
  DataItem x(5);
  DataItem y(7.0f);
  DataItem uuid =
      CreateDictUuidFromKeysValuesAndFields("", list, list, {"x", "y"}, {x, y});
  DataItem uuid_dict =
      CreateUuidFromFields("", {"x", "y"}, {x, y}, UuidType::kDict);
  EXPECT_NE(uuid, uuid_dict);
}

TEST(UuidTest, CreateSchemaUuidFromFields) {
  DataItem x(schema::kInt32);
  DataItem y(schema::kFloat32);
  DataItem z(AllocateExplicitSchema());
  DataItem uuid_1 = CreateSchemaUuidFromFields("", {"x", "y", "z"}, {x, y, z});
  DataItem uuid_2 =
      CreateSchemaUuidFromFields("seed", {"x", "y", "z"}, {x, y, z});
  DataItem uuid_3 = CreateSchemaUuidFromFields("", {"y", "x", "z"}, {y, x, z});
  DataItem uuid_4 =
      CreateSchemaUuidFromFields("seed", {"y", "x", "z"}, {y, x, z});
  EXPECT_THAT(uuid_1, IsEquivalentTo(uuid_3));
  EXPECT_THAT(uuid_2, IsEquivalentTo(uuid_4));
  EXPECT_THAT(uuid_1, Not(IsEquivalentTo(uuid_2)));
}

TEST(UuidTest, CreateUuidWithMainObject) {
  ASSERT_OK_AND_ASSIGN(DataItem empty,
                       CreateUuidWithMainObject(DataItem(), "x"));
  EXPECT_FALSE(empty.has_value());

  for (ObjectId main_id :
       {AllocateSingleObject(), Allocate(1024).ObjectByOffset(0),
        Allocate(1024).ObjectByOffset(345)}) {
    DataItem main_object(main_id);
    ASSERT_OK_AND_ASSIGN(DataItem x,
                         CreateUuidWithMainObject(main_object, "x"));
    ASSERT_OK_AND_ASSIGN(DataItem y,
                         CreateUuidWithMainObject(main_object, "y"));
    ASSERT_EQ(x.dtype(), arolla::GetQType<ObjectId>());
    auto x_id = x.value<ObjectId>();
    EXPECT_TRUE(x_id.IsUuid());
    EXPECT_EQ(x_id.Offset(), main_id.Offset());
    ASSERT_EQ(y.dtype(), arolla::GetQType<ObjectId>());
    auto y_id = y.value<ObjectId>();
    EXPECT_TRUE(y_id.IsUuid());
    EXPECT_EQ(y_id.Offset(), main_id.Offset());
    EXPECT_NE(x_id, y_id);

    EXPECT_NE(AllocationId(x_id), AllocationId(y_id));
    EXPECT_EQ(AllocationId(x_id).Capacity(), AllocationId(main_id).Capacity());
  }
  for (AllocationId main_alloc_id : {Allocate(1024), Allocate(9753)}) {
    auto main_id1 = main_alloc_id.ObjectByOffset(333);
    DataItem main_object1(main_id1);
    auto main_id2 = main_alloc_id.ObjectByOffset(57);
    DataItem main_object2(main_id2);
    ASSERT_OK_AND_ASSIGN(DataItem x,
                         CreateUuidWithMainObject(main_object1, "x"));
    ASSERT_OK_AND_ASSIGN(DataItem y,
                         CreateUuidWithMainObject(main_object2, "x"));
    ASSERT_EQ(x.dtype(), arolla::GetQType<ObjectId>());
    auto x_id = x.value<ObjectId>();
    EXPECT_TRUE(x_id.IsUuid());
    EXPECT_EQ(x_id.Offset(), main_id1.Offset());
    ASSERT_EQ(y.dtype(), arolla::GetQType<ObjectId>());
    auto y_id = y.value<ObjectId>();
    EXPECT_TRUE(y_id.IsUuid());
    EXPECT_EQ(y_id.Offset(), main_id2.Offset());
    EXPECT_NE(x_id, y_id);

    EXPECT_EQ(AllocationId(x_id), AllocationId(y_id));
    EXPECT_EQ(AllocationId(x_id).Capacity(), AllocationId(main_id1).Capacity());
  }
}

TEST(UuidTest, CreateUuidWithMainObject_ImplicitSchema) {
  ASSERT_OK_AND_ASSIGN(DataItem empty,
                       CreateUuidWithMainObject(DataItem(), "x"));
  EXPECT_FALSE(empty.has_value());

  auto item = DataItem(Allocate(1000).ObjectByOffset(100));
  ASSERT_OK_AND_ASSIGN(
      auto implicit_schema_item,
      CreateUuidWithMainObject<ObjectId::kUuidImplicitSchemaFlag>(
          item, "implicit_schema"));

  auto implicit_schema = implicit_schema_item.value<ObjectId>();
  EXPECT_TRUE(implicit_schema.IsUuid());
  EXPECT_TRUE(implicit_schema.IsSchema());
  EXPECT_TRUE(implicit_schema.IsImplicitSchema());
  EXPECT_EQ(implicit_schema.Offset(), item.value<ObjectId>().Offset());
  EXPECT_EQ(AllocationId(implicit_schema).Capacity(),
            AllocationId(item.value<ObjectId>()).Capacity());
  EXPECT_TRUE(AllocationId(implicit_schema).IsSchemasAlloc());
}

TEST(UuidTest, CreateUuidWithMainObjectDataSliceSingleAlloc) {
  for (int64_t size : {1, 3, 13, 1043}) {
    auto alloc = Allocate(size);
    auto main_obj = DataSliceImpl::CreateWithAllocIds(
        AllocationIdSet({alloc}),
        arolla::CreateDenseArray<ObjectId>(std::vector<OptionalValue<ObjectId>>{
            std::nullopt, alloc.ObjectByOffset(size - 1), std::nullopt,
            alloc.ObjectByOffset(size / 2), alloc.ObjectByOffset(size / 7),
            std::nullopt}));
    ASSERT_OK_AND_ASSIGN(auto x, CreateUuidWithMainObject(main_obj, "x"));
    ASSERT_OK_AND_ASSIGN(auto y, CreateUuidWithMainObject(main_obj, "y"));
    for (const auto& [uuid, salt] :
         std::vector{std::pair{&x, "x"}, std::pair{&y, "y"}}) {
      EXPECT_EQ(uuid->dtype(), arolla::GetQType<ObjectId>());
      EXPECT_EQ(uuid->size(), main_obj.size());
      std::vector<AllocationId> expected_allocs;
      for (int64_t i = 0; i < uuid->size(); ++i) {
        ASSERT_OK_AND_ASSIGN(auto uuid_item,
                             CreateUuidWithMainObject(main_obj[i], salt));
        EXPECT_EQ((*uuid)[i], uuid_item);
        if (uuid_item.has_value()) {
          expected_allocs.push_back(AllocationId(uuid_item.value<ObjectId>()));
        }
      }
      EXPECT_EQ(uuid->allocation_ids(), AllocationIdSet(expected_allocs));
    }
  }
}

TEST(UuidTest, CreateUuidWithMainObjectDataSlice) {
  for (int64_t size1 : {1, 3, 5, 19, 1043}) {
    for (int64_t size2 : {1, 3, 5, 19, 1043}) {
      auto alloc1 = Allocate(size1);
      auto alloc2 = Allocate(size2);
      auto main_obj = DataSliceImpl::CreateWithAllocIds(
          AllocationIdSet({alloc1, alloc2}),
          arolla::CreateDenseArray<ObjectId>(
              std::vector<OptionalValue<ObjectId>>{
                  std::nullopt, alloc1.ObjectByOffset(size1 - 1), std::nullopt,
                  alloc1.ObjectByOffset(size1 / 2),
                  alloc2.ObjectByOffset(size2 / 2), std::nullopt}));
      ASSERT_OK_AND_ASSIGN(auto x, CreateUuidWithMainObject(main_obj, "x"));
      ASSERT_OK_AND_ASSIGN(auto y, CreateUuidWithMainObject(main_obj, "y"));
      for (const auto& [uuid, salt] :
           std::vector{std::pair{&x, "x"}, std::pair{&y, "y"}}) {
        EXPECT_EQ(uuid->dtype(), arolla::GetQType<ObjectId>());
        EXPECT_EQ(uuid->size(), main_obj.size());
        std::vector<AllocationId> expected_allocs;
        for (int64_t i = 0; i < uuid->size(); ++i) {
          ASSERT_OK_AND_ASSIGN(auto uuid_item,
                               CreateUuidWithMainObject(main_obj[i], salt));
          EXPECT_EQ((*uuid)[i], uuid_item);
          if (uuid_item.has_value()) {
            expected_allocs.push_back(
                AllocationId(uuid_item.value<ObjectId>()));
          }
        }
        EXPECT_EQ(uuid->allocation_ids(), AllocationIdSet(expected_allocs));
      }
    }
  }
}

TEST(UuidTest, CreateUuidWithMainObjectDataSlice_ImplicitSchema) {
  auto alloc1 = Allocate(1043);
  auto alloc2 = Allocate(9043);
  auto main_obj = DataSliceImpl::CreateWithAllocIds(
      AllocationIdSet({alloc1, alloc2}),
      arolla::CreateDenseArray<ObjectId>(std::vector<OptionalValue<ObjectId>>{
          std::nullopt, alloc1.ObjectByOffset(5), std::nullopt,
          alloc1.ObjectByOffset(7), alloc2.ObjectByOffset(13), std::nullopt}));
  ASSERT_OK_AND_ASSIGN(
      auto schema_slice,
      CreateUuidWithMainObject<ObjectId::kUuidImplicitSchemaFlag>(main_obj,
                                                                  "x"));

  EXPECT_EQ(schema_slice.dtype(), arolla::GetQType<ObjectId>());
  EXPECT_EQ(schema_slice.allocation_ids().size(), 2);
  for (size_t i = 0; i < 2; ++i) {
    EXPECT_EQ(schema_slice.allocation_ids().ids()[i].Capacity(),
              main_obj.allocation_ids().ids()[i].Capacity());
    EXPECT_TRUE(schema_slice.allocation_ids().ids()[i].IsSchemasAlloc());
  }

  for (size_t i = 0; i < schema_slice.size(); ++i) {
    EXPECT_EQ(schema_slice[i].has_value(), main_obj[i].has_value());
    if (!schema_slice[i].has_value()) {
      continue;
    }
    auto schema_obj = schema_slice[i].value<ObjectId>();
    EXPECT_TRUE(schema_obj.IsUuid());
    EXPECT_TRUE(schema_obj.IsSchema());
    EXPECT_TRUE(schema_obj.IsImplicitSchema());
    EXPECT_EQ(schema_obj.Offset(), main_obj[i].value<ObjectId>().Offset());
  }
}

absl::flat_hash_set<ObjectId> GetUniqueObjectIds(const DataSliceImpl& ds) {
  CHECK_EQ(ds.dtype(), arolla::GetQType<ObjectId>());
  absl::flat_hash_set<ObjectId> unique_object_ids;
  ds.values<ObjectId>().ForEach(
      [&](int64_t id, bool present, ObjectId object_id) {
        unique_object_ids.insert(object_id);
      });
  return unique_object_ids;
}

TEST(UuidTest, CreateUuidsWithAllocationSize) {
  for (int64_t size = 1; size <= 257; ++size) {
    ASSERT_OK_AND_ASSIGN(DataSliceImpl ds,
                         CreateUuidsWithAllocationSize("foo", size));
    EXPECT_EQ(ds.size(), size);
    EXPECT_EQ(ds.dtype(), arolla::GetQType<ObjectId>());

    // Each object id is a uuid.
    ds.values<ObjectId>().ForEach(
        [&](int64_t id, bool present, ObjectId object_id) {
          EXPECT_TRUE(object_id.IsUuid());
        });
    // Each object id is distinct.
    EXPECT_EQ(GetUniqueObjectIds(ds).size(), ds.size());

    // The object ids depend on the seed.
    ASSERT_OK_AND_ASSIGN(auto ds_with_different_seed,
                         CreateUuidsWithAllocationSize("bar", size));
    EXPECT_THAT(ds, Not(ElementsAreArray(ds_with_different_seed)));

    // The object ids depend on the allocation size.
    ASSERT_OK_AND_ASSIGN(auto ds_with_different_size,
                         CreateUuidsWithAllocationSize("foo", size * 2));
    EXPECT_THAT(ds, Not(ElementsAreArray(ds_with_different_size)));

    // Using exactly the same seed and allocation size should give the same
    // object ids.
    ASSERT_OK_AND_ASSIGN(auto ds_with_same_seed_and_size,
                         CreateUuidsWithAllocationSize("foo", size));
    EXPECT_THAT(ds, ElementsAreArray(ds_with_same_seed_and_size));
  }
}

}  // namespace
}  // namespace koladata::internal

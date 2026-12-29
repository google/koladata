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
#include "koladata/internal/data_slice.h"

#include <cstddef>
#include <cstdint>
#include <optional>
#include <type_traits>
#include <utility>
#include <vector>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/status/status.h"
#include "absl/status/status_matchers.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "arolla/dense_array/dense_array.h"
#include "arolla/dense_array/qtype/types.h"
#include "arolla/memory/optional_value.h"
#include "arolla/qtype/qtype.h"
#include "arolla/qtype/qtype_traits.h"
#include "arolla/qtype/typed_ref.h"
#include "arolla/util/bytes.h"
#include "arolla/util/fingerprint.h"
#include "arolla/util/meta.h"
#include "arolla/util/text.h"
#include "koladata/internal/data_item.h"
#include "koladata/internal/dtype.h"
#include "koladata/internal/object_id.h"
#include "koladata/internal/slice_builder.h"
#include "koladata/internal/types.h"
#include "koladata/internal/types_buffer.h"

namespace koladata::internal {
struct DataSliceImplTestFriend {
  static const void* GetInternalPointer(const DataSliceImpl& ds) {
    return ds.internal_.get();
  }
};

namespace {

using ::absl_testing::StatusIs;
using ::arolla::Bytes;
using ::arolla::CreateDenseArray;
using ::arolla::CreateEmptyDenseArray;
using ::arolla::OptionalValue;
using ::testing::AllOf;
using ::testing::ElementsAre;
using ::testing::ElementsAreArray;
using ::testing::Eq;
using ::testing::Ge;
using ::testing::IsEmpty;
using ::testing::Lt;
using ::testing::MatchesRegex;
using ::testing::SizeIs;

struct TryCompileAssignment {
  template <typename T>
  auto operator()(T v) -> decltype(v[0] = DataItem()) {
    return v[0];
  }
};

// Test that `array[i] = value` doesn't compile (DataSlice is immutable).
static_assert(!std::is_invocable_v<TryCompileAssignment, DataSliceImpl>);

TEST(DataSliceImpl, EmptyArrayConstructionMustBeEmptyAndUnknown) {
  EXPECT_TRUE(DataSliceImpl::AllocateEmptyObjects(0).is_empty_and_unknown());
  EXPECT_TRUE(DataSliceImpl::ObjectsFromAllocation(Allocate(0), 0)
                  .is_empty_and_unknown());
  EXPECT_TRUE(
      DataSliceImpl::CreateEmptyAndUnknownType(0).is_empty_and_unknown());
  EXPECT_TRUE(
      DataSliceImpl::CreateEmptyAndUnknownType(77).is_empty_and_unknown());
  {
    SCOPED_TRACE("from empty single dense array");
    EXPECT_TRUE(DataSliceImpl::CreateObjectsDataSlice(
                    CreateEmptyDenseArray<ObjectId>(17), AllocationIdSet())
                    .is_empty_and_unknown());
    EXPECT_TRUE(DataSliceImpl::CreateWithAllocIds(
                    AllocationIdSet(), CreateEmptyDenseArray<ObjectId>(17))
                    .is_empty_and_unknown());
    EXPECT_TRUE(DataSliceImpl::Create(CreateEmptyDenseArray<DataItem>(17))
                    .is_empty_and_unknown());
    EXPECT_TRUE(DataSliceImpl::Create(CreateEmptyDenseArray<ObjectId>(17))
                    .is_empty_and_unknown());
    EXPECT_TRUE(DataSliceImpl::Create(CreateEmptyDenseArray<float>(17))
                    .is_empty_and_unknown());
  }
}

TEST(DataSliceImpl, AllocateEmptyObjects) {
  {
    DataSliceImpl ds = DataSliceImpl::AllocateEmptyObjects(0);
    EXPECT_EQ(ds.size(), 0);
    EXPECT_EQ(ds.dtype(), arolla::GetNothingQType());
    EXPECT_EQ(ds.allocation_ids().size(), 0);
    EXPECT_TRUE(ds.is_empty_and_unknown());
  }
  {
    constexpr int64_t kSize = 57;
    DataSliceImpl ds = DataSliceImpl::AllocateEmptyObjects(kSize);
    EXPECT_EQ(ds.size(), kSize);
    EXPECT_EQ(ds.dtype(), arolla::GetQType<ObjectId>());
    EXPECT_EQ(ds.allocation_ids().size(), 1);
    AllocationId alloc_id = ds.allocation_ids().ids()[0];
    EXPECT_EQ(ds.values<ObjectId>().size(), kSize);
    ds.values<ObjectId>().ForEach([&](int64_t id, bool present, ObjectId obj) {
      EXPECT_TRUE(present) << id;
      EXPECT_EQ(AllocationId(obj), alloc_id) << id;
      EXPECT_EQ(obj, alloc_id.ObjectByOffset(id)) << id;
    });
  }
}

TEST(DataSliceImpl, CreateObjectsDataSlice) {
  constexpr int64_t kSize = 3;
  AllocationId alloc_id0 = Allocate(kSize);
  AllocationId alloc_id1 = Allocate(kSize);
  DataSliceImpl ds = DataSliceImpl::CreateObjectsDataSlice(
      arolla::CreateFullDenseArray<ObjectId>({alloc_id0.ObjectByOffset(0),
                                              alloc_id1.ObjectByOffset(1),
                                              alloc_id0.ObjectByOffset(2)}),
      AllocationIdSet({alloc_id0, alloc_id1}));
  EXPECT_EQ(ds.size(), kSize);
  EXPECT_EQ(ds.dtype(), arolla::GetQType<ObjectId>());
  EXPECT_THAT(ds.allocation_ids(), ElementsAre(alloc_id0, alloc_id1));
  EXPECT_EQ(ds.values<ObjectId>().size(), kSize);
  EXPECT_THAT(ds.values<ObjectId>(), ElementsAre(alloc_id0.ObjectByOffset(0),
                                                 alloc_id1.ObjectByOffset(1),
                                                 alloc_id0.ObjectByOffset(2)));
}

TEST(DataSliceImpl, CreateWithPrunedAllocIds) {
  constexpr int64_t kSize = 3;
  AllocationId alloc_id0 = Allocate(kSize);
  AllocationId alloc_id1 = Allocate(kSize);
  ObjectId small_obj = AllocateSingleObject();
  {
    SCOPED_TRACE("single big allocation reuses alloc id");
    DataSliceImpl ds = DataSliceImpl::CreateWithPrunedAllocIds(
        AllocationIdSet(alloc_id0),
        CreateDenseArray<ObjectId>(
            {alloc_id0.ObjectByOffset(0), std::nullopt,
             alloc_id0.ObjectByOffset(2)}));
    EXPECT_EQ(ds.size(), kSize);
    EXPECT_EQ(ds.dtype(), arolla::GetQType<ObjectId>());
    EXPECT_THAT(ds.allocation_ids(), ElementsAre(alloc_id0));
    EXPECT_FALSE(ds.allocation_ids().contains_small_allocation_id());
    EXPECT_THAT(ds.values<ObjectId>(),
                ElementsAre(alloc_id0.ObjectByOffset(0), std::nullopt,
                            alloc_id0.ObjectByOffset(2)));
  }
  {
    SCOPED_TRACE("multiple big allocations prunes masked-out allocation");
    // `alloc_id1` is completely masked out, so it is pruned from
    // `ds.allocation_ids()`.
    DataSliceImpl ds = DataSliceImpl::CreateWithPrunedAllocIds(
        AllocationIdSet({alloc_id0, alloc_id1}),
        CreateDenseArray<ObjectId>(
            {alloc_id0.ObjectByOffset(0), std::nullopt,
             alloc_id0.ObjectByOffset(2)}));
    EXPECT_EQ(ds.size(), kSize);
    EXPECT_EQ(ds.dtype(), arolla::GetQType<ObjectId>());
    EXPECT_THAT(ds.allocation_ids(), ElementsAre(alloc_id0));
    EXPECT_FALSE(ds.allocation_ids().contains_small_allocation_id());
    EXPECT_THAT(ds.values<ObjectId>(),
                ElementsAre(alloc_id0.ObjectByOffset(0), std::nullopt,
                            alloc_id0.ObjectByOffset(2)));
  }
  {
    SCOPED_TRACE("small allocation masked out clears small allocation flag");
    DataSliceImpl ds = DataSliceImpl::CreateWithPrunedAllocIds(
        AllocationIdSet({alloc_id0, AllocationId(small_obj)}),
        CreateDenseArray<ObjectId>(
            {alloc_id0.ObjectByOffset(0), std::nullopt}));
    EXPECT_EQ(ds.size(), 2);
    EXPECT_EQ(ds.dtype(), arolla::GetQType<ObjectId>());
    EXPECT_THAT(ds.allocation_ids(), ElementsAre(alloc_id0));
    EXPECT_FALSE(ds.allocation_ids().contains_small_allocation_id());
    EXPECT_THAT(ds.values<ObjectId>(),
                ElementsAre(alloc_id0.ObjectByOffset(0), std::nullopt));
  }
  {
    SCOPED_TRACE("all missing prunes single big allocation");
    DataSliceImpl ds = DataSliceImpl::CreateWithPrunedAllocIds(
        AllocationIdSet(alloc_id0), CreateEmptyDenseArray<ObjectId>(kSize));
    EXPECT_EQ(ds.size(), kSize);
    EXPECT_TRUE(ds.is_empty_and_unknown());
    EXPECT_THAT(ds.allocation_ids(), IsEmpty());
    EXPECT_FALSE(ds.allocation_ids().contains_small_allocation_id());
  }
  {
    SCOPED_TRACE("empty array");
    DataSliceImpl ds = DataSliceImpl::CreateWithPrunedAllocIds(
        AllocationIdSet(alloc_id0), CreateEmptyDenseArray<ObjectId>(0));
    EXPECT_EQ(ds.size(), 0);
    EXPECT_TRUE(ds.is_empty_and_unknown());
    EXPECT_THAT(ds.allocation_ids(), IsEmpty());
    EXPECT_FALSE(ds.allocation_ids().contains_small_allocation_id());
  }
}

TEST(DataSliceImpl, Create) {
  constexpr int64_t kSize = 3;
  auto array = arolla::CreateFullDenseArray<int64_t>({57, 75, 19});
  DataSliceImpl ds = DataSliceImpl::Create(array);
  EXPECT_EQ(ds.size(), kSize);
  EXPECT_EQ(ds.dtype(), arolla::GetQType<int64_t>());
  EXPECT_FALSE(ds.is_empty_and_unknown());
  EXPECT_THAT(ds.allocation_ids(), IsEmpty());
  EXPECT_THAT(ds.values<int64_t>(), ElementsAre(57, 75, 19));
}

TEST(DataSliceImpl, CreateWithTypesBuffer) {
  constexpr int64_t kSize = 3;
  auto array =
      arolla::CreateDenseArray<int64_t>({std::nullopt, 75, std::nullopt});
  TypesBuffer types_buffer;
  types_buffer.InitAllUnset(3);
  types_buffer.id_to_typeidx[1] =
      types_buffer.get_or_add_typeidx(ScalarTypeId<int64_t>());
  types_buffer.id_to_typeidx[2] = TypesBuffer::kRemoved;
  DataSliceImpl ds = DataSliceImpl::CreateWithTypesBuffer(
      std::move(types_buffer), AllocationIdSet(), array);
  EXPECT_EQ(ds.size(), kSize);
  EXPECT_EQ(ds.dtype(), arolla::GetQType<int64_t>());
  EXPECT_FALSE(ds.is_empty_and_unknown());
  EXPECT_THAT(ds.allocation_ids(), IsEmpty());
  EXPECT_THAT(ds, ElementsAre(DataItem(), 75, DataItem()));
  EXPECT_EQ(ds.types_buffer().id_to_typeidx[0], TypesBuffer::kUnset);
  EXPECT_EQ(ds.types_buffer().id_to_typeidx[1], 0);
  EXPECT_EQ(ds.types_buffer().id_to_typeidx[2], TypesBuffer::kRemoved);
}

TEST(DataSliceImpl, CreateFromDataItemSpan) {
  {
    auto array = std::vector<DataItem>{};
    DataSliceImpl ds = DataSliceImpl::Create(array);
    EXPECT_EQ(ds.size(), 0);
    EXPECT_TRUE(ds.is_empty_and_unknown());
  }
  {
    auto array = std::vector<DataItem>{DataItem(), DataItem()};
    DataSliceImpl ds = DataSliceImpl::Create(array);
    EXPECT_EQ(ds.size(), 2);
    EXPECT_TRUE(ds.is_empty_and_unknown());
  }
  {
    ObjectId x = AllocateSingleObject();
    ObjectId y = Allocate(1024).ObjectByOffset(6);
    auto array = std::vector<DataItem>{DataItem(x), DataItem(y)};
    DataSliceImpl ds = DataSliceImpl::Create(array);
    EXPECT_EQ(ds.size(), 2);
    EXPECT_EQ(ds.dtype(), arolla::GetQType<ObjectId>());
    EXPECT_FALSE(ds.is_empty_and_unknown());
    EXPECT_THAT(ds.allocation_ids(), ElementsAre(AllocationId(y)));
    EXPECT_TRUE(ds.allocation_ids().contains_small_allocation_id());
    EXPECT_THAT(ds, ElementsAre(DataItem{x}, DataItem{y}));
  }
  {
    auto array =
        std::vector<DataItem>{DataItem{int64_t{57}}, DataItem{int64_t{75}}};
    DataSliceImpl ds = DataSliceImpl::Create(array);
    EXPECT_EQ(ds.size(), 2);
    EXPECT_EQ(ds.dtype(), arolla::GetQType<int64_t>());
    EXPECT_FALSE(ds.is_empty_and_unknown());
    EXPECT_THAT(ds.allocation_ids(), IsEmpty());
    EXPECT_THAT(ds, ElementsAre(DataItem{57}, DataItem{75}));
  }
  {
    auto array = std::vector<DataItem>{DataItem{57}, DataItem{75.0}};
    DataSliceImpl ds = DataSliceImpl::Create(array);
    EXPECT_EQ(ds.size(), 2);
    EXPECT_EQ(ds.dtype(), arolla::GetNothingQType());
    EXPECT_FALSE(ds.is_empty_and_unknown());
    EXPECT_THAT(ds.allocation_ids(), IsEmpty());
    EXPECT_THAT(ds, ElementsAre(DataItem{57}, DataItem{75.0}));
  }
}

TEST(DataSliceImpl, CreateFromDataItemDenseArray) {
  {
    auto array = CreateEmptyDenseArray<DataItem>(0);
    DataSliceImpl ds = DataSliceImpl::Create(array);
    EXPECT_EQ(ds.size(), 0);
    EXPECT_TRUE(ds.is_empty_and_unknown());
  }
  {
    auto array = CreateEmptyDenseArray<DataItem>(6);
    DataSliceImpl ds = DataSliceImpl::Create(array);
    EXPECT_EQ(ds.size(), 6);
    EXPECT_TRUE(ds.is_empty_and_unknown());
  }
  {
    ObjectId x = AllocateSingleObject();
    ObjectId y = Allocate(1024).ObjectByOffset(6);
    auto array =
        CreateDenseArray<DataItem>({DataItem(x), std::nullopt, DataItem(y)});
    DataSliceImpl ds = DataSliceImpl::Create(array);
    EXPECT_EQ(ds.size(), 3);
    EXPECT_EQ(ds.dtype(), arolla::GetQType<ObjectId>());
    EXPECT_FALSE(ds.is_empty_and_unknown());
    EXPECT_THAT(ds.allocation_ids(), ElementsAre(AllocationId(y)));
    EXPECT_TRUE(ds.allocation_ids().contains_small_allocation_id());
    EXPECT_THAT(ds, ElementsAre(DataItem{x}, std::nullopt, DataItem{y}));
  }
  {
    auto array = CreateDenseArray<DataItem>(
        {DataItem{int64_t{57}}, std::nullopt, DataItem{int64_t{75}}});
    DataSliceImpl ds = DataSliceImpl::Create(array);
    EXPECT_EQ(ds.size(), 3);
    EXPECT_EQ(ds.dtype(), arolla::GetQType<int64_t>());
    EXPECT_TRUE(ds.is_single_dtype());
    EXPECT_THAT(ds.allocation_ids(), IsEmpty());
    EXPECT_THAT(ds, ElementsAre(DataItem{57}, std::nullopt, DataItem{75}));
  }
  {
    auto array = CreateDenseArray<DataItem>(
        {DataItem{57}, std::nullopt, DataItem{75.0}});
    DataSliceImpl ds = DataSliceImpl::Create(array);
    EXPECT_EQ(ds.size(), 3);
    EXPECT_EQ(ds.dtype(), arolla::GetNothingQType());
    EXPECT_TRUE(ds.is_mixed_dtype());
    EXPECT_THAT(ds.allocation_ids(), IsEmpty());
    EXPECT_THAT(ds, ElementsAre(DataItem{57}, std::nullopt, DataItem{75.0}));
  }
}

TEST(DataSliceImpl, CreateFromDataItemAndSize) {
  {
    auto item = DataItem(42);
    auto ds = DataSliceImpl::Create(5, item);
    EXPECT_EQ(ds.size(), 5);
    EXPECT_EQ(ds.dtype(), arolla::GetQType<int>());
    EXPECT_FALSE(ds.is_empty_and_unknown());
    EXPECT_FALSE(ds.is_mixed_dtype());
    EXPECT_THAT(ds.allocation_ids(), IsEmpty());
    EXPECT_THAT(ds, ElementsAre(DataItem{42}, DataItem{42}, DataItem{42},
                                DataItem{42}, DataItem{42}));
  }
}

TEST(DataSliceImpl, ElementsAre) {
  auto array = arolla::CreateFullDenseArray<int64_t>({57, 75, 19});
  DataSliceImpl ds = DataSliceImpl::Create(array);
  EXPECT_THAT(ds, ElementsAre(int64_t{57}, int64_t{75}, int64_t{19}));
  EXPECT_THAT(ds, ElementsAre(int64_t{57}, int{75}, int64_t{19}));
  EXPECT_THAT(ds,
              ::testing::Not(ElementsAre(int64_t{57}, float{75}, int64_t{19})));
}

TEST(DataSliceImpl, AsDataItemDenseArray) {
  {
    // Empty
    DataSliceImpl ds = DataSliceImpl::CreateEmptyAndUnknownType(6);
    auto expected = CreateEmptyDenseArray<DataItem>(6);
    EXPECT_THAT(ds.AsDataItemDenseArray(), ElementsAreArray(expected));
    EXPECT_EQ(ds.present(3), false);
    EXPECT_EQ(ds.present(4), false);
  }
  {
    // Single dtype
    auto array =
        CreateDenseArray<int>({1, 1, std::nullopt, std::nullopt, 12, 12});
    DataSliceImpl ds = DataSliceImpl::Create(array);
    EXPECT_THAT(ds.AsDataItemDenseArray(),
                ElementsAre(DataItem{1}, DataItem{1}, std::nullopt,
                            std::nullopt, DataItem{12}, DataItem{12}));
    EXPECT_EQ(ds.present(3), false);
    EXPECT_EQ(ds.present(4), true);
  }
  {
    // Mixed dtypes
    auto int_array = CreateDenseArray<int>(
        {1, 1, std::nullopt, std::nullopt, std::nullopt, 12});
    auto float_array = CreateDenseArray<float>(
        {std::nullopt, std::nullopt, 12.1f, 12.1f, std::nullopt, std::nullopt});
    DataSliceImpl ds = DataSliceImpl::Create(int_array, float_array);
    EXPECT_THAT(ds.AsDataItemDenseArray(),
                ElementsAre(DataItem{1}, DataItem{1}, DataItem{12.1f},
                            DataItem{12.1f}, std::nullopt, DataItem{12}));
    EXPECT_EQ(ds.present(3), true);
    EXPECT_EQ(ds.present(4), false);
  }
  {
    // Mixed dtypes with ObjectIds
    auto obj_id_1 = Allocate(2000).ObjectByOffset(1909);
    auto alloc_id_1 = AllocationId(obj_id_1);
    auto obj_id_2 = AllocateSingleObject();  // small allocation
    auto alloc_id_2 = AllocationId(obj_id_2);
    auto objects = CreateDenseArray<ObjectId>({std::nullopt, std::nullopt,
                                               obj_id_1, obj_id_1, obj_id_2,
                                               std::nullopt, std::nullopt});
    auto values_int = CreateDenseArray<int>(
        {1, 1, std::nullopt, std::nullopt, std::nullopt, std::nullopt, 12});
    DataSliceImpl ds = DataSliceImpl::CreateWithAllocIds(
        AllocationIdSet({alloc_id_1, alloc_id_2}), objects, values_int);
    EXPECT_THAT(ds.AsDataItemDenseArray(),
                ElementsAre(DataItem{1}, DataItem{1}, DataItem{obj_id_1},
                            DataItem{obj_id_1}, DataItem{obj_id_2},
                            std::nullopt, DataItem{12}));
    EXPECT_EQ(ds.present(3), true);
    EXPECT_EQ(ds.present(4), true);
  }
}

TEST(DataSliceImpl, CreateObjects) {
  ObjectId obj1 = AllocateSingleObject();
  AllocationId alloc1 = Allocate(25);
  AllocationId alloc2 = Allocate(25);
  auto array = arolla::CreateFullDenseArray<ObjectId>(
      {obj1, alloc1.ObjectByOffset(2), alloc2.ObjectByOffset(3),
       alloc1.ObjectByOffset(1)});
  DataSliceImpl ds = DataSliceImpl::Create(array);
  EXPECT_EQ(ds.size(), 4);
  EXPECT_EQ(ds.dtype(), arolla::GetQType<ObjectId>());
  EXPECT_TRUE(ds.allocation_ids().contains_small_allocation_id());
  EXPECT_THAT(ds.allocation_ids().ids(), ElementsAre(alloc1, alloc2));
}

TEST(DataSliceImpl, CreatePolymorfic) {
  constexpr int64_t kSize = 3;
  arolla::meta::foreach_type<supported_primitives_list>([&](auto meta_type) {
    using T = typename decltype(meta_type)::type;
    auto array = arolla::CreateConstDenseArray<T>(kSize, T());
    ASSERT_OK_AND_ASSIGN(
        DataSliceImpl ds,
        DataSliceImpl::Create(arolla::TypedRef::FromValue(array)));
    EXPECT_EQ(ds.size(), kSize);
    EXPECT_EQ(ds.dtype(), arolla::GetQType<T>());
    EXPECT_THAT(ds.allocation_ids(), IsEmpty());
    EXPECT_THAT(ds.values<T>(), ElementsAre(T(), T(), T()));
  });

  auto array = arolla::CreateConstDenseArray<uint64_t>(kSize, 0);
  EXPECT_THAT(
      DataSliceImpl::Create(arolla::TypedRef::FromValue(array)).status(),
      ::absl_testing::StatusIs(absl::StatusCode::kInvalidArgument,
                               ::testing::HasSubstr("element type: UINT64")));

  EXPECT_THAT(
      DataSliceImpl::Create(arolla::TypedRef::FromValue(ObjectId())).status(),
      ::absl_testing::StatusIs(
          absl::StatusCode::kInvalidArgument,
          ::testing::HasSubstr("unsupported type: OBJECT_ID")));
}

TEST(DataSliceImpl, IntersectingIdsCheck) {
  auto values_1 = CreateDenseArray<int>({1, std::nullopt, std::nullopt});
  auto values_2 = CreateDenseArray<float>({std::nullopt, 2., std::nullopt});
  auto values_3 = CreateDenseArray<int64_t>({std::nullopt, std::nullopt, 3});
  EXPECT_TRUE(
      data_slice_impl::VerifyNonIntersectingIds(values_1, values_2, values_3));

  values_3 = CreateDenseArray<int64_t>({1, std::nullopt, std::nullopt});
  EXPECT_FALSE(
      data_slice_impl::VerifyNonIntersectingIds(values_1, values_2, values_3));

  // Sliced arrays whose unused trailing bitmap bits overlap are still disjoint.
  auto sliced_1 = CreateDenseArray<int>({1, std::nullopt, 99}).Slice(0, 2);
  auto sliced_2 = CreateDenseArray<float>({std::nullopt, 2., 88.}).Slice(0, 2);
  EXPECT_TRUE(data_slice_impl::VerifyNonIntersectingIds(sliced_1, sliced_2));
}


TEST(DataSliceImpl, CreateEmptyAndUnknownType) {
  constexpr size_t kSize = 57;
  DataSliceImpl ds = DataSliceImpl::CreateEmptyAndUnknownType(kSize);
  EXPECT_EQ(ds.size(), kSize);
  EXPECT_EQ(ds.dtype(), arolla::GetNothingQType());
  EXPECT_TRUE(ds.is_empty_and_unknown());
  EXPECT_EQ(ds.present(43), false);
}

TEST(DataSliceImpl, CreateEmptyAndUnknownTypeWithTypesBuffer) {
  constexpr size_t kSize = 57;
  TypesBuffer tb;
  tb.InitAllUnset(kSize);
  {
    DataSliceImpl ds = DataSliceImpl::CreateEmptyAndUnknownType(tb);
    EXPECT_EQ(ds.size(), kSize);
    EXPECT_EQ(ds.dtype(), arolla::GetNothingQType());
    EXPECT_TRUE(ds.is_empty_and_unknown());
    EXPECT_EQ(ds.types_buffer().size(), kSize);
    EXPECT_THAT(
        ds.types_buffer().id_to_typeidx,
        ElementsAreArray(std::vector<uint8_t>(kSize, TypesBuffer::kUnset)));
  }
  tb.id_to_typeidx[43] = TypesBuffer::kRemoved;
  {
    DataSliceImpl ds = DataSliceImpl::CreateEmptyAndUnknownType(tb);
    EXPECT_EQ(ds.size(), kSize);
    EXPECT_EQ(ds.dtype(), arolla::GetNothingQType());
    EXPECT_TRUE(ds.is_empty_and_unknown());
    EXPECT_EQ(ds.types_buffer().size(), kSize);
    auto expected = std::vector<uint8_t>(kSize, TypesBuffer::kUnset);
    expected[43] = TypesBuffer::kRemoved;
    EXPECT_THAT(ds.types_buffer().id_to_typeidx, ElementsAreArray(expected));
  }
}

TEST(DataSliceImpl, CreateMixed) {
  constexpr int64_t kSize = 3;
  auto array_f = arolla::CreateDenseArray<float>(
      std::vector<OptionalValue<float>>{7.0f, std::nullopt, std::nullopt});
  auto array_int = arolla::CreateDenseArray<int>(
      std::vector<OptionalValue<int>>{std::nullopt, 5, std::nullopt});
  auto array_bytes =
      arolla::CreateDenseArray<Bytes>(std::vector<OptionalValue<Bytes>>{
          std::nullopt, std::nullopt, Bytes("57")});
  DataSliceImpl ds = DataSliceImpl::Create(array_f, array_int, array_bytes);
  EXPECT_EQ(ds.size(), kSize);
  EXPECT_EQ(ds.dtype(), arolla::GetNothingQType());
  EXPECT_THAT(ds.allocation_ids(), IsEmpty());

  ds.VisitValues([&](const auto& array) {
    using T = typename std::decay_t<decltype(array)>::base_type;
    if constexpr (std::is_same_v<T, float>) {
      ASSERT_THAT(array, ElementsAreArray(array_f));
    } else if constexpr (std::is_same_v<T, int>) {
      ASSERT_THAT(array, ElementsAreArray(array_int));
    } else if constexpr (std::is_same_v<T, Bytes>) {
      ASSERT_THAT(array, ElementsAreArray(array_bytes));
    } else {
      ASSERT_THAT(array, IsEmpty());
    }
  });

  EXPECT_EQ(ds[0], DataItem(7.0f));
  EXPECT_EQ(ds[1], DataItem(5));
  EXPECT_EQ(ds[2], DataItem(Bytes("57")));
  EXPECT_THAT(ds, ElementsAre(7.0f, 5, Bytes("57")));
  EXPECT_EQ(ds.present(0), true);
  EXPECT_EQ(ds.present(1), true);
  EXPECT_EQ(ds.present(2), true);
}

TEST(DataSliceImpl, CreateMixedWithEmptyArrays) {
  constexpr int64_t kSize = 3;
  auto array_f = arolla::CreateDenseArray<float>(
      std::vector<OptionalValue<float>>{7.0f, std::nullopt, std::nullopt});
  auto array_int = CreateEmptyDenseArray<int>(3);
  auto array_bytes = CreateEmptyDenseArray<Bytes>(3);
  for (DataSliceImpl ds : {
           DataSliceImpl::Create(array_f, array_int, array_bytes),
           DataSliceImpl::Create(array_int, array_f, array_bytes),
           DataSliceImpl::Create(array_int, array_bytes, array_f),
       }) {
    EXPECT_EQ(ds.size(), kSize);
    EXPECT_EQ(ds.dtype(), arolla::GetQType<float>());
    EXPECT_THAT(ds.allocation_ids(), IsEmpty());
    EXPECT_THAT(ds.values<float>(),
                ElementsAre(7.0f, std::nullopt, std::nullopt));
  }
}

TEST(DataSliceImpl, CreateMixedAllEmptyArrays) {
  constexpr int64_t kSize = 3;
  auto array_f = CreateEmptyDenseArray<float>(3);
  auto array_int = CreateEmptyDenseArray<int>(3);
  auto array_bytes = CreateEmptyDenseArray<Bytes>(3);
  DataSliceImpl ds = DataSliceImpl::Create(array_f, array_int, array_bytes);
  EXPECT_EQ(ds.size(), kSize);
  EXPECT_EQ(ds.dtype(), arolla::GetNothingQType());
  EXPECT_TRUE(ds.is_empty_and_unknown());
  EXPECT_THAT(ds.allocation_ids(), IsEmpty());
  EXPECT_THAT(ds, ElementsAre(std::nullopt, std::nullopt, std::nullopt));
  EXPECT_EQ(ds.present(0), false);
  EXPECT_EQ(ds.present(1), false);
  EXPECT_EQ(ds.present(2), false);
}

TEST(DataSliceImpl, PresentCount) {
  EXPECT_EQ(DataSliceImpl().present_count(), 0);
  EXPECT_EQ(
      DataSliceImpl::Create(
          arolla::CreateDenseArray<int>({std::nullopt, std::nullopt}))
      .present_count(), 0);
  EXPECT_EQ(
      DataSliceImpl::Create(
          arolla::CreateDenseArray<int>(
              {std::nullopt, std::nullopt, 12, 42, std::nullopt}))
      .present_count(), 2);
  EXPECT_EQ(
      DataSliceImpl::Create(
          arolla::CreateDenseArray<int>({std::nullopt, std::nullopt}),
          arolla::CreateDenseArray<float>({std::nullopt, std::nullopt}))
      .present_count(), 0);
  EXPECT_EQ(
      DataSliceImpl::Create(
          arolla::CreateDenseArray<int>({std::nullopt, 42}),
          arolla::CreateDenseArray<float>({std::nullopt, std::nullopt}))
      .present_count(), 1);
  EXPECT_EQ(
      DataSliceImpl::Create(
          arolla::CreateDenseArray<int>({std::nullopt, 12}),
          arolla::CreateDenseArray<float>({3.14, std::nullopt}))
      .present_count(), 2);
  EXPECT_EQ(DataSliceImpl::AllocateEmptyObjects(12).present_count(), 12);
}

TEST(DataSliceImpl, ContainsAnyPrimitives) {
  EXPECT_TRUE(DataSliceImpl::Create(arolla::CreateDenseArray<int>({42}))
              .ContainsAnyPrimitives());
  EXPECT_FALSE(
      DataSliceImpl::Create(arolla::CreateDenseArray<int>({std::nullopt}))
      .ContainsAnyPrimitives());
  EXPECT_TRUE(DataSliceImpl::Create(
                  arolla::CreateDenseArray<int>({42, std::nullopt}),
                  arolla::CreateDenseArray<ObjectId>({std::nullopt,
                                                      AllocateSingleObject()}))
              .ContainsAnyPrimitives());
  EXPECT_FALSE(DataSliceImpl().ContainsAnyPrimitives());
  EXPECT_FALSE(
      DataSliceImpl::Create(arolla::CreateDenseArray<ObjectId>({std::nullopt}))
      .ContainsAnyPrimitives());
  EXPECT_FALSE(DataSliceImpl::Create(arolla::CreateDenseArray<ObjectId>({
                                         std::nullopt,
                                         AllocateSingleObject(),
                                         AllocateSingleList(),
                                     }))
               .ContainsAnyPrimitives());
}

TEST(DataSliceImpl, ContainsOnlyLists) {
  EXPECT_TRUE(DataSliceImpl().ContainsOnlyLists());
  EXPECT_TRUE(
      DataSliceImpl::Create(arolla::CreateDenseArray<ObjectId>({std::nullopt}))
          .ContainsOnlyLists());
  EXPECT_TRUE(DataSliceImpl::Create(arolla::CreateDenseArray<ObjectId>({
                                        std::nullopt,
                                        AllocateSingleList(),
                                        AllocateSingleList(),
                                    }))
                  .ContainsOnlyLists());
  EXPECT_FALSE(DataSliceImpl::Create(arolla::CreateDenseArray<ObjectId>({
                                         std::nullopt,
                                         AllocateSingleList(),
                                         AllocateSingleObject(),
                                     }))
                   .ContainsOnlyLists());
  EXPECT_FALSE(DataSliceImpl::Create(arolla::CreateDenseArray<int>({42}))
                   .ContainsOnlyLists());
  EXPECT_TRUE(
      DataSliceImpl::Create(arolla::CreateDenseArray<int>({std::nullopt}))
          .ContainsOnlyLists());
  EXPECT_TRUE(DataSliceImpl::Create(
                  arolla::CreateDenseArray<int>({std::nullopt}),
                  arolla::CreateDenseArray<ObjectId>({AllocateSingleList()}))
                  .ContainsOnlyLists());
}

TEST(DataSliceImpl, ContainsOnlyListsBigAlloc) {
  AllocationId lists_alloc = AllocateLists(kSmallAllocMaxCapacity + 10);
  EXPECT_TRUE(DataSliceImpl::Create(arolla::CreateDenseArray<ObjectId>({
                                        std::nullopt,
                                        lists_alloc.ObjectByOffset(0),
                                        lists_alloc.ObjectByOffset(1),
                                        lists_alloc.ObjectByOffset(2),
                                        lists_alloc.ObjectByOffset(7),
                                    }))
                  .ContainsOnlyLists());

  AllocationId other_alloc = Allocate(kSmallAllocMaxCapacity + 10);
  EXPECT_FALSE(DataSliceImpl::Create(arolla::CreateDenseArray<ObjectId>({
                                         std::nullopt,
                                         lists_alloc.ObjectByOffset(0),
                                         lists_alloc.ObjectByOffset(1),
                                         lists_alloc.ObjectByOffset(2),
                                         other_alloc.ObjectByOffset(7),
                                         other_alloc.ObjectByOffset(1),
                                         other_alloc.ObjectByOffset(0),
                                         other_alloc.ObjectByOffset(9),
                                     }))
               .ContainsOnlyLists());
}

TEST(DataSliceImpl, ContainsOnlyDicts) {
  EXPECT_TRUE(DataSliceImpl().ContainsOnlyDicts());
  EXPECT_TRUE(
      DataSliceImpl::Create(arolla::CreateDenseArray<ObjectId>({std::nullopt}))
          .ContainsOnlyDicts());
  EXPECT_TRUE(DataSliceImpl::Create(arolla::CreateDenseArray<ObjectId>({
                                        std::nullopt,
                                        AllocateSingleDict(),
                                        AllocateSingleDict(),
                                    }))
                  .ContainsOnlyDicts());
  EXPECT_FALSE(DataSliceImpl::Create(arolla::CreateDenseArray<ObjectId>({
                                         std::nullopt,
                                         AllocateSingleDict(),
                                         AllocateSingleObject(),
                                     }))
                   .ContainsOnlyDicts());
  EXPECT_FALSE(DataSliceImpl::Create(arolla::CreateDenseArray<int>({42}))
                   .ContainsOnlyDicts());
  EXPECT_TRUE(
      DataSliceImpl::Create(arolla::CreateDenseArray<int>({std::nullopt}))
          .ContainsOnlyDicts());
  EXPECT_TRUE(DataSliceImpl::Create(
                  arolla::CreateDenseArray<int>({std::nullopt}),
                  arolla::CreateDenseArray<ObjectId>({AllocateSingleDict()}))
                  .ContainsOnlyDicts());
}

TEST(DataSliceImpl, ContainsOnlyDictsBigAlloc) {
  AllocationId dicts_alloc = AllocateDicts(kSmallAllocMaxCapacity + 10);
  EXPECT_TRUE(DataSliceImpl::Create(arolla::CreateDenseArray<ObjectId>({
                                        std::nullopt,
                                        dicts_alloc.ObjectByOffset(0),
                                        dicts_alloc.ObjectByOffset(1),
                                        dicts_alloc.ObjectByOffset(2),
                                        dicts_alloc.ObjectByOffset(7),
                                    }))
                  .ContainsOnlyDicts());

  AllocationId other_alloc = Allocate(kSmallAllocMaxCapacity + 10);
  EXPECT_FALSE(DataSliceImpl::Create(arolla::CreateDenseArray<ObjectId>({
                                         std::nullopt,
                                         dicts_alloc.ObjectByOffset(0),
                                         dicts_alloc.ObjectByOffset(1),
                                         dicts_alloc.ObjectByOffset(2),
                                         other_alloc.ObjectByOffset(7),
                                         other_alloc.ObjectByOffset(1),
                                         other_alloc.ObjectByOffset(0),
                                         other_alloc.ObjectByOffset(9),
                                     }))
               .ContainsOnlyDicts());
}

TEST(DataSliceImpl, ContainsOnlyEntities) {
  EXPECT_TRUE(DataSliceImpl().ContainsOnlyEntities());
  EXPECT_TRUE(
      DataSliceImpl::Create(arolla::CreateDenseArray<ObjectId>({std::nullopt}))
          .ContainsOnlyEntities());
  EXPECT_TRUE(DataSliceImpl::Create(arolla::CreateDenseArray<ObjectId>({
                                        std::nullopt,
                                        AllocateSingleObject(),
                                        AllocateSingleObject(),
                                    }))
                  .ContainsOnlyEntities());
  EXPECT_FALSE(DataSliceImpl::Create(arolla::CreateDenseArray<ObjectId>({
                                         std::nullopt,
                                         AllocateSingleDict(),
                                         AllocateSingleObject(),
                                     }))
                   .ContainsOnlyEntities());
  EXPECT_FALSE(DataSliceImpl::Create(arolla::CreateDenseArray<int>({42}))
                   .ContainsOnlyEntities());
  EXPECT_TRUE(
      DataSliceImpl::Create(arolla::CreateDenseArray<int>({std::nullopt}))
          .ContainsOnlyEntities());
  EXPECT_TRUE(DataSliceImpl::Create(
                  arolla::CreateDenseArray<int>({std::nullopt}),
                  arolla::CreateDenseArray<ObjectId>({AllocateSingleObject()}))
                  .ContainsOnlyEntities());
}

TEST(DataSliceImpl, ContainsOnlyEntitiesBigAlloc) {
  AllocationId entities_alloc = Allocate(kSmallAllocMaxCapacity + 10);
  EXPECT_TRUE(DataSliceImpl::Create(arolla::CreateDenseArray<ObjectId>({
                                        std::nullopt,
                                        entities_alloc.ObjectByOffset(0),
                                        entities_alloc.ObjectByOffset(1),
                                        entities_alloc.ObjectByOffset(2),
                                        entities_alloc.ObjectByOffset(7),
                                    }))
                  .ContainsOnlyEntities());

  AllocationId dicts_alloc = AllocateDicts(kSmallAllocMaxCapacity + 10);
  EXPECT_FALSE(DataSliceImpl::Create(arolla::CreateDenseArray<ObjectId>({
                                         std::nullopt,
                                         entities_alloc.ObjectByOffset(0),
                                         entities_alloc.ObjectByOffset(1),
                                         entities_alloc.ObjectByOffset(2),
                                         dicts_alloc.ObjectByOffset(7),
                                         dicts_alloc.ObjectByOffset(1),
                                         dicts_alloc.ObjectByOffset(0),
                                         dicts_alloc.ObjectByOffset(9),
                                     }))
                   .ContainsOnlyEntities());
}

TEST(DataSliceImpl, IsEquivalentTo) {
  auto empty = DataSliceImpl();
  auto empty_and_unknown = DataSliceImpl::CreateEmptyAndUnknownType(2);
  auto empty_and_unknown_size_3 = DataSliceImpl::CreateEmptyAndUnknownType(3);
  auto int0 = DataSliceImpl::Create(arolla::CreateDenseArray<int>({0, 0}));
  auto int64_t0 =
      DataSliceImpl::Create(arolla::CreateDenseArray<int64_t>({0, 0}));
  auto float0 = DataSliceImpl::Create(arolla::CreateDenseArray<float>({0, 0}));
  auto int_1_null =
      DataSliceImpl::Create(arolla::CreateDenseArray<int>({1, std::nullopt}));
  auto int0_and_empty_float = DataSliceImpl::Create(
      arolla::CreateDenseArray<int>({0, 0}),
      arolla::CreateDenseArray<float>({std::nullopt, std::nullopt}));
  auto empty_int_and_float0 = DataSliceImpl::Create(
      arolla::CreateDenseArray<int>({std::nullopt, std::nullopt}),
      arolla::CreateDenseArray<float>({0, 0}));
  auto mix1_int_float =
      DataSliceImpl::Create(arolla::CreateDenseArray<int>({0, std::nullopt}),
                            arolla::CreateDenseArray<float>({std::nullopt, 0}));
  auto mix2_int_float =
      DataSliceImpl::Create(arolla::CreateDenseArray<float>({std::nullopt, 0}),
                            arolla::CreateDenseArray<int>({0, std::nullopt}));
  auto mix_float_int =
      DataSliceImpl::Create(arolla::CreateDenseArray<float>({0, std::nullopt}),
                            arolla::CreateDenseArray<int>({std::nullopt, 0}));

  EXPECT_TRUE(empty.IsEquivalentTo(empty));
  EXPECT_FALSE(empty.IsEquivalentTo(int0));
  EXPECT_FALSE(int0.IsEquivalentTo(float0));
  EXPECT_FALSE(int0.IsEquivalentTo(int64_t0));
  EXPECT_TRUE(float0.IsEquivalentTo(float0));
  EXPECT_FALSE(int0.IsEquivalentTo(int_1_null));
  EXPECT_TRUE(int0_and_empty_float.IsEquivalentTo(int0));
  EXPECT_TRUE(int0.IsEquivalentTo(int0_and_empty_float));
  EXPECT_FALSE(int0.IsEquivalentTo(empty_int_and_float0));
  EXPECT_TRUE(float0.IsEquivalentTo(empty_int_and_float0));
  EXPECT_FALSE(int0_and_empty_float.IsEquivalentTo(mix1_int_float));
  EXPECT_TRUE(mix2_int_float.IsEquivalentTo(mix1_int_float));
  EXPECT_FALSE(mix2_int_float.IsEquivalentTo(mix_float_int));
  EXPECT_TRUE(mix_float_int.IsEquivalentTo(mix_float_int));
  EXPECT_TRUE(empty_and_unknown.IsEquivalentTo(empty_and_unknown));
  EXPECT_FALSE(empty_and_unknown.IsEquivalentTo(empty_and_unknown_size_3));
  EXPECT_FALSE(empty_and_unknown.IsEquivalentTo(mix_float_int));
}

TEST(DataSliceImpl, Constructors) {
  {
    // Empty DataSliceImpl.
    DataSliceImpl ds;
    DataSliceImpl ds_copy(ds);
    EXPECT_EQ(ds_copy.size(), ds.size());
    EXPECT_EQ(ds_copy.dtype(), ds.dtype());
    EXPECT_THAT(ds_copy.allocation_ids().ids(),
                ElementsAreArray(ds.allocation_ids().ids()));

    DataSliceImpl ds_move(std::move(ds));
    EXPECT_EQ(ds_move.size(), ds_copy.size());
    EXPECT_EQ(ds_move.dtype(), ds_copy.dtype());
    EXPECT_THAT(ds_move.allocation_ids().ids(),
                ElementsAreArray(ds_copy.allocation_ids().ids()));
  }
  {
    // Objects DataSlice
    auto ds = DataSliceImpl::AllocateEmptyObjects(3);
    DataSliceImpl ds_copy(ds);
    EXPECT_EQ(ds_copy.size(), ds.size());
    EXPECT_EQ(ds_copy.dtype(), ds.dtype());
    EXPECT_THAT(ds_copy.values<ObjectId>(),
                ElementsAreArray(ds.values<ObjectId>()));
    EXPECT_THAT(ds_copy.allocation_ids().ids(),
                ElementsAreArray(ds.allocation_ids().ids()));

    DataSliceImpl ds_move(std::move(ds));
    EXPECT_EQ(ds_move.size(), ds_copy.size());
    EXPECT_EQ(ds_move.dtype(), ds_copy.dtype());
    EXPECT_THAT(ds_move.values<ObjectId>(),
                ElementsAreArray(ds_copy.values<ObjectId>()));
    EXPECT_THAT(ds_move.allocation_ids().ids(),
                ElementsAreArray(ds_copy.allocation_ids().ids()));
  }
  {
    // Primitives DataSlice
    auto ds =
        DataSliceImpl::Create(CreateDenseArray<int>({1, std::nullopt, 3}));
    DataSliceImpl ds_copy(ds);
    EXPECT_EQ(ds_copy.size(), ds.size());
    EXPECT_EQ(ds_copy.dtype(), ds.dtype());
    EXPECT_THAT(ds_copy.values<int>(), ElementsAreArray(ds.values<int>()));
    EXPECT_THAT(ds_copy.allocation_ids().ids(),
                ElementsAreArray(ds.allocation_ids().ids()));

    DataSliceImpl ds_move(std::move(ds));
    EXPECT_EQ(ds_move.size(), ds_copy.size());
    EXPECT_EQ(ds_move.dtype(), ds_copy.dtype());
    EXPECT_THAT(ds_move.values<int>(), ElementsAreArray(ds_copy.values<int>()));
    EXPECT_THAT(ds_move.allocation_ids().ids(),
                ElementsAreArray(ds_copy.allocation_ids().ids()));
  }
}

TEST(DataSliceImpl, Assignments) {
  {
    // Empty DataSliceImpl.
    DataSliceImpl ds;
    DataSliceImpl ds_copy;
    ds_copy = ds;
    EXPECT_EQ(ds_copy.size(), ds.size());
    EXPECT_EQ(ds_copy.dtype(), ds.dtype());
    EXPECT_THAT(ds_copy.allocation_ids().ids(),
                ElementsAreArray(ds.allocation_ids().ids()));

    DataSliceImpl ds_move;
    ds_move = std::move(ds);
    EXPECT_EQ(ds_move.size(), ds_copy.size());
    EXPECT_EQ(ds_move.dtype(), ds_copy.dtype());
    EXPECT_THAT(ds_move.allocation_ids().ids(),
                ElementsAreArray(ds_copy.allocation_ids().ids()));
  }
  {
    // Objects DataSlice
    auto ds = DataSliceImpl::AllocateEmptyObjects(3);
    DataSliceImpl ds_copy;
    ds_copy = ds;
    EXPECT_EQ(ds_copy.size(), ds.size());
    EXPECT_EQ(ds_copy.dtype(), ds.dtype());
    EXPECT_THAT(ds_copy.values<ObjectId>(),
                ElementsAreArray(ds.values<ObjectId>()));
    EXPECT_THAT(ds_copy.allocation_ids().ids(),
                ElementsAreArray(ds.allocation_ids().ids()));

    DataSliceImpl ds_move;
    ds_move = std::move(ds);
    EXPECT_EQ(ds_move.size(), ds_copy.size());
    EXPECT_EQ(ds_move.dtype(), ds_copy.dtype());
    EXPECT_THAT(ds_move.values<ObjectId>(),
                ElementsAreArray(ds_copy.values<ObjectId>()));
    EXPECT_THAT(ds_move.allocation_ids().ids(),
                ElementsAreArray(ds_copy.allocation_ids().ids()));
  }
  {
    // Primitives DataSlice
    auto ds =
        DataSliceImpl::Create(CreateDenseArray<int>({1, std::nullopt, 3}));
    DataSliceImpl ds_copy;
    ds_copy = ds;
    EXPECT_EQ(ds_copy.size(), ds.size());
    EXPECT_EQ(ds_copy.dtype(), ds.dtype());
    EXPECT_THAT(ds_copy.values<int>(), ElementsAreArray(ds.values<int>()));
    EXPECT_THAT(ds_copy.allocation_ids().ids(),
                ElementsAreArray(ds.allocation_ids().ids()));

    DataSliceImpl ds_move;
    ds_move = std::move(ds);
    EXPECT_EQ(ds_move.size(), ds_copy.size());
    EXPECT_EQ(ds_move.dtype(), ds_copy.dtype());
    EXPECT_THAT(ds_move.values<int>(), ElementsAreArray(ds_copy.values<int>()));
    EXPECT_THAT(ds_move.allocation_ids().ids(),
                ElementsAreArray(ds_copy.allocation_ids().ids()));
  }
}

TEST(DataSliceImpl, FingerprintTest) {
  constexpr int64_t kSize = 3;
  auto ds_1 = DataSliceImpl::AllocateEmptyObjects(kSize);
  auto ds_2 = DataSliceImpl::AllocateEmptyObjects(kSize);
  auto ds_3 = DataSliceImpl::Create(CreateDenseArray<int>({1, 2, 3}));
  auto ds_4 = DataSliceImpl::Create(CreateDenseArray<int>({1, 2, 3}));
  auto ds_5 = DataSliceImpl::Create(CreateDenseArray<int64_t>({1, 2, 3}));

  EXPECT_EQ(arolla::FingerprintHasher("salt").Combine(ds_1).Finish(),
            arolla::FingerprintHasher("salt").Combine(ds_1).Finish());
  EXPECT_NE(arolla::FingerprintHasher("salt").Combine(ds_1).Finish(),
            arolla::FingerprintHasher("salt").Combine(ds_2).Finish());
  EXPECT_NE(arolla::FingerprintHasher("salt").Combine(ds_1).Finish(),
            arolla::FingerprintHasher("salt").Combine(ds_3).Finish());
  EXPECT_NE(arolla::FingerprintHasher("salt").Combine(ds_2).Finish(),
            arolla::FingerprintHasher("salt").Combine(ds_3).Finish());
  EXPECT_EQ(arolla::FingerprintHasher("salt").Combine(ds_3).Finish(),
            arolla::FingerprintHasher("salt").Combine(ds_4).Finish());
  EXPECT_NE(arolla::FingerprintHasher("salt").Combine(ds_3).Finish(),
            arolla::FingerprintHasher("salt").Combine(ds_5).Finish());

  // Allocates objects with same allocation ids.
  AllocationId alloc_id0 = Allocate(kSize);
  AllocationId alloc_id1 = Allocate(kSize);
  DataSliceImpl ds_6 = DataSliceImpl::CreateObjectsDataSlice(
      arolla::CreateFullDenseArray<ObjectId>({alloc_id0.ObjectByOffset(0),
                                              alloc_id1.ObjectByOffset(1),
                                              alloc_id0.ObjectByOffset(2)}),
      AllocationIdSet({alloc_id0, alloc_id1}));
  DataSliceImpl ds_7 = DataSliceImpl::CreateObjectsDataSlice(
      arolla::CreateFullDenseArray<ObjectId>({alloc_id0.ObjectByOffset(0),
                                              alloc_id1.ObjectByOffset(1),
                                              alloc_id0.ObjectByOffset(2)}),
      AllocationIdSet({alloc_id0, alloc_id1}));
  EXPECT_EQ(arolla::FingerprintHasher("salt").Combine(ds_6).Finish(),
            arolla::FingerprintHasher("salt").Combine(ds_7).Finish());
  EXPECT_NE(arolla::FingerprintHasher("salt").Combine(ds_1).Finish(),
            arolla::FingerprintHasher("salt").Combine(ds_6).Finish());

  // b/325602964 regression test - slices created from same arrays in different
  // order should have the same fingerprints.
  auto values_1 = CreateDenseArray<int>({1, std::nullopt, std::nullopt, 4});
  auto values_2 =
      CreateDenseArray<float>({std::nullopt, 3.14, std::nullopt, std::nullopt});
  auto values_3 = CreateDenseArray<schema::DType>(
      {std::nullopt, std::nullopt, schema::kInt32, std::nullopt});
  auto ds_8 = DataSliceImpl::Create(values_1, values_2, values_3);
  auto ds_9 = DataSliceImpl::Create(values_2, values_3, values_1);
  EXPECT_EQ(arolla::FingerprintHasher("salt").Combine(ds_8).Finish(),
            arolla::FingerprintHasher("salt").Combine(ds_9).Finish());

  auto ds_10 = DataSliceImpl::Create(
      CreateDenseArray<int>({1, std::nullopt, std::nullopt}),
      CreateDenseArray<float>({std::nullopt, std::nullopt, std::nullopt}),
      CreateDenseArray<arolla::Bytes>(
          {std::nullopt, std::nullopt, std::nullopt}),
      CreateDenseArray<double>({std::nullopt, std::nullopt, std::nullopt}),
      CreateDenseArray<bool>({std::nullopt, std::nullopt, std::nullopt}));
  auto ds_11 = DataSliceImpl::Create(
      CreateDenseArray<int>({1, std::nullopt, std::nullopt}));
  EXPECT_EQ(arolla::FingerprintHasher("salt").Combine(ds_10).Finish(),
            arolla::FingerprintHasher("salt").Combine(ds_11).Finish());

  // b/309749267 regression test - take qtype into consideration.
  auto ds_12 = DataSliceImpl::Create(CreateDenseArray<int>({0}));
  auto ds_13 = DataSliceImpl::Create(CreateDenseArray<float>({0.0}));
  EXPECT_NE(arolla::FingerprintHasher("salt").Combine(ds_12).Finish(),
            arolla::FingerprintHasher("salt").Combine(ds_13).Finish());

  // b/325575589 regression test - empty slices with the same size have the same
  // fingerprint (regardless of the types - handled at a higher-level).
  auto ds_14 = DataSliceImpl::Create(
      CreateDenseArray<int>({std::nullopt, std::nullopt}));
  auto ds_15 = SliceBuilder(2).Build();
  auto ds_16 = DataSliceImpl::Create(
      CreateDenseArray<float>({std::nullopt, std::nullopt}),
      CreateDenseArray<int>({std::nullopt, std::nullopt}));
  EXPECT_EQ(arolla::FingerprintHasher("salt").Combine(ds_14).Finish(),
            arolla::FingerprintHasher("salt").Combine(ds_15).Finish());
  EXPECT_EQ(arolla::FingerprintHasher("salt").Combine(ds_14).Finish(),
            arolla::FingerprintHasher("salt").Combine(ds_16).Finish());

  // Single-type subslice of a mixed-type slice matches a standalone slice.
  auto mixed =
      DataSliceImpl::Create(CreateDenseArray<int>({0, std::nullopt}),
                            CreateDenseArray<float>({std::nullopt, 0.0f}));
  EXPECT_EQ(
      arolla::FingerprintHasher("salt").Combine(mixed.SubSlice(0, 1)).Finish(),
      arolla::FingerprintHasher("salt").Combine(ds_12).Finish());
}

TEST(DataSliceImpl, AbslStringify) {
  EXPECT_THAT(absl::StrCat(DataSliceImpl::CreateEmptyAndUnknownType(0)),
              Eq("[]"));
  EXPECT_THAT(absl::StrCat(DataSliceImpl::CreateEmptyAndUnknownType(1)),
              Eq("[None]"));
  EXPECT_THAT(absl::StrCat(DataSliceImpl::Create(
                  {DataItem(AllocateSingleObject()), DataItem(5), DataItem()})),
              MatchesRegex(R"(\[.*, 5, None])"));
  EXPECT_THAT(
      absl::StrCat(DataSliceImpl::AllocateEmptyObjects(10000)),
      AllOf(
          // We don't want to check the exact string length, but it should not
          // exceed the limit (1000) by a lot.
          SizeIs(Ge((1000))), SizeIs(Lt((1100))),
          MatchesRegex(R"re(\[.*, \.\.\. \(10000 elements total\)\])re")));
}

TEST(DataSliceImpl, TransformValuesEmptyAndUnknown) {
  auto ds = DataSliceImpl::CreateEmptyAndUnknownType(3);
  ASSERT_OK_AND_ASSIGN(
      auto res,
      ds.TransformValues(1, std::nullopt,
                         []<class T>(const arolla::DenseArray<T>& x) {
                           return arolla::CreateFullDenseArray<T>({T()});
                         }));
  EXPECT_EQ(res.dtype(), arolla::GetNothingQType());
  EXPECT_EQ(res.size(), 1);
  EXPECT_TRUE(res.is_empty_and_unknown());
}

TEST(DataSliceImpl, TransformValuesStatusOr) {
  auto ds = DataSliceImpl::Create(CreateDenseArray<int>({1, 2, 3}));
  {
    SCOPED_TRACE("identical");
    ASSERT_OK_AND_ASSIGN(
        auto res,
        ds.TransformValues(
            3, std::nullopt,
            []<class T>(const arolla::DenseArray<T>& x)
                -> absl::StatusOr<arolla::DenseArray<T>> { return x; }));
    EXPECT_EQ(res.dtype(), arolla::GetQType<int>());
    EXPECT_THAT(res.values<int>(), ElementsAre(1, 2, 3));
  }
  {
    SCOPED_TRACE("error");
    EXPECT_THAT(
        ds.TransformValues(3, std::nullopt,
                           []<class T>(const arolla::DenseArray<T>& x)
                               -> absl::StatusOr<arolla::DenseArray<T>> {
                             return absl::InternalError("test error");
                           }),
        StatusIs(absl::StatusCode::kInternal, "test error"));
  }
}

TEST(DataSliceImpl, TransformValuesSinglePrimitiveType) {
  auto ds = DataSliceImpl::Create(CreateDenseArray<int>({1, 2, 3}));
  {
    SCOPED_TRACE("identical");
    ASSERT_OK_AND_ASSIGN(
        auto res,
        ds.TransformValues(
            3, std::nullopt,
            []<class T>(const arolla::DenseArray<T>& x) { return x; }));
    EXPECT_EQ(res.dtype(), arolla::GetQType<int>());
    EXPECT_THAT(res.values<int>(), ElementsAre(1, 2, 3));
  }
  {
    SCOPED_TRACE("int -> int change values");
    ASSERT_OK_AND_ASSIGN(
        auto res,
        ds.TransformValues(3, std::nullopt,
                           []<class T>(const arolla::DenseArray<T>& x) {
                             return CreateDenseArray<int>({3, 2, 1});
                           }));
    EXPECT_EQ(res.dtype(), arolla::GetQType<int>());
    EXPECT_THAT(res.values<int>(), ElementsAre(3, 2, 1));
  }
  {
    SCOPED_TRACE("int -> int change size");
    ASSERT_OK_AND_ASSIGN(
        auto res,
        ds.TransformValues(4, std::nullopt,
                           []<class T>(const arolla::DenseArray<T>& x) {
                             return CreateDenseArray<int>({3, 2, 1, 0});
                           }));
    EXPECT_EQ(res.dtype(), arolla::GetQType<int>());
    EXPECT_THAT(res.values<int>(), ElementsAre(3, 2, 1, 0));
  }
  {
    SCOPED_TRACE("int -> int all empty");
    ASSERT_OK_AND_ASSIGN(
        auto res,
        ds.TransformValues(2, std::nullopt,
                           []<class T>(const arolla::DenseArray<T>& x) {
                             return CreateEmptyDenseArray<int>(2);
                           }));
    EXPECT_EQ(res.dtype(), arolla::GetNothingQType());
    EXPECT_TRUE(res.is_empty_and_unknown());
  }
  {
    SCOPED_TRACE("int -> float all empty");
    ASSERT_OK_AND_ASSIGN(
        auto res,
        ds.TransformValues(2, std::nullopt,
                           []<class T>(const arolla::DenseArray<T>& x) {
                             return CreateEmptyDenseArray<float>(2);
                           }));
    EXPECT_EQ(res.dtype(), arolla::GetNothingQType());
    EXPECT_TRUE(res.is_empty_and_unknown());
  }
  {
    SCOPED_TRACE("int -> float");
    ASSERT_OK_AND_ASSIGN(
        auto res,
        ds.TransformValues(
            4, std::nullopt, []<class T>(const arolla::DenseArray<T>& x) {
              return CreateDenseArray<float>({3.1, 2.2, 1.3, 0.4});
            }));
    EXPECT_EQ(res.dtype(), arolla::GetQType<float>());
    EXPECT_THAT(res.values<float>(), ElementsAre(3.1, 2.2, 1.3, 0.4));
  }
}

TEST(DataSliceImpl, TransformValuesObjectIdType) {
  auto ds = DataSliceImpl::AllocateEmptyObjects(3);
  {
    SCOPED_TRACE("identical without alloc ids");
    ASSERT_OK_AND_ASSIGN(
        auto res,
        ds.TransformValues(
            3, std::nullopt,
            []<class T>(const arolla::DenseArray<T>& x) { return x; }));
    EXPECT_EQ(res.dtype(), arolla::GetQType<ObjectId>());
    EXPECT_THAT(res.values<ObjectId>(),
                ElementsAreArray(ds.values<ObjectId>()));
  }
  {
    SCOPED_TRACE("identical with alloc ids");
    ASSERT_OK_AND_ASSIGN(
        auto res,
        ds.TransformValues(
            3, ds.allocation_ids(),
            []<class T>(const arolla::DenseArray<T>& x) { return x; }));
    EXPECT_EQ(res.dtype(), arolla::GetQType<ObjectId>());
    EXPECT_THAT(res.values<ObjectId>(),
                ElementsAreArray(ds.values<ObjectId>()));
  }
  {
    SCOPED_TRACE("inverse&filter with alloc ids");
    ASSERT_OK_AND_ASSIGN(
        auto res,
        ds.TransformValues(2, ds.allocation_ids(),
                           []<class T>(const arolla::DenseArray<T>& x) {
                             return CreateDenseArray<T>(
                                 std::vector<arolla::OptionalValue<T>>{
                                     T(x.values[2]), std::nullopt});
                           }));
    EXPECT_EQ(res.dtype(), arolla::GetQType<ObjectId>());
    EXPECT_EQ(res.allocation_ids(),
              AllocationIdSet(ds.allocation_ids().ids()[0]));
    EXPECT_THAT(res.values<ObjectId>(),
                ElementsAre(ds.values<ObjectId>()[2], std::nullopt));
  }
  {
    SCOPED_TRACE("new allocation with alloc ids");
    AllocationId alloc_id = Allocate(3);
    ASSERT_OK_AND_ASSIGN(
        auto res,
        ds.TransformValues(2, AllocationIdSet(alloc_id),
                           [&]<class T>(const arolla::DenseArray<T>& x) {
                             return CreateDenseArray<ObjectId>(
                                 std::vector<arolla::OptionalValue<ObjectId>>{
                                     alloc_id.ObjectByOffset(2), std::nullopt});
                           }));
    EXPECT_EQ(res.dtype(), arolla::GetQType<ObjectId>());
    EXPECT_EQ(res.allocation_ids(), AllocationIdSet(alloc_id));
    EXPECT_THAT(res.values<ObjectId>(),
                ElementsAre(alloc_id.ObjectByOffset(2), std::nullopt));
  }
  {
    SCOPED_TRACE("new allocation without alloc ids");
    AllocationId alloc_id = Allocate(3);
    ASSERT_OK_AND_ASSIGN(
        auto res,
        ds.TransformValues(2, std::nullopt,
                           [&]<class T>(const arolla::DenseArray<T>& x) {
                             return CreateDenseArray<ObjectId>(
                                 std::vector<arolla::OptionalValue<ObjectId>>{
                                     alloc_id.ObjectByOffset(2), std::nullopt});
                           }));
    EXPECT_EQ(res.dtype(), arolla::GetQType<ObjectId>());
    EXPECT_EQ(res.allocation_ids(), AllocationIdSet(alloc_id));
    EXPECT_THAT(res.values<ObjectId>(),
                ElementsAre(alloc_id.ObjectByOffset(2), std::nullopt));
  }
  {
    SCOPED_TRACE("all empty");
    ASSERT_OK_AND_ASSIGN(
        auto res,
        ds.TransformValues(2, std::nullopt,
                           [&]<class T>(const arolla::DenseArray<T>& x) {
                             return CreateEmptyDenseArray<ObjectId>(2);
                           }));
    EXPECT_EQ(res.dtype(), arolla::GetNothingQType());
    EXPECT_EQ(res.allocation_ids(), AllocationIdSet());
    EXPECT_TRUE(res.is_empty_and_unknown());
  }
}

TEST(DataSliceImpl, TransformValuesMultiType) {
  AllocationId alloc_id = Allocate(3);
  auto ds = DataSliceImpl::Create({DataItem(int64_t{1}),
                                   DataItem(alloc_id.ObjectByOffset(1)),
                                   DataItem(double{3.5})});
  {
    SCOPED_TRACE("identical without alloc ids");
    ASSERT_OK_AND_ASSIGN(
        auto res,
        ds.TransformValues(
            3, std::nullopt,
            []<class T>(const arolla::DenseArray<T>& x) { return x; }));
    EXPECT_EQ(res.dtype(), arolla::GetNothingQType());
    EXPECT_THAT(res, ElementsAreArray(ds));
  }
  {
    SCOPED_TRACE("identical with alloc ids");
    ASSERT_OK_AND_ASSIGN(
        auto res,
        ds.TransformValues(
            3, ds.allocation_ids(),
            []<class T>(const arolla::DenseArray<T>& x) { return x; }));
    EXPECT_EQ(res.dtype(), arolla::GetNothingQType());
    EXPECT_THAT(res, ElementsAreArray(ds));
  }
  {
    SCOPED_TRACE("inverse without alloc ids");
    ASSERT_OK_AND_ASSIGN(
        auto res,
        ds.TransformValues(
            3, std::nullopt, []<class T>(const arolla::DenseArray<T>& x) {
              return CreateDenseArray<T>({OptionalValue<T>(x[2]),
                                          OptionalValue<T>(x[1]),
                                          OptionalValue<T>(x[0])});
            }));
    EXPECT_EQ(res.dtype(), arolla::GetNothingQType());
    EXPECT_THAT(res, ElementsAre(ds[2], ds[1], ds[0]));
  }
  {
    SCOPED_TRACE("identical with alloc ids");
    ASSERT_OK_AND_ASSIGN(
        auto res, ds.TransformValues(
                      3, ds.allocation_ids(),
                      []<class T>(const arolla::DenseArray<T>& x) {
                        return CreateDenseArray<T>({OptionalValue<T>(x[2]),
                                                    OptionalValue<T>(x[1]),
                                                    OptionalValue<T>(x[0])});
                      }));
    EXPECT_EQ(res.dtype(), arolla::GetNothingQType());
    EXPECT_THAT(res, ElementsAre(ds[2], ds[1], ds[0]));
  }
  {
    SCOPED_TRACE("keep one type");
    ASSERT_OK_AND_ASSIGN(
        auto res,
        ds.TransformValues(3, ds.allocation_ids(),
                           []<class T>(const arolla::DenseArray<T>& x) {
                             if (x[0].present) {
                               return x;
                             }
                             return CreateEmptyDenseArray<T>(3);
                           }));
    EXPECT_EQ(res.dtype(), arolla::GetQType<int64_t>());
    EXPECT_THAT(res, ElementsAre(1, std::nullopt, std::nullopt));
  }
  {
    SCOPED_TRACE("to empty and unknown");
    ASSERT_OK_AND_ASSIGN(
        auto res,
        ds.TransformValues(3, ds.allocation_ids(),
                           []<class T>(const arolla::DenseArray<T>& x) {
                             return CreateEmptyDenseArray<T>(3);
                           }));
    EXPECT_EQ(res.dtype(), arolla::GetNothingQType());
    EXPECT_THAT(res, ElementsAre(std::nullopt, std::nullopt, std::nullopt));
  }
}

TEST(DataSliceImplDeathTest, TransformValuesDeath) {
#ifdef NDEBUG
  GTEST_SKIP() << "Skipping death tests in opt mode";
#endif
  AllocationId alloc_id = Allocate(3);
  AllocationId alloc_id2 = Allocate(3);
  auto ds = DataSliceImpl::Create({DataItem(int64_t{1}),
                                   DataItem(alloc_id.ObjectByOffset(1)),
                                   DataItem(double{3.5})});
  EXPECT_DEATH(auto res = ds.TransformValues(
                   3, AllocationIdSet(alloc_id2),
                   []<class T>(const arolla::DenseArray<T>& x) { return x; }),
               "res.VerifyAllocIdsConsistency");
  EXPECT_DEATH(auto res = ds.TransformValues(
                   3, std::nullopt,
                   []<class T>(const arolla::DenseArray<T>& x) {
                     return CreateEmptyDenseArray<T>(2);
                   }),
               "transformed_array.size.*result_size");
  EXPECT_DEATH(auto res = ds.TransformValues(
                   1, std::nullopt,
                   []<class T>(const arolla::DenseArray<T>& x) {
                     return CreateDenseArray<T>({T()});
                   }),
               "ids are intersecting");
    EXPECT_DEATH(auto res = ds.TransformValues(
                   1, std::nullopt,
                   []<class T>(const arolla::DenseArray<T>& x) {
                     return CreateDenseArray<int>({0});
                   }),
               "duplicated type.*INT32");
}

TEST(DataSliceImpl, UnsetToRemoved) {
  {
    SCOPED_TRACE("All UNSET");
    SliceBuilder bldr(3);
    auto ds = std::move(bldr).Build();
    auto res = ds.UnsetToRemoved();
    EXPECT_EQ(res.size(), 3);
    EXPECT_TRUE(res.is_empty_and_unknown());
    EXPECT_EQ(res.types_buffer().size(), 0);
  }
  {
    SCOPED_TRACE("Single type, no types buffer");
    auto ds =
        DataSliceImpl::Create(CreateDenseArray<int>({1, std::nullopt, 3}));
    auto res = ds.UnsetToRemoved();
    EXPECT_EQ(res.size(), 3);
    EXPECT_EQ(res.dtype(), arolla::GetQType<int>());
    EXPECT_THAT(res.values<int>(), ElementsAre(1, std::nullopt, 3));
    EXPECT_EQ(res.types_buffer().size(), 0);
  }
  {
    SCOPED_TRACE("Single type with types buffer");
    SliceBuilder bldr(3);
    bldr.InsertIfNotSet(0, 1);
    auto ds = std::move(bldr).Build();
    auto res = ds.UnsetToRemoved();

    EXPECT_EQ(res.size(), 3);
    EXPECT_THAT(res.values<int>(), ElementsAre(1, std::nullopt, std::nullopt));
    EXPECT_EQ(res.types_buffer().size(), 0);
  }
  {
    SCOPED_TRACE("Mixed type with UNSET");
    SliceBuilder bldr(4);
    bldr.InsertIfNotSet(0, 1);
    bldr.InsertIfNotSet(1, std::nullopt);  // REMOVED
    // 2 - UNSET
    bldr.InsertIfNotSet(3, 1.5);
    auto ds = std::move(bldr).Build();
    auto res = ds.UnsetToRemoved();

    EXPECT_EQ(res.size(), 4);
    EXPECT_EQ(res[0], DataItem(1));
    EXPECT_EQ(res[3], DataItem(1.5));
    EXPECT_THAT(res.types_buffer().types,
                ElementsAre(ScalarTypeId<int>(), ScalarTypeId<double>()));
    EXPECT_EQ(res.types_buffer().size(), 4);
    EXPECT_EQ(res.types_buffer().id_to_typeidx[0], 0);
    EXPECT_EQ(res.types_buffer().id_to_typeidx[1], TypesBuffer::kRemoved);
    EXPECT_EQ(res.types_buffer().id_to_typeidx[2], TypesBuffer::kRemoved);
    EXPECT_EQ(res.types_buffer().id_to_typeidx[3], 1);
  }
}

TEST(DataSliceImpl, SubSlice) {
  // Empty and Unknown Type
  {
    DataSliceImpl ds = DataSliceImpl::CreateEmptyAndUnknownType(10);
    DataSliceImpl ss = ds.SubSlice(1, 4);
    EXPECT_EQ(ss.size(), 4);
    EXPECT_TRUE(ss.is_empty_and_unknown());
    EXPECT_EQ(ss.dtype(), arolla::GetNothingQType());
  }

  // Single primitive type
  {
    auto array = arolla::CreateDenseArray<int64_t>({57, 75, 19, 42});
    DataSliceImpl ds = DataSliceImpl::Create(array);

    DataSliceImpl ss = ds.SubSlice(1, 2);
    EXPECT_EQ(ss.size(), 2);
    EXPECT_EQ(ss.dtype(), arolla::GetQType<int64_t>());
    EXPECT_FALSE(ss.is_empty_and_unknown());
    EXPECT_THAT(ss, ElementsAre(DataItem(75), DataItem(19)));
  }

  // Mixed type
  {
    auto int_array = CreateDenseArray<int>({1, std::nullopt, 3, std::nullopt});
    auto float_array =
        CreateDenseArray<float>({std::nullopt, 2.0f, std::nullopt, 4.0f});
    DataSliceImpl ds = DataSliceImpl::Create(int_array, float_array);

    // ss = [float{2.0f}, int{3}]
    DataSliceImpl ss = ds.SubSlice(1, 2);
    EXPECT_EQ(ss.size(), 2);
    EXPECT_TRUE(ss.is_mixed_dtype());
    EXPECT_THAT(ss, ElementsAre(DataItem(2.0f), DataItem(3)));

    EXPECT_THAT(ss.types_buffer().types,
                ElementsAre(ScalarTypeId<int>(), ScalarTypeId<float>()));
    EXPECT_THAT(ss.types_buffer().id_to_typeidx, ElementsAre(1, 0));
  }

  // allocation_ids
  {
    constexpr int64_t kSize = 3;
    AllocationId alloc_id0 = Allocate(kSize);
    AllocationId alloc_id1 = Allocate(kSize);
    DataSliceImpl ds = DataSliceImpl::CreateObjectsDataSlice(
        arolla::CreateFullDenseArray<ObjectId>({alloc_id0.ObjectByOffset(0),
                                                alloc_id1.ObjectByOffset(1),
                                                alloc_id0.ObjectByOffset(2)}),
        AllocationIdSet({alloc_id0, alloc_id1}));

    DataSliceImpl ss = ds.SubSlice(0, 2);
    EXPECT_EQ(ss.size(), 2);
    EXPECT_EQ(ss.dtype(), arolla::GetQType<ObjectId>());
    EXPECT_THAT(ss.allocation_ids(), ElementsAre(alloc_id0, alloc_id1));
    EXPECT_THAT(ss, ElementsAre(alloc_id0.ObjectByOffset(0),
                                alloc_id1.ObjectByOffset(1)));
  }

  // Zero-size and full-range subslices
  {
    auto single = DataSliceImpl::Create(CreateDenseArray<int>({1, 2, 3}));
    for (const DataSliceImpl& ss :
         {single.SubSlice(0, 0), single.SubSlice(3, 0),
          DataSliceImpl().SubSlice(0, 0)}) {
      EXPECT_EQ(ss.size(), 0);
      EXPECT_TRUE(ss.is_empty_and_unknown());
    }
    EXPECT_EQ(
        DataSliceImplTestFriend::GetInternalPointer(single.SubSlice(0, 3)),
        DataSliceImplTestFriend::GetInternalPointer(single));
  }

  // Pruning allocation_ids when parent holds many big allocations
  {
    std::vector<ObjectId> objs;
    std::vector<AllocationId> alloc_ids;
    for (int i = 0; i < 10; ++i) {
      AllocationId alloc = Allocate(4);
      alloc_ids.push_back(alloc);
      objs.push_back(alloc.ObjectByOffset(0));
    }
    DataSliceImpl ds = DataSliceImpl::CreateObjectsDataSlice(
        arolla::CreateFullDenseArray<ObjectId>(objs),
        AllocationIdSet(alloc_ids));
    DataSliceImpl ss = ds.SubSlice(3, 1);
    EXPECT_THAT(ss.allocation_ids(), ElementsAre(alloc_ids[3]));
    EXPECT_THAT(ss, ElementsAre(objs[3]));
  }
}

TEST(DataSliceImplTest, GetMemoryStats) {
  {
    // Empty unknown type
    DataSliceImpl ds = DataSliceImpl::CreateEmptyAndUnknownType(10);
    auto stats = ds.GetMemoryStats();
    EXPECT_EQ(stats.container_description, "DataSliceImpl");
    EXPECT_EQ(stats.shallow_size, 0);
    EXPECT_EQ(stats.strings_size, 0);
  }
  {
    // Single type (int)
    arolla::DenseArrayBuilder<int> bldr(512);
    for (int i = 0; i < 512; i += 2) {
      bldr.Set(i, i);
    }
    DataSliceImpl ds = DataSliceImpl::Create(std::move(bldr).Build());
    auto stats = ds.GetMemoryStats();
    EXPECT_EQ(stats.container_description, "DataSliceImpl");
    EXPECT_EQ(stats.shallow_size, 512 * sizeof(int) + 512 / 8);
    EXPECT_EQ(stats.strings_size, 0);
  }
  {
    // Text
    auto array = arolla::CreateFullDenseArray<arolla::Text>(
        {arolla::Text("abc"), arolla::Text("de"), arolla::Text("")});
    DataSliceImpl ds = DataSliceImpl::Create(array);
    auto stats = ds.GetMemoryStats();
    EXPECT_EQ(stats.container_description, "DataSliceImpl");
    // no bitmap, 3 offsets * sizeof(pair<uint64_t, uint64_t>)
    EXPECT_EQ(stats.shallow_size, 3 * 16);
    EXPECT_EQ(stats.strings_size, 5);
  }
  {
    // Mixed types
    SliceBuilder bldr(512);
    for (int i = 0; i < 512; i += 3) {
      bldr.InsertIfNotSet(i, i);
    }
    for (int i = 1; i < 512; i += 3) {
      bldr.InsertIfNotSet(i, float{i + 0.5f});
    }
    DataSliceImpl ds = std::move(bldr).Build();
    auto stats = ds.GetMemoryStats();
    EXPECT_EQ(stats.container_description, "DataSliceImpl");
    int types_buffer_size = 512;
    int int_dense_array_size = 512 * sizeof(int) + 512 / 8;
    int float_dense_array_size = 512 * sizeof(float) + 512 / 8;
    EXPECT_EQ(stats.shallow_size, types_buffer_size + int_dense_array_size +
                                      float_dense_array_size);
    EXPECT_EQ(stats.strings_size, 0);
  }
}

TEST(DataSliceImpl, DefaultConstructorSharedEmptyInternal) {
  DataSliceImpl ds1;
  DataSliceImpl ds2;
  EXPECT_EQ(ds1.size(), 0);
  EXPECT_TRUE(ds1.is_empty_and_unknown());
  EXPECT_EQ(ds1.dtype(), arolla::GetNothingQType());
  EXPECT_EQ(DataSliceImplTestFriend::GetInternalPointer(ds1),
            DataSliceImplTestFriend::GetInternalPointer(ds2));
  EXPECT_NE(DataSliceImplTestFriend::GetInternalPointer(ds1), nullptr);
}

}  // namespace
}  // namespace koladata::internal

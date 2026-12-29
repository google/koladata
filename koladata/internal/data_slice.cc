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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <optional>
#include <type_traits>
#include <utility>
#include <variant>

#include "absl/base/no_destructor.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/types/span.h"
#include "arolla/dense_array/bitmap.h"
#include "arolla/dense_array/dense_array.h"
#include "arolla/dense_array/qtype/types.h"
#include "arolla/memory/buffer.h"
#include "arolla/qtype/base_types.h"
#include "arolla/qtype/qtype.h"
#include "arolla/qtype/qtype_traits.h"
#include "arolla/qtype/simple_qtype.h"
#include "arolla/qtype/typed_ref.h"
#include "arolla/util/bytes.h"
#include "arolla/util/fingerprint.h"
#include "arolla/util/meta.h"
#include "arolla/util/refcount_ptr.h"
#include "arolla/util/repr.h"
#include "arolla/util/text.h"
#include "arolla/util/unit.h"
#include "arolla/util/view_types.h"
#include "koladata/internal/data_item.h"
#include "koladata/internal/memory_stats.h"
#include "koladata/internal/missing_value.h"
#include "koladata/internal/object_id.h"
#include "koladata/internal/slice_builder.h"
#include "koladata/internal/types.h"
#include "koladata/internal/types_buffer.h"

namespace koladata::internal {

namespace {

using ::arolla::Buffer;
using ::arolla::CreateEmptyDenseArray;
using ::arolla::GetQType;
using ::arolla::QTypePtr;

// Meta function to convert variant args to arolla type_list.
struct VariantArgsMetaFn {
  template <class... Args>
  arolla::meta::type_list<Args...> operator()(std::variant<Args...>);
};

template <class T>
void AddToTypesBuffer(TypesBuffer& types_buffer,
                      const arolla::DenseArray<T>& data) {
  uint8_t tidx = types_buffer.types.size();
  types_buffer.types.push_back(ScalarTypeId<T>());
  data.ForEachPresent([&](int64_t id, arolla::view_type_t<T>) {
    types_buffer.id_to_typeidx[id] = tidx;
  });
}

}  // namespace

DataSliceImpl DataSliceImpl::ObjectsFromAllocation(AllocationId alloc_id,
                                                   size_t size) {
  if (size == 0) {
    return DataSliceImpl();
  }
  auto impl = arolla::RefcountPtr<Internal>::Make();
  impl->size = size;
  impl->dtype = GetQType<ObjectId>();

  Buffer<ObjectId>::Builder values_builder(size);
  impl->allocation_ids = AllocationIdSet(alloc_id);
  for (int64_t i = 0; i < size; ++i) {
    values_builder.Set(i, alloc_id.ObjectByOffset(i));
  }
  impl->values.emplace_back(ObjectIdArray{std::move(values_builder).Build()});
  return DataSliceImpl(std::move(impl));
}

DataSliceImpl DataSliceImpl::AllocateEmptyObjects(size_t size) {
  if (size == 0) {
    return DataSliceImpl();
  }
  return ObjectsFromAllocation(Allocate(size), size);
}

DataSliceImpl DataSliceImpl::CreateEmptyAndUnknownType(size_t size) {
  if (size == 0) {
    return DataSliceImpl();
  }
  auto impl = arolla::RefcountPtr<Internal>::Make();
  impl->size = size;
  return DataSliceImpl(std::move(impl));
}

DataSliceImpl DataSliceImpl::CreateEmptyAndUnknownType(
    TypesBuffer types_buffer) {
#ifndef NDEBUG
  for (int64_t i = 0; i < types_buffer.size(); ++i) {
    DCHECK(!TypesBuffer::is_present_type_idx(types_buffer.id_to_typeidx[i]));
  }
#endif
  if (types_buffer.size() == 0) {
    return DataSliceImpl();
  }
  auto impl = arolla::RefcountPtr<Internal>::Make();
  impl->size = types_buffer.size();
  impl->types_buffer = std::move(types_buffer);
  return DataSliceImpl(std::move(impl));
}

DataSliceImpl DataSliceImpl::CreateWithPrunedAllocIds(
    AllocationIdSet allocation_ids, ObjectIdArray objects) {
  DCHECK(data_slice_impl::VerifyAllocIds(allocation_ids, objects));
  if (allocation_ids.size() > 1 ||
      allocation_ids.contains_small_allocation_id()) {
    return Create(std::move(objects));
  }
  DataSliceImpl res =
      CreateWithAllocIds(std::move(allocation_ids), std::move(objects));
  if (res.is_empty_and_unknown()) {
    return CreateEmptyAndUnknownType(res.size());
  }
  return res;
}

DataSliceImpl DataSliceImpl::Create(const arolla::DenseArray<DataItem>& items) {
  if (items.IsAllMissing()) {
    return DataSliceImpl::CreateEmptyAndUnknownType(items.size());
  }
  SliceBuilder bldr(items.size());
  items.ForEachPresent([&](int64_t id, const auto& value) {
    bldr.InsertIfNotSetAndUpdateAllocIds(id, value);
  });
  return std::move(bldr).Build();
}

DataSliceImpl DataSliceImpl::Create(absl::Span<const DataItem> items) {
  if (items.empty()) {
    return DataSliceImpl();
  }
  SliceBuilder bldr(items.size());
  for (int64_t i = 0; i < items.size(); ++i) {
    bldr.InsertIfNotSetAndUpdateAllocIds(i, items[i]);
  }
  return std::move(bldr).Build();
}

DataSliceImpl DataSliceImpl::Create(size_t size, const DataItem& item) {
  return item.VisitValue([&]<typename T>(const T& val) {
    if constexpr (std::is_same_v<T, MissingValue>) {
      return DataSliceImpl::CreateEmptyAndUnknownType(size);
    } else {
      auto arr = arolla::CreateConstDenseArray<T>(size, val);
      if constexpr (std::is_same_v<T, ObjectId>) {
        return DataSliceImpl::CreateObjectsDataSlice(
            std::move(arr), AllocationIdSet(AllocationId(val)));
      } else {
        return DataSliceImpl::Create(std::move(arr));
      }
    }
  });
}

absl::StatusOr<DataSliceImpl> DataSliceImpl::Create(arolla::TypedRef values) {
  std::optional<DataSliceImpl> result;
  QTypePtr array_type = values.GetType();
  arolla::meta::foreach_type<std::invoke_result_t<VariantArgsMetaFn, Variant>>(
      [&](auto meta_type) {
        using ArrayT = typename decltype(meta_type)::type;
        if constexpr (!std::is_same_v<ArrayT, ObjectIdArray>) {
          if (array_type == GetQType<ArrayT>()) {
            result = Create(values.UnsafeAs<ArrayT>());
          }
        }
      });
  if (!result.has_value()) {
    if (array_type->value_qtype() != nullptr) {
      return absl::InvalidArgumentError(
          absl::StrCat("unsupported array element type: ",
                       array_type->value_qtype()->name()));
    } else {
      return absl::InvalidArgumentError(
          absl::StrCat("unsupported type: ", array_type->name()));
    }
  }
  return *std::move(result);
}

DataSliceImpl DataSliceImpl::SubSlice(int64_t offset, int64_t size) const {
  DCHECK_GE(size, 0);
  DCHECK_GE(offset, 0);
  DCHECK_LE(offset + size, internal_->size);
  if (size == 0) {
    return DataSliceImpl();
  }
  if (offset == 0 && static_cast<size_t>(size) == internal_->size) {
    return *this;
  }
  auto impl = arolla::RefcountPtr<Internal>::Make();
  impl->size = size;
  impl->dtype = internal_->dtype;
  const bool rebuild_alloc_ids =
      internal_->allocation_ids.size() > 8 &&
      internal_->allocation_ids.size() > static_cast<size_t>(size);
  if (!rebuild_alloc_ids) {
    impl->allocation_ids = internal_->allocation_ids;
  }
  if (has_types_buffer()) {
    impl->types_buffer.types = internal_->types_buffer.types;
    auto tb_it = internal_->types_buffer.id_to_typeidx.begin() + offset;
    impl->types_buffer.id_to_typeidx.assign(tb_it, tb_it + size);
  }
  VisitValues([&]<typename T>(const arolla::DenseArray<T>& array) {
    auto sliced = array.Slice(offset, size).ForceNoBitmapBitOffset();
    if (rebuild_alloc_ids) {
      AddAllocIds(*impl, sliced);
    }
    impl->values.emplace_back(std::move(sliced));
  });
  return DataSliceImpl(std::move(impl));
}

DataSliceImpl DataSliceImpl::UnsetToRemoved() const {
  size_t size = internal_->size;
  if (!has_types_buffer()) {
    return *this;
  }
  if (internal_->values.empty()) {
    return CreateEmptyAndUnknownType(size);
  }
  auto impl = arolla::RefcountPtr<Internal>::Make();
  impl->size = size;
  impl->dtype = internal_->dtype;
  impl->allocation_ids = internal_->allocation_ids;
  impl->values = internal_->values;
  if (internal_->values.size() > 1) {
    impl->types_buffer.types = internal_->types_buffer.types;
    const unsigned char* src = internal_->types_buffer.id_to_typeidx.data();
    auto& dst = impl->types_buffer.id_to_typeidx;
    dst.reserve(size);
    for (size_t i = 0; i < size; ++i) {
      dst.push_back(src[i] == TypesBuffer::kUnset ? TypesBuffer::kRemoved
                                                  : src[i]);
    }
  }
  return DataSliceImpl(std::move(impl));
}

size_t DataSliceImpl::present_count() const {
  size_t res = 0;
  VisitValues([&](const auto& array) { res += array.PresentCount(); });
  return res;
}

bool DataSliceImpl::ContainsAnyPrimitives() const {
  bool result = false;
  VisitValues([&]<typename T>(const arolla::DenseArray<T>& array) {
    if constexpr (!std::is_same_v<T, ObjectId>) {
      result = true;
    }
  });
  return result;
}

bool DataSliceImpl::ContainsOnlyLists() const {
  bool result = true;
  VisitValues([&]<typename T>(const arolla::DenseArray<T>& array) {
    if constexpr (!std::is_same<T, ObjectId>()) {
      if (!array.IsAllMissing()) {
        result = false;
      }
    } else {
      if (allocation_ids().contains_small_allocation_id()) {
        array.ForEachPresent(
            [&result](int64_t id, arolla::view_type_t<ObjectId> value) {
              if (!value.IsList()) {
                result = false;
              }
            });
      } else {
        // NOTE: It is sufficient (and much cheaper) to check AllocationId(s),
        // instead of checking all ObjectId(s).
        for (AllocationId alloc_id : allocation_ids()) {
          if (!alloc_id.IsListsAlloc()) {
            result = false;
            break;
          }
        }
      }
    }
  });
  return result;
}

bool DataSliceImpl::ContainsOnlyDicts() const {
  bool result = true;
  VisitValues([&]<typename T>(const arolla::DenseArray<T>& array) {
    if constexpr (!std::is_same<T, ObjectId>()) {
      if (!array.IsAllMissing()) {
        result = false;
      }
    } else {
      if (allocation_ids().contains_small_allocation_id()) {
        array.ForEachPresent(
            [&result](int64_t id, arolla::view_type_t<ObjectId> value) {
              if (!value.IsDict()) {
                result = false;
              }
            });
      } else {
        // NOTE: It is sufficient (and much cheaper) to check AllocationId(s),
        // instead of checking all ObjectId(s).
        for (AllocationId alloc_id : allocation_ids()) {
          if (!alloc_id.IsDictsAlloc()) {
            result = false;
            break;
          }
        }
      }
    }
  });
  return result;
}

bool DataSliceImpl::ContainsOnlyEntities() const {
  bool result = true;
  VisitValues([&]<typename T>(const arolla::DenseArray<T>& array) {
    if constexpr (!std::is_same<T, ObjectId>()) {
      if (!array.IsAllMissing()) {
        result = false;
      }
    } else {
      if (allocation_ids().contains_small_allocation_id()) {
        array.ForEachPresent(
            [&result](int64_t id, arolla::view_type_t<ObjectId> value) {
              if (!value.IsEntity()) {
                result = false;
              }
            });
      } else {
        // NOTE: It is sufficient (and much cheaper) to check AllocationId(s),
        // instead of checking all ObjectId(s).
        for (AllocationId alloc_id : allocation_ids()) {
          if (!alloc_id.IsEntitiesAlloc()) {
            result = false;
            break;
          }
        }
      }
    }
  });
  return result;
}

DataItem DataSliceImpl::operator[](int64_t offset) const {
  DCHECK_LT(offset, internal_->size);
  if (internal_->values.empty()) {
    return DataItem();
  }
  if (internal_->values.size() == 1) {
    DataItem result;
    std::visit(
        [offset, &result](const auto& array) {
          using T = typename std::decay_t<decltype(array)>::base_type;
          if (array.present(offset)) {
            result = DataItem(T(array.values[offset]));
          }
        },
        internal_->values.front());
    return result;
  }
  uint8_t idx = internal_->types_buffer.id_to_typeidx[offset];
  if (!TypesBuffer::is_present_type_idx(idx)) {
    return DataItem();
  }
  DataItem result;
  std::visit(
      [offset, &result](const auto& array) {
        using T = typename std::decay_t<decltype(array)>::base_type;
        result = DataItem(T(array.values[offset]));
      },
      internal_->values[idx]);
  return result;
}

bool DataSliceImpl::present(int64_t offset) const {
  DCHECK_LT(offset, internal_->size);
  if (!internal_->types_buffer.id_to_typeidx.empty()) {
    return TypesBuffer::is_present_type_idx(
        internal_->types_buffer.id_to_typeidx[offset]);
  }
  if (internal_->values.empty()) {
    return false;
  }
  bool result;
  std::visit(
      [offset, &result](const auto& array) { result = array.present(offset); },
      internal_->values.front());
  return result;
}

arolla::DenseArray<DataItem> DataSliceImpl::AsDataItemDenseArray() const {
  auto size = internal_->size;
  if (is_empty_and_unknown()) {
    return CreateEmptyDenseArray<DataItem>(size);
  }

  arolla::DenseArrayBuilder<DataItem> builder(size);
  VisitValues([&]<typename T>(const arolla::DenseArray<T>& array) {
    array.ForEachPresent([&](int64_t id, const auto& value) {
      builder.Set(id, DataItem(T(value)));
    });
  });
  return std::move(builder).Build();
}

void DataSliceImpl::ArollaFingerprint(arolla::FingerprintHasher* hasher) const {
  // NOTE: If the DataSlice is empty, regardless of how it is created, it should
  // have the same fingerprint as other empty DataSlices of that size. Internal
  // DenseArrays contain historical information on how the slice was created and
  // that is not necessarily important for the fingerprint computation.
  //
  // Higher-level DataSlice includes Schema in its fingerprint computation, so
  // the type information will still be included in the high-level DataSlice's
  // final fingerprint:
  //
  // kd.slice(arolla.dense_array_int64([None, None]))
  //     <=>
  // kd.slice([None, None], kd.INT64)
  if (present_count() == 0) {
    hasher->Combine(size());
    return;
  }
  // allocation_ids is also not needed as it is a redundant information on what
  // is present in one of the value arrays (i.e. array of ObjectIds).
  auto combine = [&](const auto& value, bool skip_all_missing) {
    std::visit(
        [&](const auto& array) {
          if (!skip_all_missing || !array.IsAllMissing()) {
            using T = typename std::decay_t<decltype(array)>::base_type;
            hasher->Combine(array);
            hasher->Combine(GetQType<T>());
          }
        },
        value);
  };

  if (internal_->values.size() == 1) {
    combine(internal_->values[0], /*skip_all_missing=*/false);
    return;
  }

  // Iterate over `values` always in the same order, regardless of the order of
  // DenseArrays during DataSliceImpl creation.
  auto values_copy = internal_->values;
  std::sort(values_copy.begin(), values_copy.end(),
            [](const auto& l, const auto& r) { return l.index() < r.index(); });
  for (const auto& val : values_copy) {
    combine(val, /*skip_all_missing=*/true);
  }
}

void DataSliceImpl::RemoveEmptyValues(Internal& impl) {
  auto end = std::remove_if(
      impl.values.begin(), impl.values.end(), [](const auto& variant) {
        return std::visit(
            [](const auto& array) { return array.IsAllMissing(); }, variant);
      });
  impl.values.erase(end, impl.values.end());
  if (impl.values.size() != 1) {
    impl.dtype = arolla::GetNothingQType();
  } else {
    impl.dtype = std::visit(
        [](const auto& array) {
          return GetQType<typename std::decay_t<decltype(array)>::base_type>();
        },
        impl.values[0]);
  }
}

void DataSliceImpl::InitTypesBuffer(Internal& impl) {
  impl.types_buffer.id_to_typeidx.resize(impl.size);
  std::fill(impl.types_buffer.id_to_typeidx.begin(),
            impl.types_buffer.id_to_typeidx.end(), TypesBuffer::kUnset);
  for (const auto& vals : impl.values) {
    std::visit(
        [&](const auto& arr) { AddToTypesBuffer(impl.types_buffer, arr); },
        vals);
  }
}

bool DataSliceImpl::IsEquivalentTo(const DataSliceImpl& other) const {
  if (this == &other) {
    return true;
  }
  if (size() != other.size()) {
    return false;
  }
  if (!is_mixed_dtype() && !is_empty_and_unknown() &&
      dtype() == other.dtype()) {
    return std::visit(
        [&](const auto& arr) {
          using ArrT = std::decay_t<decltype(arr)>;
          return arolla::ArraysAreEquivalent(
              arr, *std::get_if<ArrT>(&other.internal_->values[0]));
        },
        internal_->values[0]);
  }
  // Compare pointwise because `internal_->values` and
  // `other.internal->values` can have different order.
  for (int64_t i = 0; i < size(); ++i) {
    if (!(*this)[i].IsEquivalentTo(other[i])) return false;
  }
  return true;
}

bool DataSliceImpl::VerifyAllocIdsConsistency() const {
  bool res = true;
  VisitValues([&]<typename T>(const arolla::DenseArray<T>& array) {
    if constexpr (std::is_same_v<T, ObjectId>) {
      if (!data_slice_impl::VerifyAllocIds(allocation_ids(), array)) {
        res = false;
      }
    }
  });
  return res;
}

MemoryStatsEntry DataSliceImpl::GetMemoryStats() const {
  size_t shallow_size = internal_->types_buffer.id_to_typeidx.size();
  size_t strings_size = 0;
  for (const auto& variant : internal_->values) {
    std::visit(
        [&]<class T>(const arolla::DenseArray<T>& array) {
          shallow_size += array.bitmap.size() * sizeof(arolla::bitmap::Word);
          if constexpr (std::is_same_v<T, arolla::Text> ||
                        std::is_same_v<T, arolla::Bytes>) {
            shallow_size += array.values.offsets().size() *
                            sizeof(arolla::StringsBuffer::Offsets);
            strings_size += array.values.characters().size();
          } else if constexpr (!std::is_same_v<T, arolla::Unit>) {
            shallow_size += array.values.size() * sizeof(T);
          }
        },
        variant);
  }
  return {"DataSliceImpl", shallow_size, strings_size};
}

const arolla::RefcountPtr<const DataSliceImpl::Internal>&
DataSliceImpl::GetEmptyInternal() {
  static const absl::NoDestructor<arolla::RefcountPtr<const Internal>>
      kEmptyInternal(arolla::RefcountPtr<const Internal>::Make());
  return *kEmptyInternal;
}

}  // namespace koladata::internal

namespace arolla {

ReprToken ReprTraits<::koladata::internal::DataSliceImpl>::operator()(
    const ::koladata::internal::DataSliceImpl& value) const {
  return ReprToken{absl::StrCat(value)};
}

AROLLA_DEFINE_SIMPLE_QTYPE(INTERNAL_DATA_SLICE,
                           ::koladata::internal::DataSliceImpl);

}  // namespace arolla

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
#include "koladata/internal/sparse_source.h"

#include <cstddef>
#include <cstdint>
#include <optional>
#include <type_traits>
#include <utility>
#include <vector>

#include "absl/base/optimization.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "absl/strings/str_format.h"
#include "absl/types/span.h"
#include "arolla/dense_array/dense_array.h"
#include "arolla/memory/optional_value.h"
#include "arolla/util/bytes.h"
#include "arolla/util/status.h"
#include "arolla/util/text.h"
#include "koladata/internal/data_item.h"
#include "koladata/internal/data_slice.h"
#include "koladata/internal/memory_stats.h"
#include "koladata/internal/missing_value.h"
#include "koladata/internal/object_id.h"

namespace koladata::internal {

std::optional<DataItem> SparseSource::Get(ObjectId object) const {
  if (auto it = data_item_map_.find(object); it != data_item_map_.end()) {
    return it->second;
  } else {
    return std::nullopt;
  }
}

DataSliceImpl SparseSource::Get(const ObjectIdArray& objects) const {
  size_t size = objects.size();
  if (data_item_map_.empty() || objects.IsAllMissing()) {
    return DataSliceImpl::CreateEmptyAndUnknownType(size);
  }
  if (size == 1) {
    DCHECK(objects.present(0));
    ObjectId object = objects.values[0];
    if (auto it = data_item_map_.find(object); it != data_item_map_.end()) {
      const auto& item = it->second;
      return item.VisitValue([&](const auto& value) -> DataSliceImpl {
        using T = std::decay_t<decltype(value)>;
        if constexpr (std::is_same_v<T, MissingValue>) {
          return DataSliceImpl::CreateEmptyAndUnknownType(size);
        } else {
          if constexpr (std::is_same_v<T, ObjectId>) {
            return DataSliceImpl::CreateWithAllocIds(
                AllocationIdSet(AllocationId(value)),
                arolla::CreateConstDenseArray<T>(size, value));
          } else {
            return DataSliceImpl::Create(
                arolla::CreateConstDenseArray<T>(size, value));
          }
        }
      });
    }
    return DataSliceImpl::CreateEmptyAndUnknownType(size);
  }

  SliceBuilder bldr(size);
  objects.ForEachPresent([&](int64_t id, ObjectId object) {
    if (auto it = data_item_map_.find(object); it != data_item_map_.end()) {
      bldr.InsertIfNotSetAndUpdateAllocIds(id, it->second);
    }
  });
  return std::move(bldr).Build();
}

void SparseSource::Get(absl::Span<const ObjectId> objs,
                       SliceBuilder& bldr) const {
  DCHECK_EQ(objs.size(), bldr.size());
  for (int64_t id = 0; id < objs.size(); ++id) {
    if (bldr.IsSet(id)) {
      continue;
    }
    if (auto it = data_item_map_.find(objs[id]); it != data_item_map_.end()) {
      bldr.InsertIfNotSetAndUpdateAllocIds(id, it->second);
    }
  }
}

void SparseSource::Set(ObjectId object, const DataItem& value) {
  if (ObjectBelongs(object)) {
    data_item_map_[object] = value;
  }
}

void SparseSource::TrySet(ObjectId object, const DataItem& value) {
  if (ObjectBelongs(object)) {
    data_item_map_.try_emplace(object, value);
  }
}

absl::Status SparseSource::Set(const ObjectIdArray& objects,
                               const DataSliceImpl& values) {
  if (objects.size() != values.size()) {
    return arolla::SizeMismatchError(
        {objects.size(), values.size()});
  }
  objects.ForEachPresent([&](int64_t id, ObjectId object) {
    if (ObjectBelongs(object)) {
      data_item_map_[object] = values[id];
    }
  });
  return absl::OkStatus();
}

absl::Status SparseSource::SetUnitAndUpdateMissingObjects(
    const ObjectIdArray& objects, std::vector<ObjectId>& missing_objects) {
  objects.ForEachPresent([&](int64_t id, ObjectId object) {
    if (ObjectBelongs(object)) {
      if (data_item_map_.emplace(object, arolla::kPresent).second) {
        missing_objects.push_back(object);
      }
    }
  });
  return absl::OkStatus();
}

absl::Status SparseSource::AddIntAndReturnObjectsWithTargetValue(
    const ObjectIdArray& objects, int64_t delta, int64_t target,
    std::vector<ObjectId>& objects_with_target_value) {
  if (delta != 1 && delta != -1) {
    return absl::InvalidArgumentError("delta must be either 1 or -1");
  }
  absl::Status status = absl::OkStatus();
  objects.ForEachPresent([&](int64_t id, ObjectId object) {
    if (!status.ok() || !ObjectBelongs(object)) {
      return;
    }
    auto [it, inserted] = data_item_map_.insert({object, DataItem(int64_t{0})});
    auto& item = it->second;
    int64_t old_val = 0;
    if (!inserted && item.has_value()) {
      if (ABSL_PREDICT_TRUE(item.holds_value<int64_t>())) {
        old_val = item.value<int64_t>();
      } else {
        status = absl::FailedPreconditionError(absl::StrFormat(
            "unsupported type %s for integer attribute", item.dtype()->name()));
        return;
      }
    }
    int64_t val = old_val + delta;
    item = DataItem(val);
    if (val == target) {
      objects_with_target_value.push_back(object);
    }
  });
  return status;
}

MemoryStatsEntry SparseSource::GetMemoryStats() const {
  MemoryStatsEntry stats;
  if (alloc_id_.has_value()) {
    stats.container_description =
        absl::StrFormat("SparseSource[alloc_id=%v]", *alloc_id_);
  } else {
    stats.container_description = "SparseSource[small_allocs]";
  }
  stats.shallow_size =
      data_item_map_.size() * (sizeof(ObjectId) + sizeof(DataItem));
  for (const auto& [_, v] : data_item_map_) {
    stats.AppendStringsSize(v);
  }
  return stats;
}

}  // namespace koladata::internal

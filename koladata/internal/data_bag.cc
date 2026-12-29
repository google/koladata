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
#include "koladata/internal/data_bag.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "absl/base/attributes.h"
#include "absl/base/no_destructor.h"
#include "absl/base/nullability.h"
#include "absl/base/optimization.h"
#include "absl/cleanup/cleanup.h"
#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/container/inlined_vector.h"
#include "absl/functional/function_ref.h"
#include "absl/hash/hash.h"
#include "absl/log/check.h"
#include "absl/log/log.h"
#include "absl/status/status.h"
#include "absl/status/status_macros.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "absl/strings/string_view.h"
#include "absl/types/span.h"
#include "arolla/dense_array/bitmap.h"
#include "arolla/dense_array/dense_array.h"
#include "arolla/dense_array/edge.h"
#include "arolla/dense_array/ops/dense_ops.h"
#include "arolla/memory/buffer.h"
#include "arolla/memory/optional_value.h"
#include "arolla/qtype/qtype.h"
#include "arolla/qtype/qtype_traits.h"
#include "arolla/util/cancellation.h"
#include "arolla/util/overflow.h"
#include "arolla/util/refcount_ptr.h"
#include "arolla/util/status.h"
#include "arolla/util/text.h"
#include "arolla/util/traceme.h"
#include "arolla/util/unit.h"
#include "arolla/util/view_types.h"
#include "koladata/internal/data_item.h"
#include "koladata/internal/data_list.h"
#include "koladata/internal/data_slice.h"
#include "koladata/internal/dense_source.h"
#include "koladata/internal/dict.h"
#include "koladata/internal/dtype.h"
#include "koladata/internal/errors.h"
#include "koladata/internal/memory_stats.h"
#include "koladata/internal/object_id.h"
#include "koladata/internal/schema_attrs.h"
#include "koladata/internal/slice_builder.h"
#include "koladata/internal/sparse_source.h"
#include "koladata/internal/types_buffer.h"
#include "koladata/internal/uuid_object.h"
#include "koladata/internal/uuid_schemas.h"

namespace koladata::internal {

namespace {

constexpr size_t kSparseSourceSparsityCoef = 64;
ABSL_CONST_INIT const DataList kEmptyList;

using DenseSourceSpan = absl::Span<const DenseSource* const>;
using SparseSourceSpan = absl::Span<const SparseSource* const>;

bool HasTooManyAllocationIds(size_t allocation_id_count, size_t obj_count) {
  static constexpr int64_t kAllowedAllocsForBatchLookup = 5;
  return allocation_id_count > kAllowedAllocsForBatchLookup &&
         // Too many allocations if allocation_id_count > 2 * log2(obj_count).
         (allocation_id_count / 2 >= sizeof(size_t) * 8 ||
          (size_t{1} << (allocation_id_count / 2)) > obj_count);
}

absl::StatusOr<DataSliceImpl> GetAttributeFromSources(
    const DataSliceImpl& slice, DenseSourceSpan dense_sources,
    SparseSourceSpan sparse_sources) {
  if (slice.is_empty_and_unknown()) {
    return DataSliceImpl::CreateEmptyAndUnknownType(slice.size());
  }
  if (slice.dtype() != arolla::GetQType<ObjectId>()) {
    return absl::FailedPreconditionError(
        "Getting attribute from primitive (or mixed) values is not supported");
  }
  const ObjectIdArray& objs = slice.values<ObjectId>();

  SliceBuilder bldr(objs.size());
  bldr.ApplyMask(objs.ToMask());
  absl::Span<const ObjectId> objs_span = objs.values.span();
  // Sparse sources have priority over dense sources.
  for (const SparseSource* source : sparse_sources) {
    if (bldr.is_finalized()) {
      break;
    }
    source->Get(objs_span, bldr);
  }
  for (const DenseSource* source : dense_sources) {
    if (bldr.is_finalized()) {
      break;
    }
    source->Get(objs_span, bldr);
  }
  return std::move(bldr).Build();
}

std::optional<DataItem> GetAttributeFromSources(
    ObjectId id, DenseSourceSpan dense_sources,
    SparseSourceSpan sparse_sources) {
  // There shouldn't be more than one dense source because they override each
  // other.
  DCHECK_LE(dense_sources.size(), 1);

  for (const auto& source : sparse_sources) {
    if (std::optional<DataItem> res = source->Get(id); res.has_value()) {
      return res;
    }
  }
  for (const auto& source : dense_sources) {
    if (std::optional<DataItem> res = source->Get(id); res.has_value()) {
      return res;
    }
  }
  return std::nullopt;
}

absl::StatusOr<ObjectId> ItemToListObjectId(const DataItem& list) {
  if (list.holds_value<ObjectId>()) {
    if (ObjectId list_id = list.value<ObjectId>(); list_id.IsList()) {
      return list_id;
    }
  }
  return absl::FailedPreconditionError(
      absl::StrCat("list expected, got ", list));
}

absl::StatusOr<ObjectId> ItemToDictObjectId(const DataItem& dict) {
  if (dict.holds_value<ObjectId>()) {
    if (ObjectId dict_id = dict.value<ObjectId>(); dict_id.IsDict()) {
      return dict_id;
    }
  }
  return absl::FailedPreconditionError(
      absl::StrCat("dict expected, got ", dict));
}

absl::Status InvalidSchemaObjectId(const DataItem& schema_item) {
  if (schema_item.holds_value<schema::DType>()) {
    return absl::FailedPreconditionError(
        absl::StrCat("cannot get or set attributes on schema: ", schema_item));
  }
  return absl::FailedPreconditionError(
      absl::StrCat("schema expected, got ", schema_item));
}

absl::StatusOr<ObjectId> ItemToSchemaObjectId(const DataItem& schema_item) {
  if (schema_item.holds_value<ObjectId>()) {
    if (ObjectId schema_id = schema_item.value<ObjectId>();
        schema_id.IsSchema()) {
      return schema_id;
    }
  }
  return InvalidSchemaObjectId(schema_item);
}

absl::Status VerifyIsSchemaOrNone(const DataItem& item) {
  if (!item.has_value() || item.holds_value<schema::DType>() ||
      (item.holds_value<ObjectId>() && item.value<ObjectId>().IsSchema())) {
    return absl::OkStatus();
  }
  return absl::InvalidArgumentError(absl::StrCat(
      "only schemas can be assigned as attributes of schemas, got: ",
      item.DebugString()));
}

// Compares if two values are different for the purposes of merge conflict
// resolution. Here we treat NaN as just another value (different from other
// values, not different from itself). Different flavors of NaN are not
// considered different.
bool ValuesAreDifferent(const DataItem& a, const DataItem& b) {
  return !(a == b || (a.is_nan() && b.is_nan()));
}

// Merges the given sources ordered by priority into a mutable sparse source.
// `sources.back()` is expected to be the largest source, so we copy it (it is
// cheaper than adding values one by one), and then add values from other
// sources.
// If we can mutate the first source, and the last source is not much bigger,
// then the overload `MergeToMutableSparseSource(dst, sources)` is preferable.
std::shared_ptr<SparseSource> MergeToMutableSparseSource(
    absl::Span<const SparseSource* const> sources) {
  if (sources.empty()) {
    return nullptr;
  }
  // copy top most sparse collection
  auto result = std::make_shared<SparseSource>(*sources.back());
  sources.remove_suffix(1);
  for (auto source_it = sources.rbegin(); source_it != sources.rend();
       ++source_it) {
    for (const auto& [key, item] : (*source_it)->GetAll()) {
      result->Set(key, item);
    }
  }
  return result;
}

// Similar to the previous function, but merges everything into mutable `dst`.
// The preexisting values in `dst` have highest priority. Values from
// `sources.back()` has the lowest priority and are overridden by all other.
void MergeToMutableSparseSource(SparseSource& dst,
                                absl::Span<const SparseSource* const> sources) {
  for (const SparseSource* source : sources) {
    if (source == &dst) {
      continue;
    }
    for (const auto& [key, item] : source->GetAll()) {
      dst.TrySet(key, item);
    }
  }
}

void StripIfFirstArrayIsSuffix(DataBagImpl::ConstSparseSourceArray& a,
                               DataBagImpl::ConstSparseSourceArray& b) {
  if (a.size() > b.size()) {
    return;
  }
  if (a == absl::MakeSpan(b).subspan(b.size() - a.size(), a.size())) {
    b.resize(b.size() - a.size());
    a.clear();
  }
}

// Processes the given sparse sources ordered by priority by calling
// process_source(sources[i], skip_already_used_object_fn).
template <class ProcessFn>
absl::Status ProcessSparseSources(
    ProcessFn& process_source, absl::Span<const SparseSource* const> sources) {
  if (sources.empty()) {
    return absl::OkStatus();
  }
  RETURN_IF_ERROR(process_source(sources[0], [](ObjectId) { return false; }));
  if (sources.size() > 1) {
    RETURN_IF_ERROR(process_source(sources[1], [&sources](ObjectId id) {
      return sources[0]->Get(id).has_value();
    }));
  }
  if (sources.size() > 2) {
    absl::flat_hash_set<ObjectId> seen_ids;
    for (const auto& [key, _] : sources[0]->GetAll()) {
      seen_ids.insert(key);
    }
    for (size_t i = 2; i < sources.size(); ++i) {
      for (const auto& [key, _] : sources[i - 1]->GetAll()) {
        seen_ids.insert(key);
      }
      RETURN_IF_ERROR(process_source(sources[i], [&seen_ids](ObjectId id) {
        return seen_ids.contains(id);
      }));
    }
  }
  return absl::OkStatus();
}

internal::DataBagMergeConflictError MakeEntityOrObjectMergeError(
    const internal::ObjectId& object, absl::string_view attr) {
  return {.conflict = internal::DataBagMergeConflictError::EntityObjectConflict{
              .object_id = internal::DataItem(object),
              .attr_name = std::string(attr),
          }};
}

// Merges the given sparse sources ordered by priority into a mutable dense
// source.
// Conflicts are resolved according to MergeOptions.
absl::Status MergeToMutableDenseSourceOnlySparse(
    DenseSource& result, absl::Span<const SparseSource* const> sources,
    MergeOptions options, absl::string_view attr) {
  DCHECK(result.IsMutable());
  auto process_source = [&](const SparseSource* source,
                            auto skip_obj_fn) -> absl::Status {
    for (const auto& [key, item] : source->GetAll()) {
      if (skip_obj_fn(key)) {
        continue;
      }
      if (options.data_conflict_policy == MergeOptions::kOverwrite) {
        RETURN_IF_ERROR(result.Set(key, item));
        continue;
      }
      if (auto this_result = result.Get(key); !this_result.has_value()) {
        RETURN_IF_ERROR(result.Set(key, item));
      } else if (options.data_conflict_policy ==
                     MergeOptions::kRaiseOnConflict &&
                 ValuesAreDifferent(*this_result, item)) {
        return arolla::Error(
            absl::FailedPreconditionError(absl::StrCat(
                "conflict ", key, ": ", *this_result, " vs ", item)),
            MakeEntityOrObjectMergeError(key, attr));
      }
    }
    return absl::OkStatus();
  };
  return ProcessSparseSources(process_source, sources);
}

// Merges the given sparse sources ordered by priority into a mutable sparse
// source.
// Conflicts are resolved according to MergeOptions.
absl::Status MergeToMutableSparseSourceOnlySparse(
    SparseSource& result, absl::Span<const SparseSource* const> sources,
    MergeOptions options, absl::string_view attr) {
  auto process_source = [&](const SparseSource* source,
                            auto skip_obj_fn) -> absl::Status {
    for (const auto& [key, item] : source->GetAll()) {
      if (skip_obj_fn(key)) {
        continue;
      }
      if (options.data_conflict_policy == MergeOptions::kOverwrite) {
        result.Set(key, item);
        continue;
      }
      if (std::optional<DataItem> this_result = result.Get(key);
          !this_result.has_value()) {
        result.Set(key, item);
      } else if (options.data_conflict_policy ==
                     MergeOptions::kRaiseOnConflict &&
                 ValuesAreDifferent(*this_result, item)) {
        return arolla::Error(
            absl::FailedPreconditionError(absl::StrCat(
                "conflict ", key, ": ", *this_result, " vs ", item)),
            MakeEntityOrObjectMergeError(key, attr));
      }
    }
    return absl::OkStatus();
  };
  return ProcessSparseSources(process_source, sources);
}

// Merges the given sources ordered by priority into a mutable dense source.
// SparseSources always overwrite DenseSource.
// Conflicts are resolved according to MergeOptions.
absl::Status MergeToMutableDenseSource(
    DenseSource& result, AllocationId alloc, const DenseSource& dense_source,
    absl::Span<const SparseSource* const> sparse_sources, MergeOptions options,
    absl::string_view attr) {
  DCHECK(result.IsMutable());
  int64_t size = std::min<int64_t>(result.size(), dense_source.size());
  if (sparse_sources.empty()) {
    DCHECK_EQ(dense_source.allocation_id(), alloc);
    internal::DataBagMergeConflictError error;
    absl::Status status = result.Merge(
        dense_source, {.option = options.data_conflict_policy,
                       .on_conflict_callback =
                           [attr, &error](const ObjectId& obj_id) mutable {
                             error = MakeEntityOrObjectMergeError(obj_id, attr);
                           }});
    if (!status.ok()) {
      return arolla::Error(std::move(status), std::move(error));
    }
    return absl::OkStatus();
  }

  auto objects = DataSliceImpl::ObjectsFromAllocation(alloc, size);
  ASSIGN_OR_RETURN(
      auto other_items,
      GetAttributeFromSources(objects, {&dense_source}, sparse_sources));
  // GetAttributeFromSources returns information about unset values in
  // TypesBuffer within DataSliceImpl. Ensure that TypesBuffer is there.
  DCHECK_GT(size, 0);
  DCHECK(!other_items.types_buffer().id_to_typeidx.empty());

  if (options.data_conflict_policy == MergeOptions::kOverwrite) {
    const auto& objects_array = objects.values<ObjectId>();
    return result.Set(
        arolla::DenseArray<ObjectId>{
            objects_array.values,
            other_items.types_buffer().ToInvertedBitmap(TypesBuffer::kUnset)},
        other_items);
  }

  for (int64_t offset = 0; offset < size; ++offset) {
    // TODO: try to use batch `GetAttributeFromSources`.
    if (other_items.types_buffer().id_to_typeidx[offset] ==
        TypesBuffer::kUnset) {
      continue;
    }
    auto other_item = other_items[offset];
    auto obj_id = alloc.ObjectByOffset(offset);
    if (auto this_result = result.Get(obj_id); !this_result.has_value()) {
      RETURN_IF_ERROR(result.Set(obj_id, other_item));
    } else {
      if (options.data_conflict_policy == MergeOptions::kRaiseOnConflict &&
          ValuesAreDifferent(*this_result, other_item)) {
        return arolla::Error(
            absl::FailedPreconditionError(absl::StrCat(
                "conflict ", obj_id, ": ", *this_result, " vs ", other_item)),
            MakeEntityOrObjectMergeError(obj_id, attr));
      }
    }
  }
  return absl::OkStatus();
}

MergeOptions::ConflictHandlingOption ReverseConflictHandlingOption(
    const MergeOptions::ConflictHandlingOption& option) {
  switch (option) {
    case MergeOptions::kRaiseOnConflict:
      return MergeOptions::kRaiseOnConflict;
    case MergeOptions::kOverwrite:
      return MergeOptions::kKeepOriginal;
    case MergeOptions::kKeepOriginal:
      return MergeOptions::kOverwrite;
  }
  LOG(DFATAL) << "Invalid enum value encountered: " << static_cast<int>(option);
  return MergeOptions::kRaiseOnConflict;
}

internal::DataBagMergeConflictError MakeSchemaOrDictMergeError(
    const internal::ObjectId& object, const DataItem& key,
    const DataItem& expected_value, const DataItem& assigned_value) {
  return {.conflict = internal::DataBagMergeConflictError::DictConflict{
              .object_id = internal::DataItem(object),
              .key = key,
              .expected_value = expected_value,
              .assigned_value = assigned_value,
          }};
}

internal::DataBagMergeConflictError MakeListSizeMergeError(
    const internal::ObjectId& list_object_id, const int64_t first_list_size,
    const int64_t second_list_size) {
  return {.conflict = internal::DataBagMergeConflictError::ListSizeConflict{
              .list_object_id = internal::DataItem(list_object_id),
              .first_list_size = first_list_size,
              .second_list_size = second_list_size,
          }};
}

internal::DataBagMergeConflictError MakeListItemMergeError(
    const internal::ObjectId& list_object_id,
    const int64_t list_item_conflict_index, const DataItem& first_list_item,
    const DataItem& second_list_item) {
  return {.conflict = internal::DataBagMergeConflictError::ListContentConflict{
              .list_object_id = internal::DataItem(list_object_id),
              .list_item_conflict_index = list_item_conflict_index,
              .first_conflicting_item = first_list_item,
              .second_conflicting_item = second_list_item,
          }};
}

}  // namespace

MergeOptions ReverseMergeOptions(const MergeOptions& options) {
  return MergeOptions{
      .data_conflict_policy =
          ReverseConflictHandlingOption(options.data_conflict_policy),
      .schema_conflict_policy =
          ReverseConflictHandlingOption(options.schema_conflict_policy),
  };
}

void DataBagStatistics::Add(const DataBagStatistics& other) {
  entity_and_object_count += other.entity_and_object_count;
  total_non_empty_lists += other.total_non_empty_lists;
  total_items_in_lists += other.total_items_in_lists;
  total_non_empty_dicts += other.total_non_empty_dicts;
  total_items_in_dicts += other.total_items_in_dicts;
  total_explicit_schemas += other.total_explicit_schemas;
  total_explicit_schema_attrs += other.total_explicit_schema_attrs;
  for (const auto& [attr, size] : other.attr_values_sizes) {
    attr_values_sizes[attr] += size;
  }
}

bool DataBagStatistics::AllZero() const {
  return entity_and_object_count == 0 && total_non_empty_lists == 0 &&
         total_items_in_lists == 0 && total_non_empty_dicts == 0 &&
         total_items_in_dicts == 0 && total_explicit_schemas == 0 &&
         total_explicit_schema_attrs == 0 && attr_values_sizes.empty();
}

// *******  Factory interface

/*static*/ DataBagImplPtr DataBagImpl::CreateEmptyDatabag() {
  return DataBagImplPtr::Make(PrivateConstructorTag{});
}

DataBagImplPtr DataBagImpl::PartiallyPersistentFork() const {
  auto res_db = DataBagImpl::CreateEmptyDatabag();
  res_db->parent_data_bag_ =
      IsPristine() ? parent_data_bag_ : DataBagImplConstPtr::NewRef(this);
  return res_db;
}

// *******  Const interface

bool DataBagImpl::IsPristine() const {
  return sources_.empty() && small_alloc_sources_.empty() && lists_.empty() &&
         dicts_.empty();
}

bool DataBagImpl::IsEmpty() const {
  // `parent_data_bag_->IsPristine()` is always `false` due to implementation of
  // `PartiallyPersistentFork()`.
  DCHECK(parent_data_bag_ == nullptr || !parent_data_bag_->IsPristine());
  return IsPristine() && parent_data_bag_ == nullptr;
}

const DataBagImpl* DataBagImpl::GetNonPristineBag() const {
  if (IsPristine()) {
    DCHECK(parent_data_bag_ == nullptr || !parent_data_bag_->IsPristine());
    return parent_data_bag_.get();
  }
  return this;
}

std::optional<DataItem> DataBagImpl::LookupAttrInDataSourcesMap(
    ObjectId object_id, absl::string_view attr) const {
  const DataBagImpl* cur_data_bag = this;
  AllocationId alloc_id(object_id);
  DCHECK(!alloc_id.IsSmall());
  SourceKeyView search_key{alloc_id, attr};
  while (cur_data_bag != nullptr) {
    if (auto it = cur_data_bag->sources_.find(search_key);
        it != cur_data_bag->sources_.end()) {
      const SourceCollection& collection = it->second;
      // mutable source overrides const source if both present.
      if (auto* s = collection.mutable_sparse_source.get(); s != nullptr) {
        if (std::optional<DataItem> res = s->Get(object_id); res.has_value()) {
          return res;
        }
      }
      if (auto* s = collection.mutable_dense_source.get(); s != nullptr) {
        DCHECK_EQ(collection.const_dense_source, nullptr);
        if (std::optional<DataItem> res = s->Get(object_id); res.has_value()) {
          return res;
        }
      }
      if (auto* s = collection.const_dense_source.get(); s != nullptr) {
        if (std::optional<DataItem> res = s->Get(object_id); res.has_value()) {
          return res;
        }
      }
      cur_data_bag = collection.lookup_parent
                         ? cur_data_bag->parent_data_bag_.get()
                         : nullptr;
    } else {
      cur_data_bag = cur_data_bag->parent_data_bag_.get();
    }
  }
  return std::nullopt;
}

SparseSource& DataBagImpl::GetMutableSmallAllocSource(absl::string_view attr) {
  return small_alloc_sources_[attr];
}

MemoryStats DataBagImpl::GetAttrMemoryStats(const DataSliceImpl& objects,
                                            absl::string_view attr,
                                            FallbackSpan fallbacks) const {
  MemoryStats stats;
  auto next_fallback = [&fallbacks]() -> const DataBagImpl* {
    if (fallbacks.empty()) {
      return nullptr;
    }
    auto res = fallbacks.front();
    fallbacks = fallbacks.subspan(1);
    return res;
  };
  for (const DataBagImpl* db = this; db != nullptr; db = next_fallback()) {
    ConstSparseSourceArray sparse_sources;
    ConstDenseSourceArray dense_sources;
    if (objects.allocation_ids().contains_small_allocation_id()) {
      db->GetSmallAllocDataSources(attr, sparse_sources);
    }
    for (AllocationId alloc_id : objects.allocation_ids()) {
      db->GetAttributeDataSources(alloc_id, attr, dense_sources,
                                  sparse_sources);
    }
    for (const auto& source : sparse_sources) {
      stats.push_back(source->GetMemoryStats());
    }
    for (const auto& source : dense_sources) {
      stats.push_back(source->GetMemoryStats());
    }
  }
  return stats;
}

absl::StatusOr<DataSliceImpl> DataBagImpl::GetAttrImpl(
    const DataSliceImpl& objects, absl::string_view attr,
    FallbackSpan fallbacks, bool with_removed) const {
  if (objects.is_empty_and_unknown()) {
    return DataSliceImpl::CreateEmptyAndUnknownType(objects.size());
  }
  if (objects.dtype() != arolla::GetQType<ObjectId>()) {
    return absl::FailedPreconditionError(
        "getting attributes of primitives is not allowed");
  }
  const arolla::DenseArray<ObjectId>& objs = objects.values<ObjectId>();
  absl::Span<const ObjectId> objs_span = objs.values.span();

  auto next_fallback = [&fallbacks]() -> const DataBagImpl* {
    if (fallbacks.empty()) {
      return nullptr;
    }
    if (arolla::Cancelled()) [[unlikely]] {
      return nullptr;
    }
    auto res = fallbacks.front();
    fallbacks = fallbacks.subspan(1);
    return res;
  };

  bool has_too_many_allocs = HasTooManyAllocationIds(
      objects.allocation_ids().size(), objs_span.size());

  std::optional<SliceBuilder> bldr;
  if (with_removed || has_too_many_allocs) {
    bldr.emplace(objs.size());
    bldr->ApplyMask(objs.ToMask());
  }

  for (const DataBagImpl* db = this; db != nullptr; db = next_fallback()) {
    ConstSparseSourceArray sparse_sources;
    if (objects.allocation_ids().contains_small_allocation_id()) {
      db->GetSmallAllocDataSources(attr, sparse_sources);
    }
    if (has_too_many_allocs) {
      DCHECK(bldr.has_value());
      // Process small allocations.
      for (const SparseSource* source : sparse_sources) {
        source->Get(objs_span, *bldr);
        if (bldr->is_finalized()) {
          break;
        }
      }
      // Process big allocations. Adjacent ObjectIds often belong to the same
      // AllocationId (e.g. concatenated slices), so cache the data sources for
      // `current_alloc_id` to avoid repeating hash map lookups across runs.
      std::optional<AllocationId> current_alloc_id;
      ConstDenseSourceArray current_alloc_dense_sources;
      ConstSparseSourceArray current_alloc_sparse_sources;
      for (size_t i = 0; i < objs_span.size(); ++i) {
        if (bldr->IsSet(i)) {
          continue;
        }
        const auto& object_id = objs_span[i];
        if (object_id.IsSmallAlloc()) {
          continue;
        }
        AllocationId alloc_id(object_id);
        if (alloc_id != current_alloc_id) {
          current_alloc_id = alloc_id;
          current_alloc_dense_sources.clear();
          current_alloc_sparse_sources.clear();
          db->GetAttributeDataSources(alloc_id, attr,
                                      current_alloc_dense_sources,
                                      current_alloc_sparse_sources);
        }
        auto item =
            GetAttributeFromSources(object_id, current_alloc_dense_sources,
                                    current_alloc_sparse_sources);
        if (item.has_value()) {
          bldr->InsertIfNotSetAndUpdateAllocIds(i, std::move(*item));
        }
      }
      if (bldr->is_finalized()) {
        break;
      }
      continue;
    }

    ConstDenseSourceArray dense_sources;
    for (AllocationId alloc_id : objects.allocation_ids()) {
      db->GetAttributeDataSources(alloc_id, attr, dense_sources,
                                  sparse_sources);
    }
    if (dense_sources.empty() && sparse_sources.empty()) {
      continue;
    }

    if (!bldr.has_value()) {
      // Performance optimization: get data from a single dense source without
      // creating a builder.
      if (fallbacks.empty() && sparse_sources.empty() &&
          dense_sources.size() == 1) {
        bool check_alloc_id =
            objects.allocation_ids().contains_small_allocation_id() ||
            objects.allocation_ids().ids().size() > 1;
        return dense_sources[0]->Get(objs, check_alloc_id);
      }

      bldr.emplace(objs.size());
      bldr->ApplyMask(objs.ToMask());
    }

    // Sparse sources have priority over dense sources.
    for (const SparseSource* source : sparse_sources) {
      if (bldr->is_finalized()) {
        break;
      }
      source->Get(objs_span, *bldr);
    }
    for (const DenseSource* source : dense_sources) {
      if (bldr->is_finalized()) {
        break;
      }
      source->Get(objs_span, *bldr);
    }
    if (bldr->is_finalized()) {
      break;
    }
  }
  RETURN_IF_ERROR(arolla::CheckCancellation());

  if (bldr.has_value()) {
    return std::move(*bldr).Build();
  } else {
    return DataSliceImpl::CreateEmptyAndUnknownType(objects.size());
  }
}

absl::StatusOr<DataSliceImpl> DataBagImpl::GetAttr(
    const DataSliceImpl& objects, absl::string_view attr,
    FallbackSpan fallbacks) const {
  return GetAttrImpl(objects, attr, fallbacks, /*with_removed=*/false);
}

absl::StatusOr<DataSliceImpl> DataBagImpl::GetAttrWithRemoved(
    const DataSliceImpl& objects, absl::string_view attr,
    FallbackSpan fallbacks) const {
  return GetAttrImpl(objects, attr, fallbacks, /*with_removed=*/true);
}

namespace {

bool IsFullAllocPrefix(const DataSliceImpl& objects) {
  if (objects.is_empty_and_unknown() ||
      objects.dtype() != arolla::GetQType<ObjectId>()) {
    return false;
  }
  const arolla::DenseArray<ObjectId>& objs = objects.values<ObjectId>();
  absl::Span<const ObjectId> objs_span = objs.values.span();
  if (objects.allocation_ids().contains_small_allocation_id() ||
      objects.allocation_ids().size() != 1 || !objs.bitmap.empty()) {
    return false;
  }
  AllocationId alloc_id = objects.allocation_ids().ids()[0];
  for (size_t i = 0; i < objs_span.size(); ++i) {
    if (objs_span[i] != alloc_id.ObjectByOffset(i)) {
      return false;
    }
  }
  return true;
}

}  // namespace

absl::StatusOr<DataSliceImpl> DataBagImpl::GetMaybeFullAllocAttrWithRemoved(
    const DataSliceImpl& objects, absl::string_view attr,
    FallbackSpan fallbacks, bool& full_alloc) const {
  if (!full_alloc && !IsFullAllocPrefix(objects)) {
    return GetAttrImpl(objects, attr, fallbacks, /*with_removed=*/true);
  }

  DCHECK(!objects.allocation_ids().contains_small_allocation_id());
  DCHECK_EQ(objects.allocation_ids().size(), 1);
  AllocationId alloc_id = objects.allocation_ids().ids()[0];

  ConstSparseSourceArray sparse_sources;
  ConstDenseSourceArray dense_sources;
  size_t alloc_size =
      GetAttributeDataSources(alloc_id, attr, dense_sources, sparse_sources);
  full_alloc = full_alloc || (alloc_size == objects.size());
  bool mutable_dense_source = dense_sources.size() == 1 && !this->IsFrozen();
  if (dense_sources.size() > 1 || !sparse_sources.empty()) {
    return GetAttrImpl(objects, attr, fallbacks, /*with_removed=*/true);
  }
  for (const DataBagImpl* db : fallbacks) {
    size_t alloc_size = db->GetAttributeDataSources(
        alloc_id, attr, dense_sources, sparse_sources);
    full_alloc = full_alloc || (alloc_size == objects.size());
    if (dense_sources.size() > 1 || !sparse_sources.empty()) {
      return GetAttrImpl(objects, attr, fallbacks, /*with_removed=*/true);
    }
  }
  if (dense_sources.empty()) {
    // Return an all-unset slice.
    // Note: DataSliceImpl::CreateEmptyAndUnknownType can't be used here
    // because it would return an all-removed slice instead.
    SliceBuilder bldr(objects.size());
    return std::move(bldr).Build();
  }

  DataSliceImpl res = dense_sources[0]->GetAll(/*copy=*/mutable_dense_source);
  if (res.size() == objects.size()) {
    return res;
  } else {
    return res.SubSlice(0, objects.size());
  }
}

std::optional<DataItem> DataBagImpl::GetAttrWithRemoved(
    ObjectId object_id, absl::string_view attr, FallbackSpan fallbacks) const {
  auto lookup = [&](auto lookup_one_bag) -> std::optional<DataItem> {
    std::optional<DataItem> result = lookup_one_bag(*this);
    if (result.has_value()) {
      return std::move(*result);
    }
    for (const DataBagImpl* fallback : fallbacks) {
      if (auto item = lookup_one_bag(*fallback); item.has_value()) {
        return std::move(*item);
      }
    }
    return std::nullopt;
  };
  AllocationId alloc_id(object_id);
  if (alloc_id.IsSmall()) {
    return lookup([&](const DataBagImpl& db) {
      return db.LookupAttrInDataItemMap(object_id, attr);
    });
  }
  return lookup([&](const DataBagImpl& db) {
    return db.LookupAttrInDataSourcesMap(object_id, attr);
  });
}

absl::StatusOr<DataItem> DataBagImpl::GetAttr(const DataItem& object,
                                              absl::string_view attr,
                                              FallbackSpan fallbacks) const {
  if (!object.holds_value<ObjectId>()) {
    if (object.has_value()) {
      return absl::FailedPreconditionError(
          "getting attribute of a primitive is not allowed");
    } else {
      return DataItem();
    }
  }
  ObjectId object_id = object.value<ObjectId>();
  return GetAttrWithRemoved(object_id, attr, fallbacks).value_or(DataItem());
}

absl::StatusOr<DataItem> DataBagImpl::GetObjSchemaAttr(
    const DataItem& item, FallbackSpan fallbacks) const {
  ASSIGN_OR_RETURN(auto schema, GetAttr(item, schema::kSchemaAttr, fallbacks));
  if (schema.has_value() || !item.has_value()) {
    return schema;
  }

  return arolla::Error(
      absl::InvalidArgumentError(
          absl::StrFormat("object %v is missing __schema__ attribute", item)),
      internal::MissingObjectSchemaError{.missing_schema_item = item});
}

absl::StatusOr<DataSliceImpl> DataBagImpl::GetObjSchemaAttr(
    const DataSliceImpl& slice, FallbackSpan fallbacks) const {
  ASSIGN_OR_RETURN(auto schema, GetAttr(slice, schema::kSchemaAttr, fallbacks));
  if (schema.present_count() >= slice.present_count()) {
    return schema;
  }

  internal::DataItem item_missing_schema;
  RETURN_IF_ERROR(arolla::DenseArraysForEach(
      [&](int64_t id, bool valid, internal::DataItem item,
          arolla::OptionalValue<internal::DataItem> attr) {
        if (!item_missing_schema.has_value() && valid && item.has_value() &&
            !attr.present) {
          item_missing_schema = item;
        }
      },
      slice.AsDataItemDenseArray(), schema.AsDataItemDenseArray()));

  return arolla::Error(
      absl::InvalidArgumentError(
          absl::StrFormat("object %v is missing __schema__ attribute", slice)),
      internal::MissingObjectSchemaError{.missing_schema_item =
                                             std::move(item_missing_schema)});
}

void DataBagImpl::GetSmallAllocDataSources(
    absl::string_view attr, ConstSparseSourceArray& res_sources) const {
  for (const DataBagImpl* db = this; db != nullptr;
       db = db->parent_data_bag_.get()) {
    if (auto it = db->small_alloc_sources_.find(attr);
        it != db->small_alloc_sources_.end()) {
      res_sources.push_back(&it->second);
    }
  }
}

int64_t DataBagImpl::GetAttributeDataSources(
    AllocationId alloc, absl::string_view attr,
    ConstDenseSourceArray& dense_sources,
    ConstSparseSourceArray& sparse_sources) const {
  int64_t size = alloc.Capacity();
  if (alloc.IsSmall()) {
    GetSmallAllocDataSources(attr, sparse_sources);
    return size;
  }
  const DataBagImpl* cur_data_bag = this;
  SourceKeyView search_key{alloc, attr};
  while (cur_data_bag != nullptr) {
    if (auto it = cur_data_bag->sources_.find(search_key);
        it != cur_data_bag->sources_.end()) {
      const SourceCollection& collection = it->second;
      cur_data_bag = collection.lookup_parent
                         ? cur_data_bag->parent_data_bag_.get()
                         : nullptr;
      // mutable source overriding const source if both present.
      if (auto* s = collection.mutable_sparse_source.get(); s != nullptr) {
        sparse_sources.push_back(s);
      }
      if (auto* s = collection.mutable_dense_source.get(); s != nullptr) {
        DCHECK_EQ(collection.const_dense_source, nullptr);
        size = s->size();
        dense_sources.push_back(s);
        // Any dense source overrides all values for this alloc, so we shouldn't
        // look to the parent.
        break;
      }
      if (auto* s = collection.const_dense_source.get(); s != nullptr) {
        size = s->size();
        dense_sources.push_back(s);
        break;
      }
    } else {
      cur_data_bag = cur_data_bag->parent_data_bag_.get();
    }
  }
  return size;
}

// *******  Mutable interface

absl::Status DataBagImpl::GetOrCreateMutableSourceInCollection(
    SourceCollection& collection, AllocationId alloc_id, absl::string_view attr,
    const arolla::QType* qtype, size_t update_size) {
  if (!collection.mutable_dense_source) {
    size_t max_sparse = alloc_id.Capacity() / kSparseSourceSparsityCoef;
    if (update_size <= max_sparse) {
      if (!collection.mutable_sparse_source) {
        collection.mutable_sparse_source =
            std::make_shared<SparseSource>(alloc_id);
        return absl::OkStatus();
      }
      // If the resulting size <= max_sparse, we return early here to avoid
      // creating a new dense source below.
      if (collection.mutable_sparse_source->size() + update_size <=
          max_sparse) {
        return absl::OkStatus();
      }
    }
    RETURN_IF_ERROR(CreateMutableDenseSource(collection, alloc_id, attr, qtype,
                                             alloc_id.Capacity()));
  }
  return absl::OkStatus();
}

absl::Status DataBagImpl::CheckNotFrozen() const {
  if (frozen_) {
    return absl::FailedPreconditionError(
        "modifying a frozen DataBagImpl is not allowed");
  }
  return absl::OkStatus();
}

absl::StatusOr<DataSliceImpl>
DataBagImpl::InternalSetUnitAttrAndReturnMissingObjects(
    const DataSliceImpl& objects, absl::string_view attr) {
  RETURN_IF_ERROR(CheckNotFrozen());
  if (objects.is_empty_and_unknown()) {
    return DataSliceImpl::CreateEmptyAndUnknownType(0);
  }
  if (objects.dtype() != arolla::GetQType<ObjectId>()) {
    return absl::FailedPreconditionError(
        "getting unique objects out of primitives is not allowed");
  }
  if (parent_data_bag_ != nullptr) {
    return absl::FailedPreconditionError(
        "getting unique objects out of a DataBag with parent is not allowed");
  }
  std::vector<ObjectId> missing_objects;
  missing_objects.reserve(objects.size());
  AllocationIdSet missing_objects_alloc_ids;

  if (objects.allocation_ids().contains_small_allocation_id()) {
    const auto missing_objects_sz = missing_objects.size();
    auto& source = GetMutableSmallAllocSource(attr);
    RETURN_IF_ERROR(source.SetUnitAndUpdateMissingObjects(
        objects.values<ObjectId>(), missing_objects));
    if (missing_objects.size() != missing_objects_sz) {
      missing_objects_alloc_ids.InsertSmallAllocationId();
    }
  }

  auto process_allocation = [&](const ObjectIdArray& objs,
                                AllocationId alloc_id) -> absl::Status {
    absl::Cleanup complete_processing_allocation =
        [&, missing_objects_sz = missing_objects.size()] {
          if (missing_objects.size() != missing_objects_sz) {
            missing_objects_alloc_ids.Insert(alloc_id);
          }
        };
    SourceCollection& collection = GetOrCreateSourceCollection(alloc_id, attr);
    if (collection.const_dense_source) {
      return absl::InvalidArgumentError("const source is not supported");
    }
    RETURN_IF_ERROR(GetOrCreateMutableSourceInCollection(
        collection, alloc_id, attr, arolla::GetQType<arolla::Unit>(),
        /*update_size=*/objs.size()));
    if (collection.mutable_dense_source) {
      return collection.mutable_dense_source->SetUnitAndUpdateMissingObjects(
          objs, missing_objects);
    }
    DCHECK(collection.mutable_sparse_source);
    return collection.mutable_sparse_source->SetUnitAndUpdateMissingObjects(
        objs, missing_objects);
  };

  const auto& objects_array = objects.values<ObjectId>();
  if (HasTooManyAllocationIds(objects.allocation_ids().size(),
                              objects.size())) {
    auto status = absl::OkStatus();
    std::vector<ObjectId> to_process_vec(1);
    ObjectIdArray to_process_array{
        arolla::Buffer<ObjectId>{nullptr, absl::MakeConstSpan(to_process_vec)}};
    objects_array.ForEachPresent([&](int64_t i, ObjectId obj) {
      if (!status.ok() || obj.IsSmallAlloc()) {
        return;
      }
      to_process_vec[0] = obj;
      status = process_allocation(to_process_array, AllocationId(obj));
    });
    RETURN_IF_ERROR(std::move(status));
  } else {
    for (AllocationId alloc_id : objects.allocation_ids()) {
      RETURN_IF_ERROR(process_allocation(objects_array, alloc_id));
    }
  }
  if (missing_objects.size() == objects.size()) {
    return objects;
  }
  return DataSliceImpl::CreateObjectsDataSlice(
      arolla::DenseArray<ObjectId>{
          arolla::Buffer<ObjectId>::Create(std::move(missing_objects))},
      missing_objects_alloc_ids);
}

absl::StatusOr<DataSliceImpl>
DataBagImpl::InternalAddIntAndReturnObjectsWithTargetValue(
    const DataSliceImpl& objects, absl::string_view attr, int64_t delta,
    int64_t target) {
  RETURN_IF_ERROR(CheckNotFrozen());
  if (delta != 1 && delta != -1) {
    return absl::InvalidArgumentError("delta must be either 1 or -1");
  }
  if (objects.is_empty_and_unknown()) {
    return DataSliceImpl::CreateEmptyAndUnknownType(0);
  }
  if (objects.dtype() != arolla::GetQType<ObjectId>()) {
    return absl::FailedPreconditionError(
        "adding integer attribute of primitives is not allowed");
  }
  if (parent_data_bag_ != nullptr) {
    return absl::FailedPreconditionError(
        "adding integer attribute on a DataBag with parent is not allowed");
  }
  std::vector<ObjectId> target_objects;
  // Reserving `objects.size()` because in our target use case (tree traversal /
  // in-degree tracking), the majority of elements are expected to reach the
  // target.
  target_objects.reserve(objects.size());
  AllocationIdSet target_objects_alloc_ids;

  if (objects.allocation_ids().contains_small_allocation_id()) {
    auto& source = GetMutableSmallAllocSource(attr);
    RETURN_IF_ERROR(source.AddIntAndReturnObjectsWithTargetValue(
        objects.values<ObjectId>(), delta, target, target_objects));
    if (!target_objects.empty()) {
      target_objects_alloc_ids.InsertSmallAllocationId();
    }
  }

  auto process_allocation = [&](const ObjectIdArray& objs,
                                AllocationId alloc_id) -> absl::Status {
    absl::Cleanup complete_processing_allocation =
        [&, target_objects_sz = target_objects.size()] {
          if (target_objects.size() != target_objects_sz) {
            target_objects_alloc_ids.Insert(alloc_id);
          }
        };
    SourceCollection& collection = GetOrCreateSourceCollection(alloc_id, attr);
    if (collection.const_dense_source) {
      return absl::InvalidArgumentError("const source is not supported");
    }
    RETURN_IF_ERROR(GetOrCreateMutableSourceInCollection(
        collection, alloc_id, attr, arolla::GetQType<int64_t>(),
        /*update_size=*/objs.size()));
    if (collection.mutable_dense_source) {
      return collection.mutable_dense_source
          ->AddIntAndReturnObjectsWithTargetValue(objs, delta, target,
                                                  target_objects);
    }
    DCHECK(collection.mutable_sparse_source);
    return collection.mutable_sparse_source
        ->AddIntAndReturnObjectsWithTargetValue(objs, delta, target,
                                                target_objects);
  };

  const auto& objects_array = objects.values<ObjectId>();
  if (HasTooManyAllocationIds(objects.allocation_ids().size(),
                              objects.size())) {
    auto status = absl::OkStatus();
    ObjectId to_process_id;
    ObjectIdArray to_process_array{arolla::Buffer<ObjectId>{
        nullptr, absl::MakeConstSpan(&to_process_id, 1)}};
    objects_array.ForEachPresent([&](int64_t i, ObjectId obj) {
      if (!status.ok() || obj.IsSmallAlloc()) {
        return;
      }
      to_process_id = obj;
      status = process_allocation(to_process_array, AllocationId(obj));
    });
    RETURN_IF_ERROR(std::move(status));
  } else {
    for (AllocationId alloc_id : objects.allocation_ids()) {
      RETURN_IF_ERROR(process_allocation(objects_array, alloc_id));
    }
  }
  if (target_objects.size() == objects.size()) {
    return objects;
  }
  return DataSliceImpl::CreateObjectsDataSlice(
      arolla::DenseArray<ObjectId>{
          arolla::Buffer<ObjectId>::Create(std::move(target_objects))},
      std::move(target_objects_alloc_ids));
}

absl::StatusOr<DataSliceImpl> DataBagImpl::CreateObjectsFromFields(
    absl::Span<const absl::string_view> attr_names,
    const std::vector<std::reference_wrapper<const DataSliceImpl>>& slices) {
  RETURN_IF_ERROR(CheckNotFrozen());
  DCHECK_EQ(attr_names.size(), slices.size());
  int64_t ds_size = -1;
  for (const auto& value : slices) {
    if (ds_size == -1) {
      ds_size = value.get().size();
    } else {
      if (value.get().size() != ds_size) {
        return absl::FailedPreconditionError(
            "Size mismatch in CreateObjectInplace");
      }
    }
  }
  if (ds_size == 0 || ds_size == -1) {
    return DataSliceImpl::CreateEmptyAndUnknownType(0);
  }
  AllocationId alloc_id = Allocate(ds_size);
  auto objects = DataSliceImpl::ObjectsFromAllocation(alloc_id, ds_size);
  if (alloc_id.IsSmall()) {
    for (size_t i = 0; i < attr_names.size(); ++i) {
      RETURN_IF_ERROR(SetAttr(objects, attr_names[i], slices[i].get()));
    }
    return objects;
  }
  for (size_t i = 0; i < attr_names.size(); ++i) {
    std::shared_ptr<DenseSource> source = nullptr;
    if (!slices[i].get().is_empty_and_unknown()) {
      ASSIGN_OR_RETURN(source,
                       DenseSource::CreateReadonly(alloc_id, slices[i]));
    } else {
      ASSIGN_OR_RETURN(source, DenseSource::CreateAllRemoved(alloc_id));
    }
    sources_.emplace(SourceKey{alloc_id, std::string(attr_names[i])},
                     SourceCollection{.const_dense_source = std::move(source),
                                      .lookup_parent = false});
  }
  return objects;
}

absl::StatusOr<DataItem> DataBagImpl::CreateObjectsFromFields(
    absl::Span<const absl::string_view> attr_names,
    absl::Span<const std::reference_wrapper<const DataItem>> items) {
  RETURN_IF_ERROR(CheckNotFrozen());
  DCHECK_EQ(attr_names.size(), items.size());
  ObjectId object_id = AllocateSingleObject();
  for (size_t i = 0; i < attr_names.size(); ++i) {
    auto& source = GetMutableSmallAllocSource(attr_names[i]);
    source.Set(object_id, items[i].get());
  }
  return DataItem(object_id);
}

absl::Status DataBagImpl::CreateMutableDenseSource(SourceCollection& collection,
                                                   AllocationId alloc_id,
                                                   absl::string_view attr,
                                                   const arolla::QType* qtype,
                                                   int64_t size) const {
  DCHECK_EQ(collection.mutable_dense_source, nullptr);
  if (collection.const_dense_source) {
    collection.mutable_dense_source =
        collection.const_dense_source->CreateMutableCopy();
    DCHECK_EQ(collection.lookup_parent, false);
    collection.const_dense_source = nullptr;
    if (collection.mutable_sparse_source == nullptr) {
      return absl::OkStatus();
    }
  }
  ConstDenseSourceArray dense_sources;
  ConstSparseSourceArray sparse_sources;
  if (collection.mutable_sparse_source) {
    sparse_sources.push_back(collection.mutable_sparse_source.get());
  }
  if (collection.lookup_parent) {
    parent_data_bag_->GetAttributeDataSources(alloc_id, attr, dense_sources,
                                              sparse_sources);
    collection.lookup_parent = false;
  }
  if (!dense_sources.empty()) {
    // there can not be more than one DenseSource for a single alloc_id
    DCHECK_EQ(dense_sources.size(), 1);
    collection.mutable_dense_source =
        dense_sources.front()->CreateMutableCopy();
  }
  if (sparse_sources.empty()) {
    if (!collection.mutable_dense_source) {
      ASSIGN_OR_RETURN(collection.mutable_dense_source,
                       DenseSource::CreateMutable(alloc_id, size, qtype));
    }
    return absl::OkStatus();
  }

  std::unique_ptr<absl::flat_hash_map<ObjectId, DataItem>> mutable_data;
  const absl::flat_hash_map<ObjectId, DataItem>* data = nullptr;
  if (sparse_sources.size() == 1) {
    data = &sparse_sources.front()->GetAll();
  } else {
    mutable_data = std::make_unique<absl::flat_hash_map<ObjectId, DataItem>>(
        sparse_sources.front()->GetAll());
    for (size_t i = 1; i < sparse_sources.size(); ++i) {
      for (const auto& [obj, data_item] : sparse_sources[i]->GetAll()) {
        mutable_data->try_emplace(obj, data_item);
      }
    }
    data = mutable_data.get();
  }
  arolla::Buffer<ObjectId>::Builder objs_bldr(data->size());
  int64_t offset = 0;
  SliceBuilder slice_bldr(data->size());
  for (const auto& [obj, data_item] : *data) {
    objs_bldr.Set(offset, obj);
    slice_bldr.InsertIfNotSetAndUpdateAllocIds(offset, data_item);
    offset++;
  }
  ObjectIdArray sparse_objs{std::move(objs_bldr).Build()};
  DataSliceImpl sparse_values = std::move(slice_bldr).Build();
  if (qtype == nullptr && sparse_values.is_single_dtype()) {
    qtype = sparse_values.dtype();
  }
  if (!collection.mutable_dense_source) {
    ASSIGN_OR_RETURN(collection.mutable_dense_source,
                     DenseSource::CreateMutable(alloc_id, size, qtype));
  }
  RETURN_IF_ERROR(collection.mutable_dense_source->Set(
      std::move(sparse_objs), std::move(sparse_values)));

  collection.mutable_sparse_source = nullptr;
  return absl::OkStatus();
}

DataBagImpl::SourceCollection& DataBagImpl::GetOrCreateSourceCollection(
    AllocationId alloc_id, absl::string_view attr) {
  auto [it, _] = sources_.emplace(
      SourceKeyView{alloc_id, attr},
      SourceCollection{.lookup_parent = parent_data_bag_ != nullptr});
  return it->second;
}

absl::Status DataBagImpl::SetAttrFullAlloc(AllocationId alloc_id,
                                           absl::string_view attr,
                                           const DataSliceImpl& values) {
  RETURN_IF_ERROR(CheckNotFrozen());
  if (values.is_empty_and_unknown()) {
    // All new values are unset -> no op
    return absl::OkStatus();
  }
  SourceKeyView kv{alloc_id, attr};

  bool use_new_dense_source;
  if (alloc_id.IsSmall()) {
    use_new_dense_source = false;
  } else if (values.types_buffer().id_to_typeidx.empty()) {
    // No unset values, so existing data sources can be ignored.
    use_new_dense_source = true;
  } else {
    use_new_dense_source = true;
    for (const DataBagImpl* db = this; db; db = db->parent_data_bag_.get()) {
      if (db->sources_.contains(kv)) {
        use_new_dense_source = false;
        break;
      }
    }
  }

  if (use_new_dense_source) {
    ASSIGN_OR_RETURN(auto source,
                     DenseSource::CreateReadonly(alloc_id, values));
    sources_[kv] = SourceCollection{.const_dense_source = std::move(source),
                                    .lookup_parent = false};
    return absl::OkStatus();
  }

  // Fallback to slow merge with previous data sources.
  auto bitmap = values.types_buffer().ToSetBitmap();
  arolla::Buffer<internal::ObjectId>::Builder objects_builder(values.size());
  arolla::bitmap::ForEachPresent(bitmap, 0, values.size(), [&](int64_t id) {
    objects_builder.Set(id, alloc_id.ObjectByOffset(id));
  });
  DataSliceImpl objects = internal::DataSliceImpl::CreateWithAllocIds(
      internal::AllocationIdSet(alloc_id),
      internal::ObjectIdArray{std::move(objects_builder).Build(),
                              std::move(bitmap)});
  return SetAttr(objects, attr, values);
}

absl::Status DataBagImpl::SetAttr(const DataSliceImpl& objects,
                                  absl::string_view attr,
                                  const DataSliceImpl& values) {
  RETURN_IF_ERROR(CheckNotFrozen());
  if (objects.is_empty_and_unknown()) {
    return absl::OkStatus();
  }
  if (objects.dtype() != arolla::GetQType<ObjectId>()) {
    return absl::FailedPreconditionError(
        "setting attribute of primitives is not allowed");
  }
  if (objects.allocation_ids().empty() &&
      !objects.allocation_ids().contains_small_allocation_id()) {
    return absl::OkStatus();
  }
  if (objects.size() != values.size()) {
    return arolla::SizeMismatchError({objects.size(), values.size()});
  }
  const auto& objects_array = objects.values<ObjectId>();
  if (objects.allocation_ids().contains_small_allocation_id()) {
    auto& source = GetMutableSmallAllocSource(attr);
    RETURN_IF_ERROR(source.Set(objects_array, values));
  }

  // Process big allocations.
  if (objects.allocation_ids().empty()) {
    return absl::OkStatus();
  }

  if (HasTooManyAllocationIds(objects.allocation_ids().size(), values.size())) {
    auto status = absl::OkStatus();
    objects_array.ForEachPresent([&, this](int64_t i, ObjectId obj) {
      if (!status.ok() || obj.IsSmallAlloc()) {
        return;
      }
      status = this->SetAttr(DataItem(obj), attr, values[i]);
    });
    return status;
  }

  const size_t update_size = objects.size() / objects.allocation_ids().size();
  for (AllocationId alloc_id : objects.allocation_ids()) {
    SourceCollection& collection = GetOrCreateSourceCollection(alloc_id, attr);
    if (!collection.mutable_dense_source) {
      const arolla::QType* qtype = values.dtype() == arolla::GetNothingQType()
                                       ? nullptr
                                       : values.dtype();
      RETURN_IF_ERROR(GetOrCreateMutableSourceInCollection(
          collection, alloc_id, attr, qtype, update_size));
    }
    if (collection.mutable_dense_source) {
      RETURN_IF_ERROR(
          collection.mutable_dense_source->Set(objects_array, values));
      continue;
    }
    RETURN_IF_ERROR(
        collection.mutable_sparse_source->Set(objects_array, values));
  }
  return absl::OkStatus();
}

absl::Status DataBagImpl::SetAttr(const DataItem& object,
                                  absl::string_view attr, DataItem value) {
  RETURN_IF_ERROR(CheckNotFrozen());
  if (!object.holds_value<ObjectId>()) {
    if (object.has_value()) {
      return absl::FailedPreconditionError(
          "setting attribute of a primitive is not allowed");
    } else {
      return absl::OkStatus();
    }
  }
  ObjectId object_id = object.value<ObjectId>();
  if (object_id.IsSmallAlloc()) {
    auto& source = GetMutableSmallAllocSource(attr);
    source.Set(object_id, value);
    return absl::OkStatus();
  }
  AllocationId alloc_id(object_id);
  SourceCollection& collection = GetOrCreateSourceCollection(alloc_id, attr);
  const arolla::QType* qtype = value.has_value() ? value.dtype() : nullptr;
  RETURN_IF_ERROR(GetOrCreateMutableSourceInCollection(
      collection, alloc_id, attr, qtype, /*update_size=*/1));
  if (collection.mutable_dense_source) {
    return collection.mutable_dense_source->Set(object_id, value);
  }
  collection.mutable_sparse_source->Set(object_id, value);
  return absl::OkStatus();
}

// ************************* List functions

class DataBagImpl::ReadOnlyListGetter {
 public:
  explicit ReadOnlyListGetter(const DataBagImpl* bag) : bag_(bag) {}

  // Returns nullptr if the list is UNSET.
  const DataList* absl_nullable operator()(ObjectId list_id) {
    AllocationId alloc_id(list_id);
    if (alloc_id != current_alloc_) {
      if (ABSL_PREDICT_FALSE(!alloc_id.IsListsAlloc())) {
        status_ = absl::FailedPreconditionError("lists expected");
        return nullptr;
      }
      lists_vec_ = bag_->GetConstListsOrNull(alloc_id);
      current_alloc_ = alloc_id;
    }
    return lists_vec_ ? (*lists_vec_)->Get(list_id.Offset()) : nullptr;
  }

  const absl::Status& status() { return status_; }

 private:
  const DataBagImpl* bag_ = nullptr;
  absl::Status status_ = absl::OkStatus();
  std::optional<AllocationId> current_alloc_;
  const std::shared_ptr<DataListVector>* lists_vec_ = nullptr;
};

class DataBagImpl::MutableListGetter {
 public:
  explicit MutableListGetter(DataBagImpl* bag, size_t update_size)
      : bag_(bag), update_size_(update_size) {}

  // Note: `touch_and_ignore=true` is used when we are not going to mutate
  // the list, but need to ensure that it exists (in particular it might be
  // present in the immutable parent). In this case the function returns nullptr
  // because we can't return a mutable link to an immutable parent.
  DataList* operator()(ObjectId list_id, bool touch_and_ignore = false) {
    AllocationId alloc_id(list_id);
    if (alloc_id != current_alloc_) {
      if (!alloc_id.IsListsAlloc()) {
        status_ = absl::FailedPreconditionError("lists expected");
        return nullptr;
      }
      if (current_alloc_.has_value() || touch_and_ignore) {
        // If there are multiple allocations, we do not know the update size per
        //   allocation. Fall back to 1 for subsequent allocations.
        // In the case of `touch_and_ignore` we also set it to 1 in order to
        //   avoid triggering sparse->dense expansion when most of the lists
        //   are not modified.
        update_size_ = 1;
      }
      lists_vec_ = &bag_->GetOrCreateMutableLists(alloc_id, update_size_);
      current_alloc_ = alloc_id;
    }
    if (touch_and_ignore) {
      lists_vec_->CreateIfUnset(list_id.Offset());
      return nullptr;
    }
    return &lists_vec_->GetMutable(list_id.Offset());
  }

  const absl::Status& status() { return status_; }

 private:
  DataBagImpl* bag_ = nullptr;
  size_t update_size_ = 1;
  absl::Status status_ = absl::OkStatus();
  std::optional<AllocationId> current_alloc_;
  DataListVector* lists_vec_ = nullptr;
};

const std::shared_ptr<DataListVector>* DataBagImpl::GetConstListsOrNull(
    AllocationId alloc_id) const {
  return GetConstListsOrNull(alloc_id, absl::HashOf(alloc_id));
}

const std::shared_ptr<DataListVector>* DataBagImpl::GetConstListsOrNull(
    AllocationId alloc_id, size_t alloc_hash) const {
  DCHECK(alloc_id.IsListsAlloc());
  DCHECK_EQ(alloc_hash, absl::HashOf(alloc_id));
  const DataBagImpl* bag = this;
  while (bag) {
    auto it = bag->lists_.find(alloc_id);
    if (it != bag->lists_.end()) {
      return &it->second;
    }
    bag = bag->parent_data_bag_.get();
  }
  return nullptr;
}

const DataList& DataBagImpl::GetFirstPresentList(ObjectId list_id,
                                                 FallbackSpan fallbacks) const {
  const DataList* result = nullptr;

  AllocationId alloc_id(list_id);
  size_t alloc_hash = absl::HashOf(alloc_id);

  if (const auto* lists = GetConstListsOrNull(alloc_id, alloc_hash);
      lists != nullptr) {
    result = (*lists)->Get(list_id.Offset());
  }

  if (result) {
    return *result;
  }
  if (fallbacks.empty()) {
    return kEmptyList;
  }

  for (const DataBagImpl* fallback : fallbacks) {
    if (const auto* lists = fallback->GetConstListsOrNull(alloc_id, alloc_hash);
        lists != nullptr) {
      result = (*lists)->Get(list_id.Offset());
      if (result) {
        break;
      }
    }
  }

  return result ? *result : kEmptyList;
}

std::vector<DataBagImpl::ReadOnlyListGetter>
DataBagImpl::CreateFallbackListGetters(FallbackSpan fallbacks) {
  std::vector<ReadOnlyListGetter> fallback_list_getters;
  fallback_list_getters.reserve(fallbacks.size());
  for (const DataBagImpl* fallback : fallbacks) {
    fallback_list_getters.emplace_back(fallback);
  }
  return fallback_list_getters;
}

const DataList& DataBagImpl::GetFirstPresentList(
    ObjectId list_id, ReadOnlyListGetter& list_getter,
    absl::Span<ReadOnlyListGetter> fallback_list_getters) const {
  if (const DataList* list = list_getter(list_id); list != nullptr) {
    return *list;
  }

  for (ReadOnlyListGetter& fallback_list_getter : fallback_list_getters) {
    if (const DataList* list = fallback_list_getter(list_id); list != nullptr) {
      return *list;
    }
  }

  return kEmptyList;
}

DataListVector& DataBagImpl::GetOrCreateMutableLists(AllocationId alloc_id,
                                                     size_t update_size) {
  DCHECK(alloc_id.IsListsAlloc());
  auto [it, inserted] = lists_.try_emplace(alloc_id);
  if (inserted) {
    const std::shared_ptr<DataListVector>* parent_lists = nullptr;
    if (parent_data_bag_ != nullptr) {
      parent_lists = parent_data_bag_->GetConstListsOrNull(alloc_id);
    }
    if (parent_lists) {
      // Create new DataListVector using *parent_lists (which is shared_ptr)
      // as a parent.
      it->second = std::make_shared<DataListVector>(*parent_lists, update_size);
    } else {
      it->second =
          std::make_shared<DataListVector>(alloc_id.Capacity(), update_size);
    }
  }
  return *it->second;
}

absl::StatusOr<arolla::DenseArray<int64_t>> DataBagImpl::GetListSize(
    const DataSliceImpl& lists, FallbackSpan fallbacks,
    bool return_zero_for_unset) const {
  if (lists.is_empty_and_unknown()) {
    return arolla::CreateEmptyDenseArray<int64_t>(lists.size());
  }
  if (lists.dtype() != arolla::GetQType<ObjectId>()) {
    return absl::FailedPreconditionError("lists expected");
  }

  ReadOnlyListGetter list_getter(this);
  arolla::OptionalValue<int64_t> value_for_missing =
      return_zero_for_unset ? 0 : arolla::OptionalValue<int64_t>();

  arolla::DenseArray<int64_t> res;

  if (fallbacks.empty()) {
    auto op = arolla::CreateDenseOp(
        [&](ObjectId list_id) -> arolla::OptionalValue<int64_t> {
          const auto* l = list_getter(list_id);
          return l ? l->size() : value_for_missing;
        });
    res = op(lists.values<ObjectId>());
  } else {
    std::vector<ReadOnlyListGetter> fallback_list_getters =
        DataBagImpl::CreateFallbackListGetters(fallbacks);
    auto op = arolla::CreateDenseOp(
        [&](ObjectId list_id) -> arolla::OptionalValue<int64_t> {
          const DataList& list = GetFirstPresentList(
              list_id, list_getter, absl::MakeSpan(fallback_list_getters));
          return (&list == &kEmptyList) ? value_for_missing : list.size();
        });
    res = op(lists.values<ObjectId>());
  }

  RETURN_IF_ERROR(list_getter.status());
  return res;
}

absl::StatusOr<DataSliceImpl> DataBagImpl::GetFromLists(
    const DataSliceImpl& lists, const arolla::DenseArray<int64_t>& indices,
    FallbackSpan fallbacks) const {
  if (lists.is_empty_and_unknown()) {
    return DataSliceImpl::CreateEmptyAndUnknownType(lists.size());
  }
  if (lists.dtype() != arolla::GetQType<ObjectId>()) {
    return absl::FailedPreconditionError("lists expected");
  }

  ReadOnlyListGetter list_getter(this);
  SliceBuilder bldr(lists.size());

  auto set_from_list = [&](int64_t offset, const DataList& list, int64_t pos) {
    if (pos < 0) {
      pos += list.size();
    }
    if (pos >= 0 && pos < list.size()) {
      bldr.InsertIfNotSetAndUpdateAllocIds(offset, list.Get(pos));
    }
    // Note: we don't return an error if `pos` is out of range.
  };

  if (fallbacks.empty()) {
    RETURN_IF_ERROR(arolla::DenseArraysForEachPresent(
        [&](int64_t offset, ObjectId list_id, int64_t pos) {
          if (const DataList* list = list_getter(list_id); list) {
            set_from_list(offset, *list, pos);
          }
        },
        lists.values<ObjectId>(), indices));
  } else {
    std::vector<ReadOnlyListGetter> fallback_list_getters =
        DataBagImpl::CreateFallbackListGetters(fallbacks);
    RETURN_IF_ERROR(arolla::DenseArraysForEachPresent(
        [&](int64_t offset, ObjectId list_id, int64_t pos) {
          const DataList& list = GetFirstPresentList(
              list_id, list_getter, absl::MakeSpan(fallback_list_getters));
          set_from_list(offset, list, pos);
        },
        lists.values<ObjectId>(), indices));
  }

  RETURN_IF_ERROR(list_getter.status());
  return std::move(bldr).Build();
}

absl::StatusOr<DataSliceImpl> DataBagImpl::PopFromLists(
    const DataSliceImpl& lists, const arolla::DenseArray<int64_t>& indices) {
  RETURN_IF_ERROR(CheckNotFrozen());
  if (lists.is_empty_and_unknown()) {
    return DataSliceImpl::CreateEmptyAndUnknownType(lists.size());
  }
  if (lists.dtype() != arolla::GetQType<ObjectId>()) {
    return absl::FailedPreconditionError("lists expected");
  }

  MutableListGetter list_getter(this, lists.size());
  SliceBuilder bldr(lists.size());

  RETURN_IF_ERROR(arolla::DenseArraysForEachPresent(
      [&](int64_t offset, ObjectId list_id, int64_t pos) {
        DataList* list = list_getter(list_id);
        if (list != nullptr) {
          if (pos < 0) {
            pos += list->size();
          }
          if (pos >= 0 && pos < list->size()) {
            bldr.InsertIfNotSetAndUpdateAllocIds(offset, list->Get(pos));
            list->Remove(pos, 1);
          }
          // Note: we don't return an error if `pos` is out of range.
        }
      },
      lists.values<ObjectId>(), indices));

  RETURN_IF_ERROR(list_getter.status());
  return std::move(bldr).Build();
}

absl::StatusOr<std::pair<DataSliceImpl, arolla::DenseArrayEdge>>
DataBagImpl::ExplodeLists(const DataSliceImpl& lists, ListRange range,
                          FallbackSpan fallbacks) const {
  if (lists.is_empty_and_unknown()) {
    ASSIGN_OR_RETURN(auto empty_edge, arolla::DenseArrayEdge::FromUniformGroups(
                                          lists.size(), 0));
    return std::make_pair(DataSliceImpl::CreateEmptyAndUnknownType(0),
                          empty_edge);
  }
  if (lists.dtype() != arolla::GetQType<ObjectId>()) {
    return absl::FailedPreconditionError("lists expected");
  }

  std::vector<const DataList*> list_ptrs(lists.size(), nullptr);
  arolla::Buffer<int64_t>::Builder split_points_bldr(lists.size() + 1);
  split_points_bldr.Set(0, 0);

  int64_t cum_size = 0;
  bool cum_size_overflow = false;

  ReadOnlyListGetter list_getter(this);
  auto process_list = [&](int64_t offset, const DataList& list) {
    if (list.size() > std::numeric_limits<int64_t>::max()) {
      cum_size_overflow = true;
      return;
    }
    int64_t range_size = std::max<int64_t>(
        0, range.CalculateTo(list.size()) - range.CalculateFrom(list.size()));
    cum_size = arolla::safe_add(cum_size, range_size, &cum_size_overflow);
    list_ptrs[offset] = &list;
  };

  if (fallbacks.empty()) {
    lists.values<ObjectId>().ForEach(
        [&](int64_t offset, bool present, ObjectId list_id) {
          if (present) {
            const DataList* list = list_getter(list_id);
            if (list) {
              process_list(offset, *list);
            }
          }
          split_points_bldr.Set(offset + 1, cum_size);
        });
  } else {
    std::vector<ReadOnlyListGetter> fallback_list_getters =
        DataBagImpl::CreateFallbackListGetters(fallbacks);

    lists.values<ObjectId>().ForEach(
        [&](int64_t offset, bool present, ObjectId list_id) {
          if (arolla::Cancelled()) [[unlikely]] {
            return;
          }
          if (present) {
            const DataList& list = GetFirstPresentList(
                list_id, list_getter, absl::MakeSpan(fallback_list_getters));
            process_list(offset, list);
          }
          split_points_bldr.Set(offset + 1, cum_size);
        });
  }
  if (cum_size_overflow) {
    return absl::InvalidArgumentError("list size can't be >= 2**63");
  }
  RETURN_IF_ERROR(arolla::CheckCancellation());
  RETURN_IF_ERROR(list_getter.status());

  arolla::Buffer<int64_t> split_points = std::move(split_points_bldr).Build();
  SliceBuilder slice_bldr(cum_size);
  for (size_t i = 0; i < lists.size(); ++i) {
    if (const DataList* list = list_ptrs[i]; list != nullptr) {
      auto [from, to] = range.Calculate(list->size());
      if (from < to) {
        list->AddToDataSlice(slice_bldr, split_points[i], from, to);
      }
    }
  }

  ASSIGN_OR_RETURN(auto edge, arolla::DenseArrayEdge::FromSplitPoints(
                                  {std::move(split_points)}));
  return std::make_pair(std::move(slice_bldr).Build(), std::move(edge));
}

absl::Status DataBagImpl::ExtendLists(
    const DataSliceImpl& lists, const DataSliceImpl& values,
    const arolla::DenseArrayEdge& values_to_lists) {
  RETURN_IF_ERROR(CheckNotFrozen());
  if (lists.is_empty_and_unknown()) {
    return absl::OkStatus();
  }
  if (lists.dtype() != arolla::GetQType<ObjectId>()) {
    return absl::FailedPreconditionError("lists expected");
  }
  ASSIGN_OR_RETURN(auto splits_edge, values_to_lists.ToSplitPointsEdge());
  absl::Span<const int64_t> split_points =
      splits_edge.edge_values().values.span();

  MutableListGetter list_getter(this, lists.size());
  bool list_size_overflow = false;

  lists.values<ObjectId>().ForEachPresent([&](int64_t i, ObjectId list_id) {
    size_t src_pos = split_points[i];
    size_t new_values_count = split_points[i + 1] - src_pos;
    DataList* list =
        list_getter(list_id, /*touch_and_ignore=*/new_values_count == 0);
    if (list == nullptr) {
      return;
    }
    size_t dst_pos = list->size();
    size_t new_size = arolla::safe_add<size_t>(list->size(), new_values_count,
                                               &list_size_overflow);
    if (list_size_overflow) {
      return;
    }
    list->Resize(new_size);
    values.VisitValues([&](const auto& values_arr) {
      using T = std::decay_t<decltype(values_arr)>::base_type;
      for (size_t offset = 0; offset < new_values_count; ++offset) {
        auto opt_v = values_arr[src_pos + offset];
        if (opt_v.present) {
          list->Set(dst_pos + offset, T(opt_v.value));
        }
      }
    });
  });
  if (list_size_overflow) {
    return absl::InvalidArgumentError("list size overflow");
  }

  return list_getter.status();
}

absl::Status DataBagImpl::ReplaceInLists(
    const DataSliceImpl& lists, ListRange range, const DataSliceImpl& values,
    const arolla::DenseArrayEdge& values_to_lists) {
  RETURN_IF_ERROR(CheckNotFrozen());
  DCHECK_EQ(values_to_lists.parent_size(), lists.size());
  DCHECK_EQ(values_to_lists.child_size(), values.size());
  if (lists.is_empty_and_unknown()) {
    return absl::OkStatus();
  }
  if (lists.dtype() != arolla::GetQType<ObjectId>()) {
    return absl::FailedPreconditionError("lists expected");
  }
  ASSIGN_OR_RETURN(auto splits_edge, values_to_lists.ToSplitPointsEdge());
  absl::Span<const int64_t> split_points =
      splits_edge.edge_values().values.span();

  MutableListGetter list_getter(this, lists.size());

  auto find_and_process_list = [&](int64_t i, ObjectId list_id,
                                   auto process_list_fn) {
    DataList* list = list_getter(list_id);
    if (ABSL_PREDICT_FALSE(list == nullptr)) {
      return;
    }
    int64_t src_pos = split_points[i];
    int64_t new_values_count = split_points[i + 1] - src_pos;
    int64_t dst_pos = RemoveAndReserveInList(*list, range, new_values_count);
    process_list_fn(*list, dst_pos, src_pos, new_values_count);
  };

  if (ABSL_PREDICT_TRUE(values.is_single_dtype())) {
    values.VisitValues([&]<typename T>(const arolla::DenseArray<T>& arr) {
      auto arr_unowned = arr.MakeUnowned();
      lists.values<ObjectId>().ForEachPresent([&](int64_t i, ObjectId list_id) {
        find_and_process_list(i, list_id,
                              [&](DataList& list, int64_t dst_pos,
                                  int64_t src_pos, int64_t count) {
                                list.SetN(dst_pos,
                                          arr_unowned.Slice(src_pos, count));
                              });
      });
    });
    return list_getter.status();
  }

  if (values.present_count() == 0) {
    lists.values<ObjectId>().ForEachPresent([&](int64_t i, ObjectId list_id) {
      find_and_process_list(
          i, list_id,
          [&](DataList& list, int64_t dst_pos, int64_t src_pos, int64_t count) {
            list.SetMissingRange(dst_pos, dst_pos + count);
          });
    });
    return list_getter.status();
  }

  lists.values<ObjectId>().ForEachPresent([&](int64_t i, ObjectId list_id) {
    find_and_process_list(
        i, list_id,
        [&](DataList& list, int64_t dst_pos, int64_t src_pos, int64_t count) {
          for (int64_t offset = 0; offset < count; ++offset) {
            list.Set(dst_pos + offset, values[src_pos + offset]);
          }
        });
  });
  return list_getter.status();
}

absl::Status DataBagImpl::SetInLists(const DataSliceImpl& lists,
                                     const arolla::DenseArray<int64_t>& indices,
                                     const DataSliceImpl& values) {
  RETURN_IF_ERROR(CheckNotFrozen());
  if (lists.size() != values.size()) {
    return absl::FailedPreconditionError("lists.size() != values.size()");
  }
  if (lists.is_empty_and_unknown()) {
    return absl::OkStatus();
  }
  if (lists.dtype() != arolla::GetQType<ObjectId>()) {
    return absl::FailedPreconditionError("lists expected");
  }

  MutableListGetter list_getter(this, lists.size());

  auto iterate_fn = [&](auto&& set_fn) {
    return arolla::DenseArraysForEachPresent(
        [&](int64_t offset, ObjectId list_id, int64_t pos) {
          DataList* list = list_getter(list_id);
          if (ABSL_PREDICT_FALSE(list == nullptr)) {
            return;
          }
          if (pos < 0) {
            pos += list->size();
          }
          if (pos >= 0 && pos < list->size()) {
            set_fn(*list, pos, offset);
          }
        },
        lists.values<ObjectId>(), indices);
  };

  if (!values.is_single_dtype()) {
    RETURN_IF_ERROR(
        iterate_fn([&](DataList& list, int64_t pos, int64_t offset) {
          list.Set(pos, values[offset]);
        }));
  } else {
    absl::Status status = absl::OkStatus();
    values.VisitValues([&](const auto& values_arr) {
      using T = std::decay_t<decltype(values_arr)>::base_type;
      absl::Status iterate_status =
          iterate_fn([&](DataList& list, int64_t pos, int64_t offset) {
            auto opt_v = values_arr[offset];
            if (opt_v.present) {
              list.Set(pos, T(opt_v.value));
            } else {
              list.SetToMissing(pos);
            }
          });
      if (!iterate_status.ok()) {
        status = iterate_status;
      }
    });
    RETURN_IF_ERROR(status);
  }

  // Note: in case of error the operation is still applied to the lists where it
  // was possible.
  return list_getter.status();
}

absl::Status DataBagImpl::RemoveInList(
    const DataSliceImpl& lists, const arolla::DenseArray<int64_t>& indices) {
  RETURN_IF_ERROR(CheckNotFrozen());
  if (lists.size() != indices.size()) {
    return absl::FailedPreconditionError("lists.size() != indices.size()");
  }
  if (lists.is_empty_and_unknown()) {
    return absl::OkStatus();
  }
  if (lists.dtype() != arolla::GetQType<ObjectId>()) {
    return absl::FailedPreconditionError("lists expected");
  }

  MutableListGetter list_getter(this, lists.size());
  RETURN_IF_ERROR(arolla::DenseArraysForEachPresent(
      [&](int64_t offset, ObjectId list_id, int64_t pos) {
        DataList* list = list_getter(list_id);
        if (ABSL_PREDICT_FALSE(list == nullptr)) {
          return;
        }
        if (pos < 0) {
          pos += list->size();
        }
        if (pos >= 0 && pos < list->size()) {
          list->Remove(pos, 1);
        }
      },
      lists.values<ObjectId>(), indices));

  // Note: in case of error the operation is still applied to the lists where it
  // was possible.
  return list_getter.status();
}

absl::Status DataBagImpl::AppendToList(const DataSliceImpl& lists,
                                       const DataSliceImpl& values) {
  RETURN_IF_ERROR(CheckNotFrozen());
  if (lists.size() != values.size()) {
    return absl::FailedPreconditionError("lists.size() != values.size()");
  }
  if (lists.is_empty_and_unknown()) {
    return absl::OkStatus();
  }
  if (lists.dtype() != arolla::GetQType<ObjectId>()) {
    return absl::FailedPreconditionError("lists expected");
  }

  MutableListGetter list_getter(this, lists.size());

  auto iterate_fn = [&](auto&& insert_fn) {
    lists.values<ObjectId>().ForEachPresent(
        [&](int64_t offset, ObjectId list_id) {
          if (DataList* list = list_getter(list_id); list != nullptr) {
            insert_fn(*list, offset);
          }
        });
  };

  if (!values.is_single_dtype()) {
    iterate_fn([&](DataList& list, int64_t offset) {
      list.Insert(list.size(), values[offset]);
    });
  } else {
    values.VisitValues([&](const auto& values_arr) {
      using T = std::decay_t<decltype(values_arr)>::base_type;
      iterate_fn([&](DataList& list, int64_t offset) {
        auto opt_v = values_arr[offset];
        if (opt_v.present) {
          list.Insert(list.size(), T(opt_v.value));
        } else {
          list.Insert(list.size(), std::optional<T>());
        }
      });
    });
  }

  // Note: in case of non-list object id present the function returns an error,
  // but the operation is still applied to all object ids that were actually
  // lists.
  return list_getter.status();
}

absl::Status DataBagImpl::RemoveInList(const DataSliceImpl& lists,
                                       ListRange range) {
  RETURN_IF_ERROR(CheckNotFrozen());
  if (lists.is_empty_and_unknown()) {
    return absl::OkStatus();
  }
  if (lists.dtype() != arolla::GetQType<ObjectId>()) {
    return absl::FailedPreconditionError("lists expected");
  }

  MutableListGetter list_getter(this, lists.size());

  lists.values<ObjectId>().ForEachPresent(
      [&](int64_t offset, ObjectId list_id) {
        DataList* list = list_getter(list_id);
        if (ABSL_PREDICT_FALSE(list == nullptr)) {
          return;
        }
        auto [from, to] = range.Calculate(list->size());
        if (to > from) {
          list->Remove(from, to - from);
        }
      });

  // Note: in case of error (i.e. if some object ids are not lists)
  // the operation is still applied to the lists where it was possible.
  return list_getter.status();
}

absl::StatusOr<DataItem> DataBagImpl::GetListSize(
    const DataItem& list, FallbackSpan fallbacks) const {
  if (!list.has_value()) {
    return DataItem();
  }
  ASSIGN_OR_RETURN(ObjectId list_id, ItemToListObjectId(list));
  return DataItem(
      static_cast<int64_t>(GetFirstPresentList(list_id, fallbacks).size()));
}

absl::StatusOr<DataItem> DataBagImpl::GetFromList(
    const DataItem& list, int64_t index, FallbackSpan fallbacks) const {
  if (!list.has_value()) {
    return DataItem();
  }
  ASSIGN_OR_RETURN(ObjectId list_id, ItemToListObjectId(list));
  const DataList& dlist = GetFirstPresentList(list_id, fallbacks);
  if (index < 0) {
    index += dlist.size();
  }
  if (index >= 0 && index < dlist.size()) {
    return dlist[index];
  }
  return DataItem();
}

absl::StatusOr<DataItem> DataBagImpl::PopFromList(const DataItem& list,
                                                  int64_t index) {
  RETURN_IF_ERROR(CheckNotFrozen());
  if (!list.has_value()) {
    return DataItem();
  }
  ASSIGN_OR_RETURN(ObjectId list_id, ItemToListObjectId(list));
  DataList& dlist =
      GetOrCreateMutableLists(AllocationId(list_id), /*update_size=*/1)
          .GetMutable(list_id.Offset());
  if (index < 0) {
    index += dlist.size();
  }
  if (index >= 0 && index < dlist.size()) {
    DataItem res = dlist[index];
    dlist.Remove(index, 1);
    return res;
  }
  return DataItem();
}

absl::StatusOr<DataSliceImpl> DataBagImpl::ExplodeList(
    const DataItem& list, ListRange range, FallbackSpan fallbacks) const {
  if (!list.has_value()) {
    return DataSliceImpl::CreateEmptyAndUnknownType(0);
  }
  ASSIGN_OR_RETURN(ObjectId list_id, ItemToListObjectId(list));
  const DataList& dlist = GetFirstPresentList(list_id, fallbacks);
  auto [from, to] = range.Calculate(dlist.size());
  if (to <= from) {
    return DataSliceImpl();
  }
  SliceBuilder bldr(to - from);
  dlist.AddToDataSlice(bldr, 0, from, to);
  return std::move(bldr).Build();
}

absl::Status DataBagImpl::SetInList(const DataItem& list, int64_t index,
                                    DataItem value) {
  RETURN_IF_ERROR(CheckNotFrozen());
  if (!list.has_value()) {
    return absl::OkStatus();
  }
  ASSIGN_OR_RETURN(ObjectId list_id, ItemToListObjectId(list));
  DataList& dlist =
      GetOrCreateMutableLists(AllocationId(list_id), /*update_size=*/1)
          .GetMutable(list_id.Offset());
  if (index < 0) {
    index += dlist.size();
  }
  if (index >= 0 && index < dlist.size()) {
    dlist.Set(index, std::move(value));
  }
  return absl::OkStatus();
}

absl::Status DataBagImpl::AppendToList(const DataItem& list, DataItem value) {
  RETURN_IF_ERROR(CheckNotFrozen());
  if (!list.has_value()) {
    return absl::OkStatus();
  }
  ASSIGN_OR_RETURN(ObjectId list_id, ItemToListObjectId(list));
  DataList& dlist =
      GetOrCreateMutableLists(AllocationId(list_id), /*update_size=*/1)
          .GetMutable(list_id.Offset());
  dlist.Insert(dlist.size(), std::move(value));
  return absl::OkStatus();
}

absl::Status DataBagImpl::ExtendList(const DataItem& list,
                                     const DataSliceImpl& values) {
  RETURN_IF_ERROR(CheckNotFrozen());
  if (!list.has_value()) {
    return absl::OkStatus();
  }
  ASSIGN_OR_RETURN(ObjectId list_id, ItemToListObjectId(list));
  DataListVector& lvec =
      GetOrCreateMutableLists(AllocationId(list_id), /*update_size=*/1);

  if (values.size() == 0) {
    lvec.CreateIfUnset(list_id.Offset());
    return absl::OkStatus();
  }

  DataList& dlist = lvec.GetMutable(list_id.Offset());
  size_t offset = dlist.size();
  if (std::numeric_limits<size_t>::max() - offset < values.size()) {
    return absl::InvalidArgumentError("list size can't be >= 2**63");
  }
  dlist.Resize(offset + values.size());
  // One `SetPresentN` call per dtype instead of one `Set` call per element.
  // Positions of other dtypes are left untouched, so this is also correct for
  // mixed-dtype `values`.
  values.VisitValues([&]<typename T>(const arolla::DenseArray<T>& arr) {
    dlist.SetPresentN(offset, arr);
  });
  return absl::OkStatus();
}

absl::Status DataBagImpl::ReplaceInList(const DataItem& list, ListRange range,
                                        const DataSliceImpl& values) {
  RETURN_IF_ERROR(CheckNotFrozen());
  if (!list.has_value()) {
    return absl::OkStatus();
  }
  ASSIGN_OR_RETURN(ObjectId list_id, ItemToListObjectId(list));
  DataList& dlist =
      GetOrCreateMutableLists(AllocationId(list_id), /*update_size=*/1)
          .GetMutable(list_id.Offset());
  int64_t from = RemoveAndReserveInList(dlist, range, values.size());
  if (!values.is_single_dtype()) {
    for (size_t i = 0; i < values.size(); ++i) {
      dlist.Set(from + i, values[i]);
    }
  } else {
    values.VisitValues([&](const auto& vec) {
      vec.ForEach([&](int64_t id, bool present, auto v) {
        using T = typename std::decay_t<decltype(vec)>::base_type;
        dlist.Set(from + id, present ? std::make_optional(T(v)) : std::nullopt);
      });
    });
  }
  return absl::OkStatus();
}

int64_t DataBagImpl::RemoveAndReserveInList(DataList& list, ListRange range,
                                            int64_t new_values_count) {
  auto [from, to] = range.Calculate(list.size());
  if (from <= to) {
    int64_t size_delta = new_values_count - (to - from);
    if (size_delta < 0) {
      list.Remove(to + size_delta, -size_delta);
    } else if (size_delta > 0) {
      list.InsertMissing(to, size_delta);
    }
  } else {
    list.InsertMissing(from, new_values_count);
  }
  return from;
}

absl::Status DataBagImpl::RemoveInList(const DataItem& list, ListRange range) {
  RETURN_IF_ERROR(CheckNotFrozen());
  if (!list.has_value()) {
    return absl::OkStatus();
  }
  ASSIGN_OR_RETURN(ObjectId list_id, ItemToListObjectId(list));
  DataList& dlist =
      GetOrCreateMutableLists(AllocationId(list_id), /*update_size=*/1)
          .GetMutable(list_id.Offset());
  auto [from, to] = range.Calculate(dlist.size());
  if (to > from) {
    dlist.Remove(from, to - from);
  }
  return absl::OkStatus();
}

// ************************* Dict functions

const std::shared_ptr<DictVector>* DataBagImpl::GetConstDictsOrNull(
    AllocationId alloc_id) const {
  DCHECK(alloc_id.IsDictsAlloc() || alloc_id.IsSchemasAlloc());
  return GetConstDictsOrNull(alloc_id, absl::HashOf(alloc_id));
}

const std::shared_ptr<DictVector>* DataBagImpl::GetConstDictsOrNull(
    AllocationId alloc_id, size_t alloc_hash) const {
  DCHECK_EQ(alloc_hash, absl::HashOf(alloc_id));
  const DataBagImpl* bag = this;
  while (bag) {
    auto it = bag->dicts_.find(alloc_id);
    if (it != bag->dicts_.end()) {
      return &it->second;
    }
    bag = bag->parent_data_bag_.get();
  }
  return nullptr;
}

DictVector& DataBagImpl::GetOrCreateMutableDicts(AllocationId alloc_id,
                                                 size_t update_size,
                                                 std::optional<size_t> size) {
  DCHECK(alloc_id.IsDictsAlloc() || alloc_id.IsSchemasAlloc());
  auto [it, inserted] = dicts_.try_emplace(alloc_id);
  if (inserted) {
    const std::shared_ptr<DictVector>* parent_dicts = nullptr;
    if (parent_data_bag_ != nullptr) {
      parent_dicts = parent_data_bag_->GetConstDictsOrNull(alloc_id);
    }
    if (parent_dicts != nullptr) {
      // Create new DictVector using *parent_dicts (which is shared_ptr)
      // as a parent.
      it->second = std::make_shared<DictVector>(*parent_dicts, update_size);
    } else {
      if (!size.has_value()) {
        size = alloc_id.Capacity();
      }
      it->second = std::make_shared<DictVector>(*size, update_size);
    }
  }
  return *it->second;
}

inline Dict& DataBagImpl::GetOrCreateMutableDict(ObjectId object_id) {
  return GetOrCreateMutableDicts(AllocationId(object_id), /*update_size=*/1)
      .GetMutable(object_id.Offset());
}

namespace {

struct DictsAllocCheckFn {
  bool operator()(AllocationId alloc_id) { return alloc_id.IsDictsAlloc(); }
};

struct SchemasAllocCheckFn {
  bool operator()(AllocationId alloc_id) { return alloc_id.IsSchemasAlloc(); }
};

}  // namespace

template <class AllocCheckFn>
class DataBagImpl::ReadOnlyDictGetter {
 public:
  explicit ReadOnlyDictGetter(const DataBagImpl* bag) : bag_(bag) {}

  // Returns reference to dict if found, otherwise returns Dict::Empty().
  const Dict& operator()(ObjectId dict_id) {
    if (const DictVector* dicts_vec = GetDictsVec(AllocationId(dict_id));
        dicts_vec != nullptr) {
      return dicts_vec->GetOrEmpty(dict_id.Offset());
    }
    return Dict::Empty();
  }

  // Returns pointer to dict if found and non-empty, otherwise returns nullptr.
  // Used for fallbacks because GetOrEmpty returns in-array empty Dicts.
  const Dict* absl_nullable GetOrNull(ObjectId dict_id) {
    if (const DictVector* dicts_vec = GetDictsVec(AllocationId(dict_id));
        dicts_vec != nullptr) {
      return dicts_vec->Get(dict_id.Offset());
    }
    return nullptr;
  }

  const absl::Status& status() { return status_; }

 private:
  // Caches the DictVector pointer for the current allocation across lookups.
  const DictVector* absl_nullable GetDictsVec(AllocationId alloc_id) {
    if (alloc_id != current_alloc_) {
      if (ABSL_PREDICT_FALSE(!alloc_check_(alloc_id))) {
        status_ = absl::FailedPreconditionError("dicts expected");
        return nullptr;
      }
      const auto* dicts = bag_->GetConstDictsOrNull(alloc_id);
      dicts_vec_ = dicts != nullptr ? dicts->get() : nullptr;
      current_alloc_ = alloc_id;
    }
    return dicts_vec_;
  }

  const DataBagImpl* bag_ = nullptr;
  AllocCheckFn alloc_check_;
  absl::Status status_ = absl::OkStatus();
  std::optional<AllocationId> current_alloc_;
  const DictVector* dicts_vec_ = nullptr;
};

template <class AllocCheckFn>
class DataBagImpl::MutableDictGetter {
 public:
  explicit MutableDictGetter(DataBagImpl* bag, size_t update_size)
      : bag_(bag), update_size_(update_size) {}

  Dict* operator()(ObjectId dict_id) {
    AllocationId alloc_id(dict_id);
    if (alloc_id != current_alloc_) {
      if (!alloc_check_(alloc_id)) {
        status_ = absl::FailedPreconditionError("dicts expected");
        return nullptr;
      }
      if (current_alloc_.has_value()) {
        // If there are multiple allocations, we do not know the update size per
        // allocation. Fall back to 1 for subsequent allocations.
        update_size_ = 1;
      }
      dicts_vec_ = &bag_->GetOrCreateMutableDicts(alloc_id, update_size_);
      current_alloc_ = alloc_id;
    }
    return &dicts_vec_->GetMutable(dict_id.Offset());
  }

  const absl::Status& status() { return status_; }

 private:
  DataBagImpl* bag_ = nullptr;
  size_t update_size_ = 1;
  AllocCheckFn alloc_check_;
  absl::Status status_ = absl::OkStatus();
  std::optional<AllocationId> current_alloc_;
  DictVector* dicts_vec_ = nullptr;
};

template <bool kReturnValues>
absl::StatusOr<std::pair<DataSliceImpl, arolla::DenseArrayEdge>>
DataBagImpl::GetDictKeysOrValues(const DataSliceImpl& dicts,
                                 FallbackSpan fallbacks) const {
  if (dicts.is_empty_and_unknown()) {
    ASSIGN_OR_RETURN(auto empty_edge, arolla::DenseArrayEdge::FromUniformGroups(
                                          dicts.size(), 0));
    return std::make_pair(DataSliceImpl::CreateEmptyAndUnknownType(0),
                          empty_edge);
  }
  if (dicts.dtype() != arolla::GetQType<ObjectId>()) {
    return absl::FailedPreconditionError("dicts expected");
  }

  ReadOnlyDictGetter<DictsAllocCheckFn> dict_getter(this);
  std::vector<ReadOnlyDictGetter<DictsAllocCheckFn>> dict_fallback_getters;
  dict_fallback_getters.reserve(fallbacks.size());
  for (const DataBagImpl* fallback : fallbacks) {
    dict_fallback_getters.emplace_back(fallback);
  }
  std::vector<std::vector<DataItem>> results(dicts.size());
  std::vector<int64_t> split_points{0};
  split_points.reserve(dicts.size() + 1);

  std::vector<const Dict*> fallback_dicts;
  fallback_dicts.reserve(fallbacks.size());

  dicts.values<ObjectId>().ForEach(
      [&](int64_t offset, bool present, ObjectId dict_id) {
        if (!present) {
          split_points.push_back(split_points.back());
          return;
        }
        std::vector<DataItem>& res_vec = results[offset];
        const Dict& dict = dict_getter(dict_id);
        if (!fallbacks.empty()) {
          fallback_dicts.clear();
          for (auto& fallback_getter : dict_fallback_getters) {
            if (const Dict* fb_dict = fallback_getter.GetOrNull(dict_id);
                fb_dict != nullptr) {
              fallback_dicts.push_back(fb_dict);
            }
          }
        }
        if constexpr (kReturnValues) {
          res_vec = dict.GetSortedByKeyValues(fallback_dicts);
        } else {
          res_vec = dict.GetSortedKeys(fallback_dicts);
        }
        split_points.push_back(split_points.back() + res_vec.size());
      });
  RETURN_IF_ERROR(dict_getter.status());

  SliceBuilder bldr(split_points.back());
  for (size_t i = 0; i < results.size(); ++i) {
    const auto& res_vec = results[i];
    for (size_t j = 0; j < res_vec.size(); ++j) {
      bldr.InsertIfNotSetAndUpdateAllocIds(split_points[i] + j, res_vec[j]);
    }
  }

  auto split_points_buf =
      arolla::Buffer<int64_t>::Create(std::move(split_points));
  ASSIGN_OR_RETURN(auto edge, arolla::DenseArrayEdge::FromSplitPoints(
                                  {std::move(split_points_buf)}));
  return std::make_pair(std::move(bldr).Build(), std::move(edge));
}

absl::StatusOr<std::pair<DataSliceImpl, arolla::DenseArrayEdge>>
DataBagImpl::GetDictKeys(const DataSliceImpl& dicts,
                         FallbackSpan fallbacks) const {
  return GetDictKeysOrValues</*kReturnValues=*/false>(dicts, fallbacks);
}

absl::StatusOr<std::pair<DataSliceImpl, arolla::DenseArrayEdge>>
DataBagImpl::GetDictValues(const DataSliceImpl& dicts,
                           FallbackSpan fallbacks) const {
  return GetDictKeysOrValues</*kReturnValues=*/true>(dicts, fallbacks);
}

absl::StatusOr<DataSliceImpl> DataBagImpl::GetDictSize(
    const DataSliceImpl& dicts, FallbackSpan fallbacks) const {
  if (dicts.is_empty_and_unknown()) {
    return DataSliceImpl::CreateEmptyAndUnknownType(dicts.size());
  }
  if (dicts.dtype() != arolla::GetQType<ObjectId>()) {
    return absl::FailedPreconditionError("dicts expected");
  }

  ReadOnlyDictGetter<DictsAllocCheckFn> dict_getter(this);
  std::vector<ReadOnlyDictGetter<DictsAllocCheckFn>> dict_fallback_getters;
  dict_fallback_getters.reserve(fallbacks.size());
  for (const DataBagImpl* fallback : fallbacks) {
    dict_fallback_getters.emplace_back(fallback);
  }

  arolla::DenseArray<int64_t> sizes;

  if (fallbacks.empty()) {
    sizes = arolla::CreateDenseOp([&](ObjectId dict_id) -> int64_t {
      return dict_getter(dict_id).GetSizeNoFallbacks();
    })(dicts.values<ObjectId>());
  } else {
    std::vector<const Dict*> fallback_dicts;
    fallback_dicts.reserve(fallbacks.size());
    sizes = arolla::CreateDenseOp([&](ObjectId dict_id) -> int64_t {
      fallback_dicts.clear();
      for (auto& fallback_getter : dict_fallback_getters) {
        if (const Dict* fb_dict = fallback_getter.GetOrNull(dict_id);
            fb_dict != nullptr) {
          fallback_dicts.push_back(fb_dict);
        }
      }
      const Dict& dict = dict_getter(dict_id);
      if (fallback_dicts.empty()) {
        return dict.GetSizeNoFallbacks();
      } else if (dict.GetSizeNoFallbacks() == 0 && fallback_dicts.size() == 1) {
        return fallback_dicts[0]->GetSizeNoFallbacks();
      } else {
        return dict.GetKeys(fallback_dicts).size();
      }
    })(dicts.values<ObjectId>());
  }

  RETURN_IF_ERROR(dict_getter.status());
  return DataSliceImpl::Create(std::move(sizes));
}

template <class AllocCheckFn>
absl::Status DataBagImpl::GetFromDictNoFallback(
    const arolla::DenseArray<ObjectId>& dicts, const DataSliceImpl& keys,
    SliceBuilder& bldr) const {
  if (dicts.size() != keys.size()) {
    return absl::InvalidArgumentError(
        absl::StrFormat("dicts and keys sizes don't match: %d vs %d",
                        dicts.size(), keys.size()));
  }

  ReadOnlyDictGetter<AllocCheckFn> dict_getter(this);

  if (keys.is_mixed_dtype()) {
    dicts.ForEachPresent([&](int64_t offset, ObjectId dict_id) {
      if (bldr.IsSet(offset)) {
        return;
      }
      if (auto val = dict_getter(dict_id).Get(keys[offset]); val.has_value()) {
        bldr.InsertGuaranteedNotSetAndUpdateAllocIds(offset, *val);
      }
    });
  } else {
    absl::Status status = absl::OkStatus();
    keys.VisitValues([&](const auto& vec) {
      using T = typename std::decay_t<decltype(vec)>::base_type;
      status = arolla::DenseArraysForEachPresent(
          [&](int64_t offset, ObjectId dict_id, arolla::view_type_t<T> key) {
            if (bldr.IsSet(offset)) {
              return;
            }
            if (auto val = dict_getter(dict_id).Get(DataItem::View<T>{key});
                val.has_value()) {
              bldr.InsertGuaranteedNotSetAndUpdateAllocIds(offset, *val);
            }
          },
          dicts, vec);
    });
    RETURN_IF_ERROR(status);
  }

  return dict_getter.status();
}

template <class AllocCheckFn>
absl::Status DataBagImpl::GetFromDictNoFallback(
    const arolla::DenseArray<ObjectId>& dicts, const DataItem& keys,
    SliceBuilder& bldr) const {
  ReadOnlyDictGetter<AllocCheckFn> dict_getter(this);

  keys.VisitValue([&](const auto& val) {
    using T = typename std::decay_t<decltype(val)>;
    dicts.ForEachPresent([&](int64_t offset, ObjectId dict_id) {
      if (bldr.IsSet(offset)) {
        return;
      }
      bldr.InsertGuaranteedNotSetAndUpdateAllocIds(
          offset, dict_getter(dict_id).Get(DataItem::View<T>{val}));
    });
  });

  return dict_getter.status();
}

template <class AllocCheckFn, class DataSliceImplT>
inline absl::StatusOr<DataSliceImpl> DataBagImpl::GetFromDictImpl(
    const DataSliceImpl& dicts, const DataSliceImplT& keys,
    FallbackSpan fallbacks) const {
  const auto& dict_objects = dicts.values<ObjectId>();
  SliceBuilder bldr(dicts.size());
  RETURN_IF_ERROR(
      GetFromDictNoFallback<AllocCheckFn>(dict_objects, keys, bldr));
  for (const DataBagImpl* fallback : fallbacks) {
    if (bldr.is_finalized()) {
      break;
    }
    RETURN_IF_ERROR(arolla::CheckCancellation());
    RETURN_IF_ERROR(fallback->GetFromDictNoFallback<AllocCheckFn>(dict_objects,
                                                                  keys, bldr));
  }
  return std::move(bldr).Build();
}

absl::StatusOr<DataSliceImpl> DataBagImpl::GetFromDict(
    const DataSliceImpl& dicts, const DataSliceImpl& keys,
    FallbackSpan fallbacks) const {
  if (dicts.is_empty_and_unknown()) {
    return DataSliceImpl::CreateEmptyAndUnknownType(dicts.size());
  }
  if (dicts.dtype() != arolla::GetQType<ObjectId>()) {
    return absl::FailedPreconditionError("dicts expected");
  }

  return GetFromDictImpl<DictsAllocCheckFn>(dicts, keys, fallbacks);
}

absl::Status DataBagImpl::SetInDict(const DataSliceImpl& dicts,
                                    const DataSliceImpl& keys,
                                    const DataSliceImpl& values) {
  RETURN_IF_ERROR(CheckNotFrozen());
  if (dicts.size() != keys.size()) {
    return absl::InvalidArgumentError(
        absl::StrFormat("dicts and keys sizes don't match: %d vs %d",
                        dicts.size(), keys.size()));
  }
  if (dicts.is_empty_and_unknown()) {
    return absl::OkStatus();
  }
  if (dicts.dtype() != arolla::GetQType<ObjectId>()) {
    return absl::FailedPreconditionError("dicts expected");
  }
  const arolla::QType* unsupported_key_type = nullptr;
  keys.VisitValues([&]<typename T>(const arolla::DenseArray<T>&) {
    if (Dict::IsUnsupportedKeyType<T>()) {
      unsupported_key_type = arolla::GetQType<T>();
    }
  });
  if (unsupported_key_type) {
    return absl::InvalidArgumentError(
        absl::StrCat("invalid key type: ", unsupported_key_type->name()));
  }

  MutableDictGetter<DictsAllocCheckFn> dict_getter(this, dicts.size());

  if (keys.is_mixed_dtype()) {
    dicts.values<ObjectId>().ForEachPresent(
        [&](int64_t offset, ObjectId dict_id) {
          Dict* dict = dict_getter(dict_id);
          if (ABSL_PREDICT_FALSE(dict == nullptr)) {
            return;
          }
          dict->Set(keys[offset], values[offset]);
        });
  } else if (!values.is_single_dtype()) {
    keys.VisitValues([&](const auto& vec) {
      using T = typename std::decay_t<decltype(vec)>::base_type;
      dicts.values<ObjectId>().ForEachPresent(
          [&](int64_t offset, ObjectId dict_id) {
            if (auto opt_key = vec[offset]; opt_key.present) {
              Dict* dict = dict_getter(dict_id);
              if (ABSL_PREDICT_FALSE(dict == nullptr)) {
                return;
              }
              dict->Set(DataItem::View<T>{opt_key.value}, values[offset]);
            }
          });
    });
  } else {
    absl::Status status = absl::OkStatus();
    values.VisitValues([&](const auto& values_vec) {
      using ValueT = typename std::decay_t<decltype(values_vec)>::base_type;
      using ValueView = arolla::view_type_t<ValueT>;
      keys.VisitValues([&](const auto& keys_vec) {
        using KeyT = typename std::decay_t<decltype(keys_vec)>::base_type;
        using KeyView = arolla::view_type_t<KeyT>;
        status = arolla::DenseArraysForEachPresent(
            [&](int64_t /*id*/, ObjectId dict_id, KeyView key,
                arolla::OptionalValue<ValueView> value) {
              Dict* dict = dict_getter(dict_id);
              if (ABSL_PREDICT_FALSE(dict == nullptr)) {
                return;
              }
              dict->Set(
                  DataItem::View<KeyT>{key},
                  value.present ? DataItem(ValueT(value.value)) : DataItem());
            },
            dicts.values<ObjectId>(), keys_vec, values_vec);
      });
    });
    RETURN_IF_ERROR(status);
  }

  return dict_getter.status();
}

absl::Status DataBagImpl::ClearDict(const DataSliceImpl& dicts) {
  RETURN_IF_ERROR(CheckNotFrozen());
  if (dicts.is_empty_and_unknown()) {
    return absl::OkStatus();
  }
  if (dicts.dtype() != arolla::GetQType<ObjectId>()) {
    return absl::FailedPreconditionError("dicts expected");
  }

  MutableDictGetter<DictsAllocCheckFn> dict_getter(this, dicts.size());
  dicts.values<ObjectId>().ForEachPresent(
      [&](int64_t offset, ObjectId dict_id) {
        Dict* dict = dict_getter(dict_id);
        if (ABSL_PREDICT_FALSE(dict == nullptr)) {
          return;
        }
        dict->Clear();
      });

  return dict_getter.status();
}

namespace {

void UpdateFilterKeysWithPresentValues(std::vector<DataItem>& keys,
                                       const std::vector<DataItem>& values) {
  DCHECK_EQ(keys.size(), values.size());
  int64_t keys_count = 0;
  for (size_t i = 0; i < keys.size(); ++i) {
    if (values[i].has_value()) {
      if (i != keys_count) {
        keys[keys_count] = std::move(keys[i]);
      }
      ++keys_count;
    }
  }
  keys.resize(keys_count);
}

}  // namespace

template <bool kReturnValues, bool kKeysWithPresentValues>
std::vector<DataItem> DataBagImpl::GetDictKeysOrValuesAsVector(
    ObjectId dict_id, FallbackSpan fallbacks) const {
  static_assert(
      !(kReturnValues && kKeysWithPresentValues),
      "kKeysWithPresentValues is only supported with kReturnValues=false");
  AllocationId alloc_id(dict_id);

  const std::shared_ptr<DictVector>* main_dicts = GetConstDictsOrNull(alloc_id);
  while (main_dicts == nullptr && !fallbacks.empty()) {
    main_dicts = fallbacks[0]->GetConstDictsOrNull(alloc_id);
    fallbacks.remove_prefix(1);
  }

  if (main_dicts == nullptr) {
    return {};
  }

  const Dict& dict = (*main_dicts)->GetOrEmpty(dict_id.Offset());
  if (fallbacks.empty()) {
    if constexpr (kReturnValues) {
      return dict.GetValues();
    } else if constexpr (kKeysWithPresentValues) {
      // GetKeys and GetValues are guaranteed to be in the same order.
      auto keys = dict.GetKeys();
      auto values = dict.GetValues();
      UpdateFilterKeysWithPresentValues(keys, values);
      return keys;
    } else {
      return dict.GetKeys();
    }
  }

  absl::InlinedVector<const Dict*, 1> fallback_dicts;
  for (const DataBagImpl* fallback : fallbacks) {
    const std::shared_ptr<DictVector>* fb_dicts =
        fallback->GetConstDictsOrNull(alloc_id);
    if (fb_dicts != nullptr) {
      if (const Dict* fb_dict = (*fb_dicts)->Get(dict_id.Offset());
          fb_dict != nullptr) {
        fallback_dicts.push_back(fb_dict);
      }
    }
  }
  if constexpr (kReturnValues) {
    return dict.GetValues(fallback_dicts);
  } else if constexpr (kKeysWithPresentValues) {
    auto keys = dict.GetKeys(fallback_dicts);
    auto values = dict.GetValues(fallback_dicts);
    UpdateFilterKeysWithPresentValues(keys, values);
    return keys;
  } else {
    return dict.GetKeys(fallback_dicts);
  }
}

template <bool kReturnValues>
absl::StatusOr<std::pair<DataSliceImpl, arolla::DenseArrayEdge>>
DataBagImpl::GetDictKeysOrValues(const DataItem& dict,
                                 FallbackSpan fallbacks) const {
  if (!dict.has_value()) {
    ASSIGN_OR_RETURN(auto empty_edge,
                     arolla::DenseArrayEdge::FromUniformGroups(1, 0));
    return std::make_pair(DataSliceImpl::CreateEmptyAndUnknownType(0),
                          empty_edge);
  }
  ASSIGN_OR_RETURN(ObjectId dict_id, ItemToDictObjectId(dict));
  auto results = GetDictKeysOrValuesAsVector<kReturnValues>(dict_id, fallbacks);
  ASSIGN_OR_RETURN(
      auto edge, arolla::DenseArrayEdge::FromUniformGroups(1, results.size()));
  return std::pair<DataSliceImpl, arolla::DenseArrayEdge>{
      DataSliceImpl::Create(std::move(results)), std::move(edge)};
}

absl::StatusOr<std::pair<DataSliceImpl, arolla::DenseArrayEdge>>
DataBagImpl::GetDictKeys(const DataItem& dict, FallbackSpan fallbacks) const {
  return GetDictKeysOrValues</*kReturnValues=*/false>(dict, fallbacks);
}

absl::StatusOr<std::pair<DataSliceImpl, arolla::DenseArrayEdge>>
DataBagImpl::GetDictValues(const DataItem& dict, FallbackSpan fallbacks) const {
  return GetDictKeysOrValues</*kReturnValues=*/true>(dict, fallbacks);
}

absl::StatusOr<DataItem> DataBagImpl::GetDictSize(
    const DataItem& dict, FallbackSpan fallbacks) const {
  if (!dict.has_value()) {
    return DataItem();
  }
  ASSIGN_OR_RETURN(ObjectId dict_id, ItemToDictObjectId(dict));
  size_t size;
  if (fallbacks.empty()) {
    const std::shared_ptr<DictVector>* dicts =
        GetConstDictsOrNull(AllocationId(dict_id));
    size =
        dicts ? (*dicts)->GetOrEmpty(dict_id.Offset()).GetSizeNoFallbacks() : 0;
  } else {
    size =
        GetDictKeysOrValuesAsVector</*kReturnValues=*/false>(dict_id, fallbacks)
            .size();
  }
  return DataItem(static_cast<int64_t>(size));
}

template <typename Key>
ABSL_ATTRIBUTE_ALWAYS_INLINE const DataItem* absl_nullable
DataBagImpl::GetFromDictObject(ObjectId dict_id, const Key& key) const {
  AllocationId alloc_id(dict_id);
  if (const auto* dicts = GetConstDictsOrNull(alloc_id); dicts != nullptr) {
    if (auto res = (*dicts)->GetOrEmpty(dict_id.Offset()).Get(key);
        res.has_value()) {
      return &res->get();
    }
  }
  return nullptr;
}

template <typename Key>
ABSL_ATTRIBUTE_ALWAYS_INLINE const DataItem* absl_nullable
DataBagImpl::GetFromDictObjectWithFallbacks(ObjectId dict_id, const Key& key,
                                            FallbackSpan fallbacks) const {
  // Check fallbacks.empty() before the lookup to avoid spilling fallback state
  // to the stack on the common no-fallback path.
  if (ABSL_PREDICT_TRUE(fallbacks.empty())) {
    return GetFromDictObject(dict_id, key);
  }
  if (const DataItem* res = GetFromDictObject(dict_id, key); res != nullptr) {
    return res;
  }
  AllocationId alloc_id(dict_id);
  size_t alloc_hash = absl::HashOf(alloc_id);
  int64_t offset = dict_id.Offset();
  for (const DataBagImpl* fallback : fallbacks) {
    if (const auto* dicts = fallback->GetConstDictsOrNull(alloc_id, alloc_hash);
        dicts != nullptr) {
      if (auto res = (*dicts)->GetOrEmpty(offset).Get(key); res.has_value()) {
        return &res->get();
      }
    }
  }
  return nullptr;
}

absl::StatusOr<DataItem> DataBagImpl::GetFromDict(
    const DataItem& dict, const DataItem& key, FallbackSpan fallbacks) const {
  if (!dict.has_value()) {
    return DataItem();
  }
  ASSIGN_OR_RETURN(ObjectId dict_id, ItemToDictObjectId(dict));
  if (const DataItem* res =
          GetFromDictObjectWithFallbacks(dict_id, key, fallbacks);
      res != nullptr) {
    return *res;
  }
  return DataItem();
}

absl::Status DataBagImpl::SetInDict(const DataItem& dict, const DataItem& key,
                                    const DataItem& value) {
  RETURN_IF_ERROR(CheckNotFrozen());
  if (!dict.has_value()) {
    return absl::OkStatus();
  }
  ASSIGN_OR_RETURN(ObjectId dict_id, ItemToDictObjectId(dict));
  if (Dict::IsUnsupportedDataItemKeyType(key)) {
    return absl::InvalidArgumentError(
        absl::StrCat("invalid key type: ", key.dtype()->name()));
  }
  GetOrCreateMutableDict(dict_id).Set(key, value);
  return absl::OkStatus();
}

absl::Status DataBagImpl::ClearDict(const DataItem& dict) {
  RETURN_IF_ERROR(CheckNotFrozen());
  if (!dict.has_value()) {
    return absl::OkStatus();
  }
  ASSIGN_OR_RETURN(ObjectId dict_id, ItemToDictObjectId(dict));
  GetOrCreateMutableDict(dict_id).Clear();
  return absl::OkStatus();
}

// ************************* Schema functions

namespace {

// Converts a vector of Text DataItems (attr names) to a DataSliceImpl.
static DataSliceImpl SchemaAttrsVectorToSlice(
    const std::vector<DataItem>& keys) {
  if (keys.empty()) {
    return DataSliceImpl::Create(
        arolla::CreateEmptyDenseArray<arolla::Text>(/*size=*/0));
  }
  auto keys_array = arolla::DenseArrayBuilder<arolla::Text>(keys.size());
  for (size_t i = 0; i < keys.size(); ++i) {
    DCHECK(keys[i].holds_value<arolla::Text>());
    keys_array.Add(i, keys[i].value<arolla::Text>());
  }
  return DataSliceImpl::Create(std::move(keys_array).Build());
}

}  // namespace

absl::StatusOr<DataSliceImpl> DataBagImpl::GetSchemaAttrs(
    const DataItem& schema_item, FallbackSpan fallbacks) const {
  ASSIGN_OR_RETURN(auto keys,
                   GetSchemaAttrsAsVector(schema_item, fallbacks,
                                          /*filter_removed=*/false));
  return SchemaAttrsVectorToSlice(keys);
}

absl::StatusOr<DataSliceImpl> DataBagImpl::GetPresentSchemaAttrs(
    const DataItem& schema_item, FallbackSpan fallbacks) const {
  ASSIGN_OR_RETURN(auto keys,
                   GetSchemaAttrsAsVector(schema_item, fallbacks,
                                          /*filter_removed=*/true));
  return SchemaAttrsVectorToSlice(keys);
}

absl::StatusOr<std::vector<DataItem>> DataBagImpl::GetSchemaAttrsAsVector(
    const DataItem& schema_item, FallbackSpan fallbacks,
    bool filter_removed) const {
  if (!schema_item.holds_value<ObjectId>()) {
    if (!schema_item.has_value()) {
      return std::vector<DataItem>();
    }
    return InvalidSchemaObjectId(schema_item);
  }
  ASSIGN_OR_RETURN(ObjectId schema_id, ItemToSchemaObjectId(schema_item));
  if (schema_id.IsSmallAlloc()) {
    // For small alloc schemas, attribute names and values are stored in a Dict.
    if (filter_removed) {
      return GetDictKeysOrValuesAsVector</*kReturnValues=*/false,
                                         /*kKeysWithPresentValues=*/true>(
          schema_id, fallbacks);
    }
    return GetDictKeysOrValuesAsVector</*kReturnValues=*/false>(schema_id,
                                                                fallbacks);
  }
  // For big alloc schemas, attribute names are shared across the allocation
  // (stored in the Dict at offset 0). Attribute values are stored as regular
  // entity attributes per schema object.
  auto attr_names = GetDictKeysOrValuesAsVector</*kReturnValues=*/false>(
      AllocationId(schema_id).ObjectByOffset(0), fallbacks);
  std::vector<DataItem> result;
  result.reserve(attr_names.size());
  for (const auto& attr_name : attr_names) {
    DCHECK(attr_name.holds_value<arolla::Text>());
    auto attr_schema = GetAttrWithRemoved(
        schema_id, attr_name.value<arolla::Text>(), fallbacks);
    if (attr_schema.has_value() &&
        (!filter_removed || attr_schema->has_value())) {
      result.push_back(attr_name);
    }
  }
  return result;
}

std::vector<DataItem> DataBagImpl::GetSchemaAttrsForBigAllocationAsVector(
    const AllocationId& alloc_id, FallbackSpan fallbacks) const {
  DCHECK(!alloc_id.IsSmall());
  return GetDictKeysOrValuesAsVector</*kReturnValues=*/false>(
      alloc_id.ObjectByOffset(0), fallbacks);
}

absl::StatusOr<DataItem> DataBagImpl::GetSchemaAttr(
    const DataItem& schema_item, absl::string_view attr,
    FallbackSpan fallbacks) const {
  if (!schema_item.has_value()) {
    return DataItem();
  }
  ASSIGN_OR_RETURN(
      std::optional<DataItem> res,
      GetSchemaAttrAllowMissingWithRemoved(schema_item, attr, fallbacks));
  if (!res.has_value() || !res->has_value()) {
    ASSIGN_OR_RETURN(std::optional<DataItem> is_list,
                     GetSchemaAttrAllowMissingWithRemoved(
                         schema_item, schema::kListItemsSchemaAttr, fallbacks));
    if (is_list.has_value()) {
      return absl::InvalidArgumentError(absl::StrCat(
          "cannot get attribute from list. Perhaps you want to get attribute "
          "from list items but forgot to explode the list. For example, ds[:].",
          attr));
    }
    return absl::InvalidArgumentError(absl::StrCat(
        "the attribute '", attr,
        "' is missing on the schema.\n\nIf it is not a typo, perhaps ignore "
        "the schema when getting the attribute. For example, ds.maybe('",
        attr, "')"));
  }
  return std::move(*res);
}

absl::StatusOr<std::optional<DataItem>>
DataBagImpl::GetSchemaAttrAllowMissingWithRemoved(
    const DataItem& schema_item, absl::string_view attr,
    FallbackSpan fallbacks) const {
  if (!schema_item.holds_value<ObjectId>()) {
    if (!schema_item.has_value()) {
      return std::nullopt;
    }
    return InvalidSchemaObjectId(schema_item);
  }
  ASSIGN_OR_RETURN(ObjectId schema_id, ItemToSchemaObjectId(schema_item));
  if (schema_id.IsSmallAlloc()) {
    if (const DataItem* res = GetFromDictObjectWithFallbacks(
            schema_id, DataItem::View<arolla::Text>(attr), fallbacks);
        res != nullptr) {
      return *res;
    }
    return std::nullopt;
  }
  return GetAttrWithRemoved(schema_id, attr, fallbacks);
}

absl::StatusOr<DataSliceImpl> DataBagImpl::GetSchemaAttr(
    const DataSliceImpl& schema_slice, absl::string_view attr,
    FallbackSpan fallbacks) const {
  ASSIGN_OR_RETURN(auto result,
                   GetSchemaAttrAllowMissing(schema_slice, attr, fallbacks));
  if (result.present_count() != schema_slice.present_count()) {
    std::optional<int64_t> first_missing_schema_index;
    RETURN_IF_ERROR(arolla::DenseArraysForEachPresent(
        [&first_missing_schema_index](
            int64_t index, DataItem schema_item,
            arolla::OptionalValue<DataItem> schema_attr) {
          if (!schema_attr.present) {
            first_missing_schema_index = index;
          }
        },
        schema_slice.AsDataItemDenseArray(), result.AsDataItemDenseArray()));
    DCHECK(first_missing_schema_index.has_value());
    return absl::InvalidArgumentError(absl::StrCat(
        "the attribute '", attr,
        "' is missing for at least one object at ds.flatten().S[",
        *first_missing_schema_index, "]\n\n",
        "If it is not a typo, perhaps ignore "
        "the schema when getting the attribute. For example, ds.maybe('",
        attr, "')"));
  }
  return result;
}

absl::StatusOr<DataSliceImpl> DataBagImpl::GetSchemaAttrAllowMissing(
    const DataSliceImpl& schema_slice, absl::string_view attr,
    FallbackSpan fallbacks) const {
  if (schema_slice.is_empty_and_unknown()) {
    return DataSliceImpl::CreateEmptyAndUnknownType(schema_slice.size());
  }
  if (schema_slice.dtype() != arolla::GetQType<ObjectId>()) {
    return absl::InvalidArgumentError(absl::StrFormat(
        "cannot get schema attribute of a non-schema slice %v", schema_slice));
  }
  const AllocationIdSet& alloc_ids = schema_slice.allocation_ids();
  std::optional<DataSliceImpl> big_alloc_result;
  if (!alloc_ids.empty()) {
    if (!alloc_ids.contains_small_allocation_id()) {
      return GetAttrWithRemoved(schema_slice, attr, fallbacks);
    } else {
      ASSIGN_OR_RETURN(big_alloc_result,
                       GetAttrWithRemoved(WithoutSmallAllocs(schema_slice),
                                          attr, fallbacks));
    }
  }
  // For small allocations, we store the schema attribute values directly in the
  // dict.
  // TODO: we may consider to change that for a few reasons
  // (including code simplicity).
  SliceBuilder result_builder(schema_slice.size());
  if (big_alloc_result.has_value()) {
    big_alloc_result->VisitValues(
        [&]<class T>(const arolla::DenseArray<T>& arr) {
          result_builder.InsertIfNotSet<T>(arr.bitmap, arolla::bitmap::Bitmap(),
                                           arr.values);
        });
    result_builder.GetMutableAllocationIds().Insert(
        big_alloc_result->allocation_ids());
    const auto& types = big_alloc_result->types_buffer().id_to_typeidx;
    if (types.size() == schema_slice.size()) {
      schema_slice.values<ObjectId>().ForEachPresent(
          [&](int64_t id, ObjectId v) {
            if (!v.IsSmallAlloc() && types[id] == TypesBuffer::kRemoved) {
              result_builder.InsertIfNotSet(id, std::nullopt);
            }
          });
    } else {
      schema_slice.values<ObjectId>().ForEachPresent(
          [&](int64_t id, ObjectId v) {
            if (!v.IsSmallAlloc()) {
              result_builder.InsertIfNotSet(id, std::nullopt);
            }
          });
    }
  }
  absl::Status status = absl::OkStatus();
  std::optional<ObjectId> last_schema_id;
  std::optional<DataItem> attr_value;
  schema_slice.values<ObjectId>().ForEachPresent(
      [&](int64_t offset, ObjectId schema_id) {
        if (!status.ok()) {
          return;
        }
        if (!schema_id.IsSmallAlloc()) {
          return;
        }
        if (schema_id != last_schema_id) {
          last_schema_id = schema_id;
          absl::StatusOr<std::optional<DataItem>> attr_value_or =
              GetSchemaAttrAllowMissingWithRemoved(DataItem(schema_id), attr,
                                                   fallbacks);
          if (!attr_value_or.ok()) {
            status = attr_value_or.status();
            return;
          }
          attr_value = std::move(*attr_value_or);
        }
        if (attr_value.has_value()) {
          result_builder.InsertIfNotSetAndUpdateAllocIds(offset, *attr_value);
        }
      });
  RETURN_IF_ERROR(std::move(status));
  return std::move(result_builder).Build();
}

namespace {

absl::Status InvalidLhsSetSchemaAttrError(const DataSliceImpl& not_a_schema) {
  return absl::InvalidArgumentError(absl::StrFormat(
      "cannot set schema attribute of a non-schema slice %v", not_a_schema));
}

absl::Status InvalidRhsSetSchemaAttrError(const DataSliceImpl& not_a_schema) {
  return absl::InvalidArgumentError(absl::StrFormat(
      "cannot set a non-schema slice %v as a schema attribute", not_a_schema));
}

}  // namespace

absl::Status DataBagImpl::SetSchemaAttr(const DataItem& schema_item,
                                        absl::string_view attr,
                                        const DataItem& value) {
  RETURN_IF_ERROR(CheckNotFrozen());
  if (!schema_item.holds_value<ObjectId>()) {
    if (!schema_item.has_value()) {
      return absl::OkStatus();
    }
    return InvalidSchemaObjectId(schema_item);
  }
  if (attr == schema::kSchemaNameAttr) {
    if (!value.holds_value<arolla::Text>()) {
      return absl::InvalidArgumentError(absl::StrFormat(
          "only Text can be used as a schema name, got: %v", value));
    }
  } else if (attr == schema::kSchemaMetadataAttr) {
    if (!value.holds_value<ObjectId>()) {
      return absl::InvalidArgumentError(absl::StrFormat(
          "only ItemId can be used as a schema metadata, got: %v", value));
    }
  } else {
    RETURN_IF_ERROR(VerifyIsSchemaOrNone(value));
  }
  ASSIGN_OR_RETURN(ObjectId schema_id, ItemToSchemaObjectId(schema_item));
  if (!schema_id.IsSmallAlloc()) {
    auto& dict = GetOrCreateMutableDicts(AllocationId(schema_id),
                                         /*update_size=*/1, /*size=*/1)
                     .GetMutable(0);
    RETURN_IF_ERROR(SetAttr(schema_item, attr, value));
    dict.Set(DataItem::View<arolla::Text>(attr), DataItem(arolla::kPresent));
  } else {
    auto& dict = GetOrCreateMutableDict(schema_id);
    dict.Set(DataItem::View<arolla::Text>(attr), value);
  }
  return absl::OkStatus();
}

DataSliceImpl DataBagImpl::WithoutSmallAllocs(
    const DataSliceImpl& slice) const {
  // TODO: consider to only mark off flag of small allocations.
  arolla::DenseArrayBuilder<ObjectId> big_alloc_objs(slice.size());
  slice.values<ObjectId>().ForEachPresent(
      [&](int64_t offset, ObjectId schema_id) {
        if (!schema_id.IsSmallAlloc()) {
          big_alloc_objs.Add(offset, schema_id);
        }
      });
  AllocationIdSet big_alloc_ids(slice.allocation_ids().ids());
  return DataSliceImpl::CreateObjectsDataSlice(
      std::move(big_alloc_objs).Build(), std::move(big_alloc_ids));
}

absl::Status DataBagImpl::SetSchemaAttr(const DataSliceImpl& schema_slice,
                                        absl::string_view attr,
                                        const DataItem& value) {
  RETURN_IF_ERROR(CheckNotFrozen());
  if (!schema::IsSchemaAnnotationAttr(attr)) {
    RETURN_IF_ERROR(VerifyIsSchemaOrNone(value));
  }
  if (schema_slice.is_empty_and_unknown()) {
    return absl::OkStatus();
  }
  if (schema_slice.dtype() != arolla::GetQType<ObjectId>()) {
    return InvalidLhsSetSchemaAttrError(schema_slice);
  }
  const AllocationIdSet& alloc_ids = schema_slice.allocation_ids();
  SchemasAllocCheckFn schemas_alloc_check_fn;
  absl::Status status = absl::OkStatus();
  for (const auto& alloc_id : alloc_ids) {
    if (ABSL_PREDICT_FALSE(!schemas_alloc_check_fn(alloc_id))) {
      status = InvalidLhsSetSchemaAttrError(schema_slice);
    } else {
      Dict& schema_dict =
          GetOrCreateMutableDicts(alloc_id, /*update_size=*/1, /*size=*/1)
              .GetMutable(0);
      schema_dict.Set(DataItem::View<arolla::Text>(attr),
                      DataItem(arolla::kPresent));
    }
  }
  if (!alloc_ids.empty()) {
    if (!alloc_ids.contains_small_allocation_id()) {
      return SetAttr(schema_slice, attr,
                     DataSliceImpl::Create(schema_slice.size(), value));
    } else {
      RETURN_IF_ERROR(
          SetAttr(WithoutSmallAllocs(schema_slice), attr,
                  DataSliceImpl::Create(schema_slice.size(), value)));
    }
  }
  if (alloc_ids.contains_small_allocation_id()) {
    schema_slice.values<ObjectId>().ForEachPresent(
        [&](int64_t /*id*/, ObjectId schema_id) {
          if (schema_id.IsSmallAlloc()) {
            const auto& alloc_id = AllocationId(schema_id);
            if (ABSL_PREDICT_FALSE(!schemas_alloc_check_fn(alloc_id))) {
              status = InvalidLhsSetSchemaAttrError(schema_slice);
            } else {
              Dict& schema_dict = GetOrCreateMutableDict(schema_id);
              schema_dict.Set(DataItem::View<arolla::Text>(attr), value);
            }
          }
        });
  }
  return status;
}

absl::Status DataBagImpl::SetSchemaAttr(const DataSliceImpl& schema_slice,
                                        absl::string_view attr,
                                        const DataSliceImpl& values) {
  RETURN_IF_ERROR(CheckNotFrozen());
  if (schema_slice.is_empty_and_unknown()) {
    return absl::OkStatus();
  }
  if (schema_slice.dtype() != arolla::GetQType<ObjectId>()) {
    return InvalidLhsSetSchemaAttrError(schema_slice);
  }
  const AllocationIdSet& alloc_ids = schema_slice.allocation_ids();
  if (!alloc_ids.empty()) {
    if (!alloc_ids.contains_small_allocation_id()) {
      RETURN_IF_ERROR(SetAttr(schema_slice, attr, values));
    } else {
      RETURN_IF_ERROR(SetAttr(WithoutSmallAllocs(schema_slice), attr, values));
    }
  }
  SchemasAllocCheckFn schemas_alloc_check_fn;
  absl::Status status = absl::OkStatus();
  for (const auto& alloc_id : alloc_ids) {
    if (ABSL_PREDICT_FALSE(!schemas_alloc_check_fn(alloc_id))) {
      status = InvalidLhsSetSchemaAttrError(schema_slice);
    } else {
      Dict& schema_dict =
          GetOrCreateMutableDicts(alloc_id, /*update_size=*/1, /*size=*/1)
              .GetMutable(0);
      schema_dict.Set(DataItem::View<arolla::Text>(attr),
                      DataItem(arolla::kPresent));
    }
  }
  if (values.is_single_dtype()) {
    return values.VisitValues([&]<class T>(const T& vec) -> absl::Status {
      using ValueT = typename T::base_type;
      if constexpr (std::is_same_v<ValueT, arolla::Text>) {
        if (attr != schema::kSchemaNameAttr) {
          return InvalidRhsSetSchemaAttrError(values);
        }
      }
      if constexpr (std::is_same_v<ValueT, schema::DType> ||
                    std::is_same_v<ValueT, ObjectId> ||
                    std::is_same_v<ValueT, arolla::Text>) {
        absl::Status status = absl::OkStatus();
        RETURN_IF_ERROR(arolla::DenseArraysForEachPresent(
            [&](int64_t /*id*/, ObjectId schema_id,
                arolla::OptionalValue<arolla::view_type_t<ValueT>> value) {
              if constexpr (std::is_same_v<ValueT, ObjectId>) {
                if (value.present && !value.value.IsSchema() &&
                    attr != schema::kSchemaMetadataAttr) {
                  status = InvalidRhsSetSchemaAttrError(values);
                  return;
                }
              }
              if (!schema_id.IsSmallAlloc()) {
                return;
              }
              const auto& alloc_id = AllocationId(schema_id);
              if (ABSL_PREDICT_FALSE(!schemas_alloc_check_fn(alloc_id))) {
                status = InvalidLhsSetSchemaAttrError(schema_slice);
              } else {
                Dict& schema_dict = GetOrCreateMutableDict(schema_id);
                schema_dict.Set(
                    DataItem::View<arolla::Text>(attr),
                    value.present ? DataItem(ValueT{value.value}) : DataItem());
              }
            },
            schema_slice.values<ObjectId>(), vec));
        return status;
      } else {
        return InvalidRhsSetSchemaAttrError(values);
      }
    });
  } else {
    absl::Status status = absl::OkStatus();
    schema_slice.values<ObjectId>().ForEachPresent([&](int64_t offset,
                                                       ObjectId schema_id) {
      DataItem value = values[offset];
      if (!VerifyIsSchemaOrNone(value).ok() &&
          !schema::IsSchemaAnnotationAttr(attr)) {
        status = InvalidRhsSetSchemaAttrError(values);
        return;
      }
      if (!schema_id.IsSmallAlloc()) {
        return;
      }
      const auto& alloc_id = AllocationId(schema_id);
      if (ABSL_PREDICT_FALSE(!schemas_alloc_check_fn(alloc_id))) {
        status = InvalidLhsSetSchemaAttrError(schema_slice);
      } else {
        Dict& schema_dict = GetOrCreateMutableDict(schema_id);
        schema_dict.Set(DataItem::View<arolla::Text>(attr), std::move(value));
      }
    });
    return status;
  }
}

absl::Status DataBagImpl::DelSchemaAttr(const DataItem& schema_item,
                                        absl::string_view attr) {
  RETURN_IF_ERROR(CheckNotFrozen());
  RETURN_IF_ERROR(GetSchemaAttr(schema_item, attr).status());
  if (!schema_item.has_value()) {
    return absl::OkStatus();
  }
  return DelSchemaAttr(DataSliceImpl::Create(1, schema_item), attr);
}

absl::Status DataBagImpl::DelSchemaAttr(const DataSliceImpl& schema_slice,
                                        absl::string_view attr) {
  RETURN_IF_ERROR(CheckNotFrozen());
  RETURN_IF_ERROR(GetSchemaAttr(schema_slice, attr).status());
  return SetSchemaAttr(schema_slice, attr,
                       DataSliceImpl::Create(schema_slice.size(), DataItem()));
}

template <typename ImplT>
absl::Status SetSchemaFields(
    const ImplT&, absl::Span<const absl::string_view> attr_names,
    absl::Span<const std::reference_wrapper<const DataItem>> items) {
  static_assert(sizeof(ImplT) == 0,
                "SetSchemaFields is not supported for ImplT not in "
                "{DataSliceImpl, DataItem}");
  return absl::UnimplementedError("Never called!");
}

template <>
absl::Status DataBagImpl::SetSchemaFields(
    const DataItem& schema_item, absl::Span<const absl::string_view> attr_names,
    absl::Span<const std::reference_wrapper<const DataItem>> items) {
  RETURN_IF_ERROR(CheckNotFrozen());
  if (!schema_item.holds_value<ObjectId>()) {
    if (!schema_item.has_value()) {
      return absl::OkStatus();
    }
    return InvalidSchemaObjectId(schema_item);
  }
  DCHECK_EQ(attr_names.size(), items.size());
  for (const auto& item : items) {
    RETURN_IF_ERROR(VerifyIsSchemaOrNone(item.get()));
  }
  for (size_t i = 0; i < attr_names.size(); ++i) {
    RETURN_IF_ERROR(SetSchemaAttr(schema_item, attr_names[i], items[i]));
  }
  return absl::OkStatus();
}

template <>
absl::Status DataBagImpl::SetSchemaFields(
    const DataSliceImpl& schema_slice,
    absl::Span<const absl::string_view> attr_names,
    absl::Span<const std::reference_wrapper<const DataItem>> items) {
  RETURN_IF_ERROR(CheckNotFrozen());
  DCHECK_EQ(attr_names.size(), items.size());
  if (schema_slice.is_empty_and_unknown()) {
    return absl::OkStatus();
  }
  for (size_t i = 0; i < attr_names.size(); ++i) {
    RETURN_IF_ERROR(SetSchemaAttr(schema_slice, attr_names[i], items[i]));
  }
  return absl::OkStatus();
}

absl::Status DataBagImpl::SetSchemaFieldsForEntireAllocation(
    AllocationId schema_alloc_id, size_t size,
    absl::Span<const absl::string_view> attr_names,
    absl::Span<const std::reference_wrapper<const DataItem>> items) {
  RETURN_IF_ERROR(CheckNotFrozen());
  DCHECK_EQ(attr_names.size(), items.size());
  DCHECK(schema_alloc_id.IsSchemasAlloc());
  if (size == 0) {
    return absl::OkStatus();
  }
  for (const auto& item : items) {
    RETURN_IF_ERROR(VerifyIsSchemaOrNone(item.get()));
  }
  if (schema_alloc_id.IsSmall()) {
    return SetSchemaFields(
        DataSliceImpl::ObjectsFromAllocation(schema_alloc_id, size), attr_names,
        items);
  }
  Dict& schema_dict = GetOrCreateMutableDicts(schema_alloc_id,
                                              /*update_size=*/1, /*size=*/1)
                          .GetMutable(0);
  for (size_t i = 0; i < attr_names.size(); ++i) {
    schema_dict.Set(DataItem::View<arolla::Text>(attr_names[i]),
                    DataItem(arolla::kPresent));
    ASSIGN_OR_RETURN(
        auto source,
        // TODO: consider creating ConstDenseSource to save RAM.
        DenseSource::CreateReadonly(
            schema_alloc_id, DataSliceImpl::Create(size, items[i].get())));
    sources_.insert_or_assign(
        SourceKey{schema_alloc_id, std::string(attr_names[i])},
        SourceCollection{.const_dense_source = std::move(source),
                         .lookup_parent = false});
  }
  return absl::OkStatus();
}

absl::StatusOr<DataItem> DataBagImpl::CreateExplicitSchemaFromFields(
    absl::Span<const absl::string_view> attr_names,
    absl::Span<const std::reference_wrapper<const DataItem>> items) {
  DCHECK_EQ(attr_names.size(), items.size());
  auto schema_id = internal::AllocateExplicitSchema();
  RETURN_IF_ERROR(SetSchemaFields(DataItem(schema_id), attr_names, items));
  return DataItem(schema_id);
}

absl::StatusOr<DataItem> DataBagImpl::CreateUuSchemaFromFields(
    absl::string_view seed, absl::Span<const absl::string_view> attr_names,
    absl::Span<const std::reference_wrapper<const DataItem>> items) {
  DCHECK_EQ(attr_names.size(), items.size());
  auto schema_id =
      internal::CreateSchemaUuidFromFields(seed, attr_names, items);
  RETURN_IF_ERROR(SetSchemaFields(DataItem(schema_id), attr_names, items));
  return DataItem(schema_id);
}

absl::StatusOr<DataItem> DataBagImpl::CreateNamedSchema(
    absl::string_view name) {
  auto named_schema = internal::CreateNamedSchemaId(name);
  RETURN_IF_ERROR(SetSchemaAttr(named_schema, schema::kSchemaNameAttr,
                                DataItem(arolla::Text(name))));
  return named_schema;
}

absl::StatusOr<DataItem> DataBagImpl::CreateListSchema(
    const DataItem& item_schema) {
  if (!item_schema.is_schema()) {
    return absl::InvalidArgumentError(
        "Cannot create list schema with non-schema item schema");
  }
  auto list_schema = internal::CreateListSchemaId(item_schema);
  RETURN_IF_ERROR(SetSchemaFields(list_schema, {schema::kListItemsSchemaAttr},
                                  {item_schema}));
  return list_schema;
}

absl::StatusOr<DataItem> DataBagImpl::CreateDictSchema(
    const DataItem& key_schema, const DataItem& value_schema) {
  if (!key_schema.is_schema()) {
    return absl::InvalidArgumentError(
        "Cannot create dict schema with non-schema key schema");
  }
  if (key_schema.holds_value<schema::DType>()) {
    RETURN_IF_ERROR(
        schema::VerifyDictKeySchema(key_schema.value<schema::DType>()));
  }
  if (!value_schema.is_schema()) {
    return absl::InvalidArgumentError(
        "Cannot create dict schema with non-schema value schema");
  }
  auto dict_schema = internal::CreateDictSchemaId(key_schema, value_schema);
  RETURN_IF_ERROR(SetSchemaFields(
      dict_schema, {schema::kDictKeysSchemaAttr, schema::kDictValuesSchemaAttr},
      {key_schema, value_schema}));
  return dict_schema;
}

// ********* Merging

absl::Status DataBagImpl::IterateOverSmallAllocWithNewData(
    const DataBagImpl& other,
    absl::FunctionRef<absl::Status(absl::string_view, ConstSparseSourceArray,
                                   ConstSparseSourceArray)>
        callback) const {
  const DataBagImpl* this_non_pristine = GetNonPristineBag();
  for (const DataBagImpl* other_db = &other;
       other_db != nullptr && other_db != this_non_pristine;
       other_db = other_db->parent_data_bag_.get()) {
    for (const auto& [attr_name, other_source_top] :
         other_db->small_alloc_sources_) {
      ConstSparseSourceArray other_sources;
      // NOTE we are taking sources from the top level DataBagImpl.
      other.GetSmallAllocDataSources(attr_name, other_sources);
      if (other_sources[0] != &other_source_top) {
        // this attr_name was processed in previous db.
        continue;
      }

      ConstSparseSourceArray this_sources;
      GetSmallAllocDataSources(attr_name, this_sources);
      if (this_sources == other_sources) {
        continue;
      }
      RETURN_IF_ERROR(callback(attr_name, std::move(this_sources),
                               std::move(other_sources)));
    }
  }
  return absl::OkStatus();
}

absl::Status DataBagImpl::MergeSmallAllocInplace(const DataBagImpl& other,
                                                 MergeOptions options) {
  return IterateOverSmallAllocWithNewData(
      other,
      [&](absl::string_view attr_name, ConstSparseSourceArray this_sources,
          ConstSparseSourceArray other_sources) -> absl::Status {
        if (options.data_conflict_policy == MergeOptions::kOverwrite) {
          StripIfFirstArrayIsSuffix(this_sources, other_sources);
        }
        if (this_sources.empty() && other_sources.size() == 1) {
          // Copy entire source
          small_alloc_sources_.emplace(attr_name, *other_sources[0]);
          return absl::OkStatus();
        }
        SparseSource* this_mutable_source = nullptr;
        auto process_other_source = [&](const SparseSource* other_source,
                                        auto skip_object_id) -> absl::Status {
          for (const auto& [obj_id, other_item] : other_source->GetAll()) {
            if (skip_object_id(obj_id)) {
              continue;
            }
            std::optional<DataItem> this_value;
            if (options.data_conflict_policy != MergeOptions::kOverwrite) {
              this_value = GetAttributeFromSources(obj_id, {}, this_sources);
            }
            if (this_value.has_value()) {
              if (options.data_conflict_policy ==
                      MergeOptions::kRaiseOnConflict &&
                  ValuesAreDifferent(*this_value, other_item)) {
                return arolla::Error(
                    absl::FailedPreconditionError(absl::StrCat(
                        "conflicting values for ", attr_name, " for ", obj_id,
                        ": ", *this_value, " vs ", other_item)),
                    MakeEntityOrObjectMergeError(obj_id, attr_name));
              }
            } else {
              if (this_mutable_source == nullptr) {
                this_mutable_source = &GetMutableSmallAllocSource(attr_name);
                // NOTE it is fine that this_sources doesn't contain newly
                // created source, because we never write the same key twice.
              }
              this_mutable_source->Set(obj_id, other_item);
            }
          }
          return absl::OkStatus();
        };
        return ProcessSparseSources(process_other_source, other_sources);
      });
}

absl::Status DataBagImpl::AddSmallAllocOverwritingUpdate(
    const DataBagImpl& other, DataBagImpl& update) const {
  DCHECK(IsPristine());
  return IterateOverSmallAllocWithNewData(
      other,
      [&](absl::string_view attr_name, ConstSparseSourceArray this_sources,
          ConstSparseSourceArray other_sources) -> absl::Status {
        StripIfFirstArrayIsSuffix(this_sources, other_sources);
        if (this_sources.empty() && other_sources.size() == 1) {
          // Copy entire source
          update.small_alloc_sources_.emplace(attr_name, *other_sources[0]);
          return absl::OkStatus();
        }
        SparseSource* this_mutable_source = nullptr;
        auto process_other_source = [&](const SparseSource* other_source,
                                        auto skip_object_id) -> absl::Status {
          for (const auto& [obj_id, other_item] : other_source->GetAll()) {
            if (skip_object_id(obj_id)) {
              continue;
            }
            std::optional<DataItem> this_value;
            if (this_mutable_source == nullptr) {
              this_mutable_source =
                  &update.GetMutableSmallAllocSource(attr_name);
              // NOTE it is fine that this_sources doesn't contain newly created
              // source, because we never write the same key twice.
            }
            this_mutable_source->Set(obj_id, other_item);
          }
          return absl::OkStatus();
        };
        return ProcessSparseSources(process_other_source, other_sources);
      });
}

absl::Status DataBagImpl::IterateOverBigAllocsWithNewData(
    const DataBagImpl& other,
    absl::FunctionRef<absl::Status(BigAllocNewData)> callback) const {
  absl::flat_hash_set<SourceKey> used_keys;
  const DataBagImpl* this_non_pristine = GetNonPristineBag();
  for (const DataBagImpl* other_db = &other;
       other_db != nullptr && other_db != this_non_pristine;
       other_db = other_db->parent_data_bag_.get()) {
    for (const auto& [source_key, other_source_collection] :
         other_db->sources_) {
      if (!used_keys.insert(source_key).second) {
        continue;
      }
      const auto& [alloc, attr_name] = source_key;
      ConstDenseSourceArray other_dense_sources;
      ConstSparseSourceArray other_sparse_sources;
      // NOTE we are taking sources from the top level DataBagImpl.
      other.GetAttributeDataSources(alloc, attr_name, other_dense_sources,
                                    other_sparse_sources);

      ConstDenseSourceArray this_dense_sources;
      ConstSparseSourceArray this_sparse_sources;
      GetAttributeDataSources(alloc, attr_name, this_dense_sources,
                              this_sparse_sources);

      if (this_dense_sources == other_dense_sources &&
          this_sparse_sources == other_sparse_sources) {
        continue;
      }

      RETURN_IF_ERROR(callback(BigAllocNewData{
          .other_db = *other_db,
          .alloc = alloc,
          .attr_name = attr_name,
          .other_source_collection = other_source_collection,
          .this_dense_sources = std::move(this_dense_sources),
          .this_sparse_sources = std::move(this_sparse_sources),
          .other_dense_sources = std::move(other_dense_sources),
          .other_sparse_sources = std::move(other_sparse_sources),
      }));
    }
  }
  return absl::OkStatus();
}

absl::Status DataBagImpl::MergeBigAllocCollection(
    const DataBagImpl& other, const BigAllocNewData& data,
    const MergeOptions& options, SourceCollection& this_collection) const {
  if (data.this_dense_sources.empty() && data.this_sparse_sources.empty()) {
    this_collection.lookup_parent = false;
    if (!data.other_dense_sources.empty()) {
      DCHECK_EQ(data.other_dense_sources.size(), 1);
      SourceCollection other_source_collection_copy =
          data.other_source_collection;
      if (other_source_collection_copy.mutable_dense_source != nullptr) {
        other_source_collection_copy.const_dense_source =
            std::move(other_source_collection_copy.mutable_dense_source);
        other_source_collection_copy.mutable_dense_source = nullptr;
      }
      DCHECK(other_source_collection_copy.const_dense_source != nullptr ||
             other_source_collection_copy.lookup_parent);
      // Merge sparse and dense sources into single mutable dense source.
      // We want to avoid references into data from a different DataBag.
      // In case single dense source is immutable, it is fine to share it
      // across DataBags.
      if (other_source_collection_copy.const_dense_source == nullptr ||
          !data.other_sparse_sources.empty() ||
          (other_source_collection_copy.const_dense_source->IsMutable() &&
           !other.IsFrozen())) {
        RETURN_IF_ERROR(data.other_db.CreateMutableDenseSource(
            other_source_collection_copy, data.alloc, data.attr_name,
            // QType is not needed if dense source is present
            nullptr, data.alloc.Capacity()));
      }
      DCHECK(!other_source_collection_copy.lookup_parent);
      DCHECK(other_source_collection_copy.mutable_dense_source != nullptr ||
             other_source_collection_copy.const_dense_source != nullptr);
      this_collection = std::move(other_source_collection_copy);
      return absl::OkStatus();
    }
    this_collection.mutable_sparse_source =
        MergeToMutableSparseSource(data.other_sparse_sources);
    DCHECK(!this_collection.lookup_parent);
    return absl::OkStatus();
  }

  if (!data.this_dense_sources.empty()) {
    if (this_collection.mutable_dense_source == nullptr) {
      RETURN_IF_ERROR(CreateMutableDenseSource(
          this_collection, data.alloc, data.attr_name,
          // QType is not needed if dense source is present
          nullptr, data.this_dense_sources.front()->size()));
    }
    DCHECK(this_collection.mutable_dense_source != nullptr);
    DCHECK(this_collection.mutable_sparse_source == nullptr);
    DCHECK(!this_collection.lookup_parent);
    if (data.other_dense_sources.empty()) {
      return MergeToMutableDenseSourceOnlySparse(
          *this_collection.mutable_dense_source, data.other_sparse_sources,
          options, data.attr_name);
    }
    DCHECK_EQ(data.other_dense_sources.size(), 1);
    return MergeToMutableDenseSource(
        *this_collection.mutable_dense_source, data.alloc,
        *data.other_dense_sources.front(), data.other_sparse_sources, options,
        data.attr_name);
  }

  if (!data.other_dense_sources.empty()) {
    // This sparse, other dense
    SourceCollection other_source_collection_copy =
        data.other_source_collection;
    if (other_source_collection_copy.mutable_dense_source != nullptr) {
      other_source_collection_copy.const_dense_source =
          std::move(other_source_collection_copy.mutable_dense_source);
      other_source_collection_copy.mutable_dense_source = nullptr;
    }
    RETURN_IF_ERROR(data.other_db.CreateMutableDenseSource(
        other_source_collection_copy, data.alloc, data.attr_name,
        // QType is not needed if dense source is present
        nullptr, data.other_dense_sources.front()->size()));
    DCHECK(other_source_collection_copy.mutable_dense_source != nullptr);
    RETURN_IF_ERROR(MergeToMutableDenseSourceOnlySparse(
        *other_source_collection_copy.mutable_dense_source,
        data.this_sparse_sources, ReverseMergeOptions(options),
        data.attr_name));
    this_collection = std::move(other_source_collection_copy);
    return absl::OkStatus();
  }

  // Both this and other sparse
  DCHECK(this_collection.mutable_dense_source == nullptr);
  DCHECK(this_collection.const_dense_source == nullptr);
  DCHECK(data.other_dense_sources.empty());

  if (this_collection.mutable_sparse_source == nullptr) {
    this_collection.mutable_sparse_source =
        MergeToMutableSparseSource(data.this_sparse_sources);
  } else if (this_collection.lookup_parent) {
    MergeToMutableSparseSource(*this_collection.mutable_sparse_source,
                               data.this_sparse_sources);
  }
  this_collection.lookup_parent = false;
  return MergeToMutableSparseSourceOnlySparse(
      *this_collection.mutable_sparse_source, data.other_sparse_sources,
      options, data.attr_name);
}

absl::Status DataBagImpl::MergeBigAllocInplace(const DataBagImpl& other,
                                               MergeOptions options) {
  return IterateOverBigAllocsWithNewData(
      other, [&](BigAllocNewData data) -> absl::Status {
        SourceCollection& this_collection =
            GetOrCreateSourceCollection(data.alloc, data.attr_name);
        return MergeBigAllocCollection(other, data, options, this_collection);
      });
}

absl::Status DataBagImpl::AddBigAllocOverwritingUpdate(
    const DataBagImpl& other, DataBagImpl& update) const {
  DCHECK(IsPristine());
  const MergeOptions options = {
      .data_conflict_policy = MergeOptions::kOverwrite,
      .schema_conflict_policy = MergeOptions::kOverwrite};
  // TODO: Consider having an option to use sparse source if if most
  // of the values are equal and the diff between this and other is small.
  return IterateOverBigAllocsWithNewData(
      other, [&](BigAllocNewData data) -> absl::Status {
        if (data.this_dense_sources == data.other_dense_sources) {
          StripIfFirstArrayIsSuffix(data.this_sparse_sources,
                                    data.other_sparse_sources);
          if (data.this_sparse_sources.empty()) {
            DCHECK(!data.other_sparse_sources.empty());
            SourceCollection& new_collection =
                update.sources_[SourceKeyView{data.alloc, data.attr_name}];
            new_collection.lookup_parent = false;
            new_collection.mutable_sparse_source =
                MergeToMutableSparseSource(data.other_sparse_sources);
            return absl::OkStatus();
          }
        }
        SourceCollection& new_collection =
            update.sources_[SourceKeyView{data.alloc, data.attr_name}];
        // new_collection is used both for looking up data in `this` and to
        // output the data into update.
        // We set lookup_parent to true to indicate that the data should be
        // looked up in parent of `this` DataBag.
        // Note that `this` DataBag is `pristine`.
        new_collection = SourceCollection{.lookup_parent = true};
        return MergeBigAllocCollection(other, data, options, new_collection);
      });
}

absl::Status DataBagImpl::IterateOverListsWithNewData(
    const DataBagImpl& other,
    absl::FunctionRef<absl::Status(AllocationId, const DataListVector*,
                                   const DataListVector&)>
        callback) const {
  absl::flat_hash_set<AllocationId> used_keys;
  const DataBagImpl* this_non_pristine = GetNonPristineBag();
  for (const DataBagImpl* other_db = &other;
       other_db != nullptr && other_db != this_non_pristine;
       other_db = other_db->parent_data_bag_.get()) {
    for (const auto& [alloc_id, other_lists] : other_db->lists_) {
      if (!used_keys.insert(alloc_id).second) {
        continue;
      }
      const auto* const_this_lists = GetConstListsOrNull(alloc_id);
      if (const_this_lists != nullptr &&
          const_this_lists->get() == other_lists.get()) {
        continue;
      }
      RETURN_IF_ERROR(callback(
          alloc_id,
          const_this_lists == nullptr ? nullptr : const_this_lists->get(),
          *other_lists));
    }
  }
  return absl::OkStatus();
}

absl::Status DataBagImpl::MergeListsInplace(const DataBagImpl& other,
                                            MergeOptions options) {
  return IterateOverListsWithNewData(
      other,
      [this, options](AllocationId alloc_id,
                      const DataListVector* /*const_this_lists*/,
                      const DataListVector& other_lists) -> absl::Status {
        auto& this_lists = GetOrCreateMutableLists(alloc_id, /*update_size=*/1);
        return other_lists.ForEachList([&](size_t i, const DataList& other_list)
                                           -> absl::Status {
          bool this_list_unset = this_lists.Get(i) == nullptr;
          auto& this_list = this_lists.GetMutable(i);
          if (options.data_conflict_policy == MergeOptions::kOverwrite ||
              this_list_unset) {
            this_list = other_list;
            return absl::OkStatus();
          }
          if (options.data_conflict_policy == MergeOptions::kRaiseOnConflict) {
            if (this_list.size() != other_list.size()) {
              return arolla::Error(
                  absl::FailedPreconditionError(absl::StrCat(
                      "conflicting list sizes for ", alloc_id, ": ",
                      this_list.size(), " vs ", other_list.size())),
                  MakeListSizeMergeError(alloc_id.ObjectByOffset(i),
                                         this_list.size(), other_list.size()));
            }
            for (size_t j = 0; j < other_list.size(); ++j) {
              if (ValuesAreDifferent(this_list[j], other_list[j])) {
                return arolla::Error(
                    absl::FailedPreconditionError(absl::StrCat(
                        "conflicting list values for ", alloc_id, "at index ",
                        j, ": ", this_list[j], " vs ", other_list[j])),
                    MakeListItemMergeError(alloc_id.ObjectByOffset(i), j,
                                           this_list[j], other_list[j]));
              }
            }
          }
          return absl::OkStatus();
        });
      });
}

absl::Status DataBagImpl::AddListsOverwritingUpdate(const DataBagImpl& other,
                                                    DataBagImpl& update) const {
  DCHECK(IsPristine());
  return IterateOverListsWithNewData(
      other,
      [&update](AllocationId alloc_id, const DataListVector* const_this_lists,
                const DataListVector& other_lists) -> absl::Status {
        std::shared_ptr<DataListVector> new_lists;
        RETURN_IF_ERROR(other_lists.ForEachList(
            [&](size_t i, const DataList& other_list) -> absl::Status {
              if (const_this_lists != nullptr &&
                  const_this_lists->Get(i) == &other_list) {
                return absl::OkStatus();
              }
              if (new_lists == nullptr) {
                size_t update_size =
                    (const_this_lists == nullptr && !other_lists.IsSparse())
                        ? other_lists.size()
                        : 1;
                new_lists = std::make_shared<DataListVector>(other_lists.size(),
                                                             update_size);
              }
              new_lists->GetMutable(i) = other_list;
              return absl::OkStatus();
            },
            /*stop_at_parent=*/const_this_lists));
        if (new_lists != nullptr) {
          update.lists_.emplace(alloc_id, std::move(new_lists));
        }
        return absl::OkStatus();
      });
}

absl::Status DataBagImpl::IterateOverDictsWithNewData(
    const DataBagImpl& other,
    absl::FunctionRef<absl::Status(AllocationId, const DictVector*,
                                   const DictVector&)>
        callback) const {
  absl::flat_hash_set<AllocationId> used_keys;
  const DataBagImpl* this_non_pristine = GetNonPristineBag();
  for (const DataBagImpl* other_db = &other;
       other_db != nullptr && other_db != this_non_pristine;
       other_db = other_db->parent_data_bag_.get()) {
    for (const auto& [alloc_id, other_dicts] : other_db->dicts_) {
      if (!used_keys.insert(alloc_id).second) {
        continue;
      }
      const auto* const_this_dicts = GetConstDictsOrNull(alloc_id);
      if (const_this_dicts != nullptr &&
          const_this_dicts->get() == other_dicts.get()) {
        continue;
      }
      RETURN_IF_ERROR(callback(
          alloc_id,
          const_this_dicts == nullptr ? nullptr : const_this_dicts->get(),
          *other_dicts));
    }
  }
  return absl::OkStatus();
}

absl::Status DataBagImpl::MergeDictsInplace(const DataBagImpl& other,
                                            MergeOptions options) {
  return IterateOverDictsWithNewData(
      other,
      [this, options](AllocationId alloc_id, const DictVector* const_this_dicts,
                      const DictVector& other_dicts) -> absl::Status {
        const auto& conflict_policy = alloc_id.IsExplicitSchemasAlloc()
                                          ? options.schema_conflict_policy
                                          : options.data_conflict_policy;
        auto& this_dicts = GetOrCreateMutableDicts(alloc_id, /*update_size=*/1);
        return other_dicts.ForEachDict(
            [&](size_t i, const Dict& other_dict) -> absl::Status {
              auto* original_this_dict = const_this_dicts == nullptr
                                             ? nullptr
                                             : const_this_dicts->Get(i);
              auto modified_keys =
                  other_dict.GetModifiedKeys(original_this_dict);
              if (modified_keys.empty()) {
                return absl::OkStatus();
              }
              auto& this_dict = this_dicts.GetMutable(i);
              for (const DataItem& key : modified_keys) {
                if (conflict_policy == MergeOptions::kOverwrite) {
                  this_dict.Set(key, *other_dict.Get(key));
                  continue;
                }
                auto other_value = other_dict.Get(key);
                if (!other_value.has_value()) {
                  continue;
                }
                const DataItem& this_value =
                    this_dict.GetOrAssign(key, other_value->get());
                if (conflict_policy == MergeOptions::kRaiseOnConflict &&
                    ValuesAreDifferent(this_value, other_value->get())) {
                  internal::ObjectId object_id = alloc_id.ObjectByOffset(i);
                  return arolla::Error(
                      absl::FailedPreconditionError(absl::StrCat(
                          "conflicting dict values for ", object_id, " key ",
                          key, ": ", this_value, " vs ", *other_value)),
                      MakeSchemaOrDictMergeError(object_id, key, this_value,
                                                 *other_value));
                }
              }
              return absl::OkStatus();
            });
      });
}

absl::Status DataBagImpl::AddDictsOverwritingUpdate(const DataBagImpl& other,
                                                    DataBagImpl& update) const {
  DCHECK(IsPristine());
  return IterateOverDictsWithNewData(
      other,
      [&update](AllocationId alloc_id, const DictVector* const_this_dicts,
                const DictVector& other_dicts) -> absl::Status {
        std::shared_ptr<DictVector> new_dicts;
        RETURN_IF_ERROR(other_dicts.ForEachDict(
            [&](size_t i, const Dict& other_dict) -> absl::Status {
              auto* original_this_dict = const_this_dicts == nullptr
                                             ? nullptr
                                             : const_this_dicts->Get(i);
              auto modified_keys =
                  other_dict.GetModifiedKeys(original_this_dict);
              if (modified_keys.empty()) {
                return absl::OkStatus();
              }
              if (new_dicts == nullptr) {
                size_t update_size =
                    (const_this_dicts == nullptr && !other_dicts.IsSparse())
                        ? other_dicts.size()
                        : 1;
                new_dicts = std::make_shared<DictVector>(other_dicts.size(),
                                                         update_size);
              }
              auto& new_dict = new_dicts->GetMutable(i);
              for (const DataItem& key : modified_keys) {
                new_dict.Set(key, *other_dict.Get(key));
              }
              return absl::OkStatus();
            },
            /*stop_at_parent=*/const_this_dicts));
        if (new_dicts != nullptr) {
          update.dicts_.emplace(alloc_id, std::move(new_dicts));
        }
        return absl::OkStatus();
      });
}

bool DataBagImpl::IsUnmodifiedForkOf(const DataBagImpl* other) const {
  if (parent_data_bag_.get() != other) {
    return false;
  }
  return IsPristine();
}

bool DataBagImpl::IsSubsetOf(const DataBagImpl& other) const {
  if (this == &other) {
    return true;
  }
  if (!IsPristine()) {
    return other.IsUnmodifiedForkOf(this);
  }
  return parent_data_bag_.get() == &other ||
         other.IsUnmodifiedForkOf(parent_data_bag_.get());
}

absl::Status DataBagImpl::MergeInplace(const DataBagImpl& other,
                                       MergeOptions options) {
  arolla::profiling::TraceMe traceme(
      "::koladata::internal::DataBagImpl::MergeInplace");
  RETURN_IF_ERROR(CheckNotFrozen());
  if (other.IsEmpty() || other.IsSubsetOf(*this)) {
    return absl::OkStatus();
  }
  if (IsEmpty() && other.IsFrozen()) {
    const DataBagImpl* non_pristine_other = other.GetNonPristineBag();
    DCHECK(non_pristine_other != nullptr);
    if (non_pristine_other->parent_data_bag_ == nullptr &&
        non_pristine_other->IsFrozen()) {
      // Avoid copying a flat frozen bag into an empty mutable bag by sharing it
      // as `parent_data_bag_` in O(1) (matching `PartiallyPersistentFork`).
      // Restricting to flat frozen sources bounds fork chain depth to at most
      // 1, ensures merging a chained bag into an empty bag still flattens it,
      // and avoids sharing an unfrozen parent from a frozen fork.
      parent_data_bag_ = DataBagImplConstPtr::NewRef(non_pristine_other);
      return absl::OkStatus();
    }
  }
  // sources_
  RETURN_IF_ERROR(MergeBigAllocInplace(other, options));
  // small_alloc_sources_
  RETURN_IF_ERROR(MergeSmallAllocInplace(other, options));
  // lists_
  RETURN_IF_ERROR(MergeListsInplace(other, options));
  // dicts_
  RETURN_IF_ERROR(MergeDictsInplace(other, options));
  return absl::OkStatus();
}

absl::StatusOr<DataBagImplPtr> DataBagImpl::CreateOverwritingMergeUpdate(
    const DataBagImpl& other) const {
  arolla::profiling::TraceMe traceme(
      "::koladata::internal::DataBagImpl::CreateOverwritingMergeUpdate");
  auto update = DataBagImpl::CreateEmptyDatabag();
  if (other.IsSubsetOf(*this)) {
    return update;
  }
  // Creating a fork to simplify implementation.
  auto fork = PartiallyPersistentFork();
  // sources_
  RETURN_IF_ERROR(fork->AddBigAllocOverwritingUpdate(other, *update));
  // small_alloc_sources_
  RETURN_IF_ERROR(fork->AddSmallAllocOverwritingUpdate(other, *update));
  // lists_
  RETURN_IF_ERROR(fork->AddListsOverwritingUpdate(other, *update));
  // dicts_
  RETURN_IF_ERROR(fork->AddDictsOverwritingUpdate(other, *update));
  return update;
}

// TODO: Consider removing this destructor once databag
// automatically squashes long chains.
DataBagImpl::~DataBagImpl() noexcept {
  // The first destructed DataBag will perform clean up.
  thread_local bool is_cleanup_ongoing = false;
  // Dependant DataBagImpl's to remove.
  //
  // NOTE(b/343432263): NoDestructor is used to avoid issues with the
  // destruction order of globals vs thread_locals.
  thread_local absl::NoDestructor<DataBagImplConstPtr> to_destruct;

  if (parent_data_bag_ == nullptr) {
    return;
  }

  // Postpone removing to avoid recursion.
  *to_destruct = std::move(parent_data_bag_);
  if (is_cleanup_ongoing) {
    return;
  }

  is_cleanup_ongoing = true;
  absl::Cleanup reset_flag = [&] { is_cleanup_ongoing = false; };
  while (*to_destruct != nullptr) {
    // NOTE: `to_destruct` can be reassigned during this operation.
    to_destruct->reset();
  }
}

DataBagIndex DataBagImpl::CreateIndex() const {
  DataBagIndex index;
  absl::flat_hash_set<AllocationId> lists_set;
  absl::flat_hash_set<AllocationId> dicts_set;
  absl::flat_hash_map<std::string, absl::flat_hash_set<AllocationId>> attrs_map;
  for (const DataBagImpl* cur_db = this; cur_db != nullptr;
       cur_db = cur_db->parent_data_bag_.get()) {
    for (const auto& [alloc_id, _] : cur_db->lists_) {
      DCHECK(alloc_id.IsListsAlloc());
      lists_set.insert(alloc_id);
    }
    for (const auto& [alloc_id, dicts] : cur_db->dicts_) {
      DCHECK(alloc_id.IsDictsAlloc() || alloc_id.IsSchemasAlloc());
      dicts_set.insert(alloc_id);
    }
    for (const auto& [skey, _] : cur_db->sources_) {
      attrs_map[skey.attr].insert(skey.alloc);
    }
    for (const auto& [attr_name, source] : cur_db->small_alloc_sources_) {
      index.attrs[attr_name].with_small_allocs = true;
    }
  }
  for (const auto& [attr_name, allocs] : attrs_map) {
    std::vector<AllocationId>& vec = index.attrs[attr_name].allocations;
    vec.assign(allocs.begin(), allocs.end());
    std::sort(vec.begin(), vec.end());
  }
  index.lists.assign(lists_set.begin(), lists_set.end());
  std::sort(index.lists.begin(), index.lists.end());
  index.dicts.assign(dicts_set.begin(), dicts_set.end());
  std::sort(index.dicts.begin(), index.dicts.end());
  return index;
}

absl::StatusOr<DataBagContent::ListsContent> DataBagImpl::ListVectorToContent(
    AllocationId alloc, const DataListVector& list_vector) const {
  size_t total_size = 0;
  std::vector<const DataList*> list_ptrs(list_vector.size());
  std::vector<bool> unset_lists(list_vector.size(), false);
  for (size_t i = 0; i < list_vector.size(); ++i) {
    const DataList* l = list_vector.Get(i);
    list_ptrs[i] = l;
    if (l == nullptr) {
      unset_lists[i] = true;
    } else {
      total_size += l->size();
    }
  }
  SliceBuilder bldr(total_size);
  arolla::Buffer<int64_t>::Builder splits_bldr(list_ptrs.size() + 1);
  auto splits_inserter = splits_bldr.GetInserter();
  splits_inserter.Add(0);
  size_t pos = 0;
  for (const DataList* l : list_ptrs) {
    if (l) {
      l->AddToDataSlice(bldr, pos);
      pos += l->size();
    }
    splits_inserter.Add(pos);
  }
  ASSIGN_OR_RETURN(auto edge, arolla::DenseArrayEdge::FromSplitPoints(
                                  {std::move(splits_bldr).Build()}));
  return DataBagContent::ListsContent{alloc, std::move(bldr).Build(),
                                      std::move(edge), std::move(unset_lists)};
}

void DataBagImpl::AddDictToContent(
    ObjectId dict_id, const Dict& dict,
    std::vector<DataBagContent::DictContent>& res) const {
  std::vector<DataItem> keys = dict.GetKeys();
  if (keys.empty()) {
    return;
  }
  std::sort(keys.begin(), keys.end(), DataItem::Less());
  std::vector<DataItem> values;
  values.reserve(keys.size());
  for (size_t ki = 0; ki < keys.size(); ++ki) {
    values.push_back(*dict.Get(keys[ki]));
  }
  res.push_back({dict_id, std::move(keys), std::move(values)});
}

std::vector<DataBagContent::AttrItemContent>
DataBagImpl::ExtractSmallAllocAttrContent(absl::string_view attr_name) const {
  std::vector<DataBagContent::AttrItemContent> res;
  ConstSparseSourceArray sources;
  GetSmallAllocDataSources(attr_name, sources);
  absl::flat_hash_set<ObjectId> visited_ids;
  for (const SparseSource* source : sources) {
    for (const auto& [obj, value] : source->GetAll()) {
      if (bool inserted = visited_ids.insert(obj).second; inserted) {
        res.push_back({obj, value});
      }
    }
  }
  return res;
}

absl::StatusOr<DataBagContent::AttrContent> DataBagImpl::ExtractAttrContent(
    absl::string_view attr_name, const DataBagIndex::AttrIndex& index) const {
  DataBagContent::AttrContent content;
  if (index.with_small_allocs) {
    content.items = ExtractSmallAllocAttrContent(attr_name);
  }
  bool is_fully_frozen = true;
  for (const DataBagImpl* db = this; db != nullptr;
       db = db->parent_data_bag_.get()) {
    if (!db->IsFrozen()) {
      is_fully_frozen = false;
      break;
    }
  }
  for (AllocationId alloc : index.allocations) {
    ConstDenseSourceArray dense_sources;
    ConstSparseSourceArray sparse_sources;
    int64_t size = GetAttributeDataSources(alloc, attr_name, dense_sources,
                                           sparse_sources);
    if (size == 0) {
      continue;
    }
    if (dense_sources.empty()) {
      if (sparse_sources.size() == 1) {
        for (const auto& [obj, value] : sparse_sources.front()->GetAll()) {
          content.items.push_back({obj, value});
        }
      } else {
        absl::flat_hash_set<ObjectId> visited_ids;
        for (const SparseSource* source : sparse_sources) {
          for (const auto& [obj, value] : source->GetAll()) {
            if (bool inserted = visited_ids.insert(obj).second; inserted) {
              content.items.push_back({obj, value});
            }
          }
        }
      }
    } else if (sparse_sources.empty()) {
      DCHECK_EQ(dense_sources.size(), 1);
      content.allocs.push_back(
          {alloc, dense_sources[0]->GetAll(/*copy=*/!is_fully_frozen)});
    } else {
      auto objects = DataSliceImpl::ObjectsFromAllocation(alloc, size);
      ASSIGN_OR_RETURN(
          auto values,
          GetAttributeFromSources(objects, dense_sources, sparse_sources));
      content.allocs.push_back({alloc, std::move(values)});
    }
  }
  std::sort(content.items.begin(), content.items.end(),
            [](const DataBagContent::AttrItemContent& lhs,
               const DataBagContent::AttrItemContent& rhs) {
              return lhs.object_id < rhs.object_id;
            });
  return content;
}

absl::StatusOr<DataBagStatistics> DataBagImpl::GetStatistics() const {
  const DataBagIndex index = CreateIndex();

  DataBagStatistics stats;

  // Lists
  for (AllocationId alloc : index.lists) {
    DCHECK(alloc.IsListsAlloc());
    if (const std::shared_ptr<DataListVector>* list_vector =
            DataBagImpl::GetConstListsOrNull(alloc);
        list_vector != nullptr) {
      for (size_t list_id = 0; list_id < (*list_vector)->size(); ++list_id) {
        // Only count non empty list to users for avoiding confusion because:
        // 1. Empty lists created by `kd.list_like` are not stored in the
        // data bag.
        // 2. Allocation size is usually larger than user requested and the
        // trailing parts are empty and invisible to users.
        const DataList* list = (*list_vector)->Get(list_id);
        if (list != nullptr && !list->empty()) {
          stats.total_items_in_lists += list->size();
          ++stats.total_non_empty_lists;
        }
      }
    }
  }

  stats.attr_values_sizes.reserve(index.attrs.size());
  // Dicts and explicit schemas in small allocs
  for (AllocationId alloc : index.dicts) {
    bool is_dict = alloc.IsDictsAlloc();
    bool is_schema = alloc.IsSchemasAlloc();
    DCHECK(is_dict || is_schema);
    if (is_schema && !alloc.IsSmall()) {
      continue;
    }
    if (const std::shared_ptr<DictVector>* dict_vector =
            DataBagImpl::GetConstDictsOrNull(alloc);
        dict_vector != nullptr) {
      (*dict_vector)
          ->ForEachDict([&](size_t /*i*/, const Dict& d) -> absl::Status {
            if (size_t dict_size = d.GetSizeNoFallbacks()) {
              if (is_dict) {
                stats.total_items_in_dicts += dict_size;
                ++stats.total_non_empty_dicts;
              } else {
                stats.total_explicit_schema_attrs += dict_size;
                ++stats.total_explicit_schemas;
              }
            }
            return absl::OkStatus();
          })
          .IgnoreError();
    }
  }

  // Attrs and explicit schemas in big allocs
  absl::flat_hash_set<internal::ObjectId> object_set;
  absl::flat_hash_map<internal::AllocationId, size_t> allocation_sizes;
  for (const auto& [attr_name, attr_index] : index.attrs) {
    size_t value_count = 0;
    size_t schemas_value_count = 0;

    if (attr_name.starts_with("__")) {
      continue;
    }
    if (attr_index.with_small_allocs) {
      ConstSparseSourceArray sources;
      GetSmallAllocDataSources(attr_name, sources);
      for (const SparseSource* source : sources) {
        for (const auto& [obj, value] : source->GetAll()) {
          object_set.insert(obj);
          if (value.has_value()) {
            ++value_count;
          }
        }
      }
    }
    for (const auto& alloc : attr_index.allocations) {
      ConstDenseSourceArray dense_sources;
      ConstSparseSourceArray sparse_sources;
      int64_t size = GetAttributeDataSources(alloc, attr_name, dense_sources,
                                             sparse_sources);

      allocation_sizes[alloc] = size;
      auto objects = DataSliceImpl::ObjectsFromAllocation(alloc, size);
      ASSIGN_OR_RETURN(
          auto values,
          GetAttributeFromSources(objects, dense_sources, sparse_sources));
      if (alloc.IsSchemasAlloc()) {
        schemas_value_count += values.present_count();
      } else {
        value_count += values.present_count();
      }
    }
    stats.total_explicit_schema_attrs += schemas_value_count;
    stats.attr_values_sizes[attr_name] += value_count;
  }

  for (ObjectId obj : object_set) {
    stats.entity_and_object_count +=
        allocation_sizes.contains(AllocationId(obj)) ? 0 : 1;
  }
  for (const auto& [alloc, size] : allocation_sizes) {
    if (alloc.IsSchemasAlloc()) {
      stats.total_explicit_schemas += size;
    } else {
      stats.entity_and_object_count += size;
    }
  }

  return stats;
}

absl::StatusOr<DataBagContent> DataBagImpl::ExtractContent(
    const DataBagIndex& index) const {
  DataBagContent content;

  // Lists
  for (AllocationId alloc : index.lists) {
    if (!alloc.IsListsAlloc()) {
      return absl::FailedPreconditionError("lists expected");
    }
    if (const std::shared_ptr<DataListVector>* list_vector =
            DataBagImpl::GetConstListsOrNull(alloc);
        list_vector != nullptr) {
      ASSIGN_OR_RETURN(content.lists.emplace_back(),
                       ListVectorToContent(alloc, **list_vector));
    }
  }

  // Dicts
  for (AllocationId alloc : index.dicts) {
    if (!alloc.IsDictsAlloc() && !alloc.IsSchemasAlloc()) {
      return absl::FailedPreconditionError("dicts or schemas expected");
    }
    if (const std::shared_ptr<DictVector>* dict_vector =
            DataBagImpl::GetConstDictsOrNull(alloc);
        dict_vector != nullptr) {
      size_t start_idx = content.dicts.size();
      // Visit only populated dicts to avoid O(capacity) lookups in sparse Map
      // mode.
      (*dict_vector)
          ->ForEachDict([&](size_t i, const Dict& dict) -> absl::Status {
            AddDictToContent(alloc.ObjectByOffset(i), dict, content.dicts);
            return absl::OkStatus();
          })
          .IgnoreError();
      if ((*dict_vector)->IsSparse()) {
        // Sparse Map iteration follows flat_hash_map order; sort by dict_id to
        // match the deterministic offset order of dense iteration.
        std::sort(content.dicts.begin() + start_idx, content.dicts.end(),
                  [](const DataBagContent::DictContent& lhs,
                     const DataBagContent::DictContent& rhs) {
                    return lhs.dict_id < rhs.dict_id;
                  });
      }
    }
  }

  // Attrs
  for (const auto& [attr_name, attr_index] : index.attrs) {
    ASSIGN_OR_RETURN(auto attr_content,
                     ExtractAttrContent(attr_name, attr_index));
    content.attrs.emplace(attr_name, std::move(attr_content));
  }

  return content;
}

int64_t DataBagImpl::GetApproxTotalSize() const {
  int64_t size = 0;

  auto add_sparse_source = [&size](const SparseSource& s) {
    size += static_cast<int64_t>(s.GetAll().size());
  };
  auto add_collection =
      [&size, &add_sparse_source](const SourceCollection& collection) {
        if (collection.mutable_dense_source != nullptr) {
          size += collection.mutable_dense_source->size();
        }
        if (collection.const_dense_source != nullptr) {
          size += collection.const_dense_source->size();
        }
        if (collection.mutable_sparse_source != nullptr) {
          add_sparse_source(*collection.mutable_sparse_source);
        }
      };

  for (const auto* db = this; db != nullptr; db = db->parent_data_bag_.get()) {
    for (const auto& [key, source_collection] : db->sources_) {
      add_collection(source_collection);
    }
    for (const auto& [key, source] : db->small_alloc_sources_) {
      add_sparse_source(source);
    }
    for (const auto& [key, lists] : db->lists_) {
      size += lists->GetOwnedItemCount();
    }
    for (const auto& [key, dicts] : db->dicts_) {
      size += dicts->GetOwnedItemCount();
    }
  }
  return size;
}

int64_t DataBagImpl::GetApproxTotalByteSize() const {
  int64_t size = 0;

  auto add_source = [&size]<class T>(const T* s) {
    if (s != nullptr) {
      MemoryStatsEntry stats = s->GetMemoryStats();
      size += stats.shallow_size + stats.strings_size;
    }
  };
  auto add_collection = [&add_source](const SourceCollection& collection) {
    add_source(collection.mutable_dense_source.get());
    add_source(collection.const_dense_source.get());
    add_source(collection.mutable_sparse_source.get());
  };

  auto add_lists = [&size](const DataListVector& lists) {
    MemoryStatsEntry stats;
    lists.AppendMemoryStats(stats);
    size += stats.shallow_size + stats.strings_size;
  };

  auto add_dicts = [&size](const DictVector& dicts) {
    MemoryStatsEntry stats;
    dicts.AppendMemoryStats(stats);
    size += stats.shallow_size + stats.strings_size;
  };

  for (const auto* db = this; db != nullptr; db = db->parent_data_bag_.get()) {
    for (const auto& [key, source_collection] : db->sources_) {
      add_collection(source_collection);
    }
    for (const auto& [key, source] : db->small_alloc_sources_) {
      add_source(&source);
    }
    for (const auto& [key, lists] : db->lists_) {
      add_lists(*lists);
    }
    for (const auto& [key, dicts] : db->dicts_) {
      add_dicts(*dicts);
    }
  }
  return size;
}

}  // namespace koladata::internal

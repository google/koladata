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
#include <pybind11/pybind11.h>

#include <cstddef>
#include <cstdint>
#include <utility>

#include "absl/base/thread_annotations.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "absl/synchronization/mutex.h"
#include "arolla/dense_array/dense_array.h"
#include "arolla/qtype/qtype_traits.h"
#include "arolla/qtype/typed_value.h"
#include "arolla/util/lru_cache.h"
#include "koladata/adoption_utils.h"
#include "koladata/data_bag.h"
#include "koladata/data_slice.h"
#include "koladata/data_slice_qtype.h"
#include "koladata/extract_utils.h"
#include "koladata/internal/data_item.h"
#include "koladata/internal/data_slice.h"
#include "koladata/internal/dtype.h"
#include "koladata/internal/object_id.h"
#include "koladata/internal/schema_utils.h"
#include "koladata/internal/slice_builder.h"
#include "py/arolla/abc/pybind11_utils.h"
#include "py/arolla/py_utils/py_utils.h"
#include "pybind11_abseil/absl_casters.h"

namespace koladata::python {
namespace {

namespace py = ::pybind11;

using ::arolla::TypedValue;
using ::koladata::DataSlice;
using ::koladata::internal::DataItem;
using ::koladata::internal::ObjectId;

// It is a wrapper around `arolla::LruCache<ObjectId, DataSlice>` with batched
// Get and Set operations.
class LruCacheWrapper {
 public:
  // extract_and_track_size=false => `capacity` is the number of elements.
  // extract_and_track_size=true  => `capacity` is the number of bytes.
  explicit LruCacheWrapper(size_t capacity, bool extract_and_track_size)
      : cache_(capacity), extract_and_track_size_(extract_and_track_size) {}

  // `keys_tv` must be a DataSlice of ObjectIds (i.e. entities or objects).
  // For each ObjectId `Get` looks up the corresponding value in the cache (or
  // MISSING if not in the cache) and returns them as a single DataSlice.
  // The schemas are aggregated with koladata::schema::CommonSchemaAggregator.
  absl::StatusOr<arolla::TypedValue> Get(TypedValue keys_tv) {
    arolla::python::ReleasePyGIL guard;
    ASSIGN_OR_RETURN(const DataSlice& keys_slice, keys_tv.As<DataSlice>());
    absl::MutexLock lock(mutex_);

    if (keys_slice.is_item()) {
      const DataSlice* res = nullptr;
      if (keys_slice.item().holds_value<ObjectId>()) {
        ObjectId key = keys_slice.item().value<ObjectId>();
        res = cache_.LookupOrNull(key);
      } else if (keys_slice.item().has_value()) {
        return absl::InvalidArgumentError("ObjectId expected");
      }
      if (res == nullptr) {
        ASSIGN_OR_RETURN(
            auto none,
            DataSlice::Create(DataItem(), DataItem(koladata::schema::kNone)));
        return TypedValue::FromValue(none);
      }
      return TypedValue::FromValue(*res);
    }

    if (keys_slice.slice().is_empty_and_unknown()) {
      ASSIGN_OR_RETURN(auto none, DataSlice::Create(
                                      keys_slice.slice(), keys_slice.GetShape(),
                                      DataItem(koladata::schema::kNone)));
      return TypedValue::FromValue(std::move(none));
    }

    if (keys_slice.slice().dtype() != arolla::GetQType<ObjectId>()) {
      return absl::InvalidArgumentError("ObjectId expected");
    }

    const arolla::DenseArray<ObjectId>& keys =
        keys_slice.slice().values<ObjectId>();

    koladata::internal::SliceBuilder bldr(keys.size());
    koladata::schema::CommonSchemaAggregator schema_agg;
    schema_agg.Add(koladata::schema::kNone);
    koladata::AdoptionQueue bags;
    keys.ForEachPresent(
        [&](int64_t offset, ObjectId key) ABSL_NO_THREAD_SAFETY_ANALYSIS {
          if (const DataSlice* v = cache_.LookupOrNull(key); v != nullptr) {
            DCHECK(v->is_item());
            bldr.InsertIfNotSetAndUpdateAllocIds(offset, v->item());
            bags.Add(v->GetBag());
            if (v->GetSchemaImpl() == koladata::schema::kNone) {
              return;
            }
            schema_agg.Add(v->GetSchemaImpl());
          }
        });

    ASSIGN_OR_RETURN(auto schema, std::move(schema_agg).Get());
    DataBagPtr db;
    DataSlice::Wholeness wholeness = DataSlice::Wholeness::kNotWhole;
    if (extract_and_track_size_) {
      // If we did per element extraction in Set, we merge them back. Each
      // cached value was already extracted, so the merged bag contains only
      // data reachable from `res` and can be marked whole to avoid redundant
      // extraction on subsequent coalesces.
      ASSIGN_OR_RETURN(db, bags.GetCommonOrMergedDb());
      if (db != nullptr) {
        wholeness = DataSlice::Wholeness::kWhole;
      }
    } else {
      // If there was no extraction, then we attach fallbacks instead of merging
      // for performance reasons. We expect that in most cases there will be
      // only one bag anyway.
      db = bags.GetBagWithFallbacks();
    }
    ASSIGN_OR_RETURN(
        DataSlice res,
        DataSlice::Create(std::move(bldr).Build(), keys_slice.GetShape(),
                          schema, std::move(db), wholeness));
    return TypedValue::FromValue(std::move(res));
  }

  // Add or update values in the cache.
  // `keys_tv` must be a DataSlice of ObjectIds. `values_tv` must be a DataSlice
  // with shape broadcastable to keys.
  // Each value in the `values_tv` slice will be stored to the cache with
  // the corresponding ObjectId from `keys_tv` as a key.
  // If the cache reaches max capacity, then the values not accessed for the
  // longest time  are removed.
  absl::Status Set(arolla::TypedValue keys_tv, arolla::TypedValue values_tv) {
    arolla::python::PyCancellationScope cancellation_scope;
    arolla::python::ReleasePyGIL guard;
    ASSIGN_OR_RETURN(const DataSlice& keys_slice, keys_tv.As<DataSlice>());
    ASSIGN_OR_RETURN(DataSlice values_slice, values_tv.As<DataSlice>());
    ASSIGN_OR_RETURN(values_slice,
                     BroadcastToShape(values_slice, keys_slice.GetShape()));
    DCHECK_EQ(values_slice.size(), keys_slice.size());
    if (keys_slice.IsEmpty() || values_slice.IsEmpty()) {
      return absl::OkStatus();
    }
    if (keys_slice.dtype() != arolla::GetQType<ObjectId>()) {
      return absl::InvalidArgumentError("ObjectId expected");
    }

    if (keys_slice.is_item()) {
      int64_t item_size = 1;
      if (extract_and_track_size_) {
        if (values_slice.GetBag() != nullptr) {
          ASSIGN_OR_RETURN(values_slice,
                           extract_utils_internal::Extract(values_slice));
        }
        item_size = values_slice.GetApproxByteSizeWithBag();
      }
      absl::MutexLock lock(mutex_);
      cache_.Put(keys_slice.item().value<ObjectId>(), std::move(values_slice),
                 item_size);
      return absl::OkStatus();
    }

    const arolla::DenseArray<ObjectId>& keys =
        keys_slice.slice().values<ObjectId>();
    const auto& values = values_slice.slice();
    for (size_t offset = 0; offset < keys.size(); ++offset) {
      if (!keys.present(offset)) {
        continue;
      }
      DataItem val = values[offset];
      if (!val.has_value()) {
        continue;
      }
      DataSlice val_slice = DataSlice::UnsafeCreate(
          std::move(val), values_slice.GetSchemaImpl(), values_slice.GetBag());
      int64_t item_size = 1;
      if (extract_and_track_size_) {
        if (val_slice.GetBag() != nullptr) {
          ASSIGN_OR_RETURN(val_slice,
                           extract_utils_internal::Extract(val_slice));
        }
        item_size = val_slice.GetApproxByteSizeWithBag();
      }
      absl::MutexLock lock(mutex_);
      cache_.Put(keys.values[offset], std::move(val_slice), item_size);
    }
    return absl::OkStatus();
  }

  void Clear() {
    absl::MutexLock lock(mutex_);
    cache_.Clear();
  }

 private:
  absl::Mutex mutex_;
  arolla::LruCache<ObjectId, DataSlice> cache_ ABSL_GUARDED_BY(mutex_);
  const bool extract_and_track_size_;
};

PYBIND11_MODULE(clib, m) {
  py::class_<LruCacheWrapper>(m, "LruCache", R"doc(
LRU cache Object/Entity -> DataSlice
)doc")
      .def(py::init<size_t, bool>(), py::arg("capacity"),
           py::arg("extract_and_track_size"))
      .def("__getitem__",
           [](LruCacheWrapper& self, TypedValue keys_tv) {
             return arolla::python::pybind11_unstatus_or(
                 self.Get(std::move(keys_tv)));
           })
      .def("__setitem__",
           [](LruCacheWrapper& self, TypedValue keys_tv, TypedValue values_tv) {
             arolla::python::pybind11_throw_if_error(
                 self.Set(std::move(keys_tv), std::move(values_tv)));
           })
      .def("clear", &LruCacheWrapper::Clear);
}

}  // namespace
}  // namespace koladata::python

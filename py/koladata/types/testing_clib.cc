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
#include <Python.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <utility>

#include "koladata/data_bag.h"
#include "koladata/data_slice.h"
#include "koladata/internal/data_item.h"
#include "koladata/internal/data_slice.h"
#include "koladata/internal/dtype.h"
#include "koladata/internal/object_id.h"
#include "koladata/internal/types_buffer.h"
#include "py/koladata/base/wrap_utils.h"
#include "py/koladata/types/data_slice.h"
#include "pybind11/pybind11.h"

namespace koladata::python {
namespace {

namespace py = pybind11;

std::atomic<int64_t> g_dtor_with_gil{0};
std::atomic<int64_t> g_dtor_without_gil{0};

struct GilObserver {
  ~GilObserver() {
    auto& c = PyGILState_Check() != 0 ? g_dtor_with_gil : g_dtor_without_gil;
    c.fetch_add(1, std::memory_order_relaxed);
  }
};

py::object WrapOrThrow(DataSlice ds) {
  PyObject* res = WrapPyDataSlice(std::move(ds));
  if (res == nullptr) {
    throw py::error_already_set();
  }
  return py::reinterpret_steal<py::object>(res);
}

const DataSlice& UnwrapOrThrow(py::handle py_ds) {
  const DataSlice* ds = UnwrapDataSlice(py_ds.ptr(), "ds");
  if (ds == nullptr) {
    throw py::error_already_set();
  }
  return *ds;
}

PYBIND11_MODULE(testing_clib, m) {
  m.def("attach_gil_observer", [](py::handle py_db) {
    std::optional<DataBagPtr> db = UnwrapDataBagPtr(py_db.ptr(), "db");
    if (!db.has_value()) {
      throw py::error_already_set();
    }
    if (*db == nullptr || (*db)->IsMutable()) {
      throw py::value_error("expected a non-null immutable DataBag");
    }
    (*db)->SetCachedMetadata(internal::AllocateSingleObject(),
                             std::make_shared<GilObserver>());
  });
  m.def("gil_observer_counts", [] {
    return std::pair{g_dtor_with_gil.load(std::memory_order_relaxed),
                     g_dtor_without_gil.load(std::memory_order_relaxed)};
  });
  m.def("is_cheap_to_destroy_data_slice", [](py::handle py_ds) {
    return IsCheapToDestroyDataSlice(UnwrapOrThrow(py_ds));
  });
  m.def("rewrap_data_slice",
        [](py::handle py_ds) { return WrapOrThrow(UnwrapOrThrow(py_ds)); });
  m.def("make_empty_with_types_buffer", [](size_t size) {
    internal::TypesBuffer tb;
    tb.InitAllUnset(size);
    return WrapOrThrow(*DataSlice::Create(
        internal::DataSliceImpl::CreateEmptyAndUnknownType(std::move(tb)),
        DataSlice::JaggedShape::FlatFromSize(size),
        internal::DataItem(schema::kObject)));
  });
}

}  // namespace
}  // namespace koladata::python

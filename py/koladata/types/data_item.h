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
#ifndef PY_KOLADATA_TYPES_DATA_ITEM_H_
#define PY_KOLADATA_TYPES_DATA_ITEM_H_

#include <Python.h>

#include "absl/base/nullability.h"

namespace koladata::python {

// Initialises the Python DataItem type (no-op if already initialised). Returns
// false and sets a Python exception on failure.
[[nodiscard]] bool InitPyDataItemType();

// Returns a borrowed reference to the Python DataItem type.
//
// Precondition: InitPyDataItemType() has succeeded, e.g. because
// the data_item_py_ext module has been imported.
PyTypeObject* absl_nonnull PyDataItem_Type();

}  // namespace koladata::python

#endif  // PY_KOLADATA_TYPES_DATA_ITEM_H_

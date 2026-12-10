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
#ifndef PY_KOLADATA_BASE_PY_CONVERSIONS_PY_CONTAINER_FACTORY_H_
#define PY_KOLADATA_BASE_PY_CONVERSIONS_PY_CONTAINER_FACTORY_H_

#include <Python.h>

#include "absl/base/nullability.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/types/span.h"
#include "py/arolla/py_utils/py_utils.h"

namespace koladata::python {

// Pre-allocates an empty Python `list` for converting a Koda list to
// `target_class` (for breaking circular references), or returns nullptr if
// `target_class` decays to `tuple` (which cannot be pre-allocated). Any
// `target_class` that does not decay to `tuple` (e.g. nullptr, `None`, `list`,
// `list[T]`, `Sequence[T]`) is treated as `list`; callers are responsible for
// validating `target_class` beforehand (e.g. via
// `DataClassesUtil::GetClassFieldType`). Must be called while holding the GIL.
absl::StatusOr<arolla::python::PyObjectPtr absl_nullable> PreallocatePySequence(
    PyObject* absl_nullable target_class);

// Builds a Python sequence (`list` or `tuple`) of `items` for `target_class`
// and stores it in `slot`. If `slot` holds a list returned by
// `PreallocatePySequence`, appends `items` to it in place; otherwise `slot`
// must be null, and a new sequence is created. As in `PreallocatePySequence`,
// any `target_class` that does not decay to `tuple` is built as a `list`;
// callers must validate `target_class` beforehand. Must be called while holding
// the GIL.
absl::Status BuildPySequence(
    arolla::python::PyObjectPtr absl_nullable& slot,
    PyObject* absl_nullable target_class,
    absl::Span<const arolla::python::PyObjectPtr absl_nonnull> items);

}  // namespace koladata::python

#endif  // PY_KOLADATA_BASE_PY_CONVERSIONS_PY_CONTAINER_FACTORY_H_

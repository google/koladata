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
#ifndef PY_KOLADATA_TYPES_DATA_SLICE_H_
#define PY_KOLADATA_TYPES_DATA_SLICE_H_

#include <Python.h>

#include "absl/base/nullability.h"
#include "koladata/data_slice.h"

namespace koladata::python {

// Initialises the Python DataSlice type (no-op if already initialised). Returns
// false and sets a Python exception on failure.
[[nodiscard]] bool InitPyDataSliceType();

// Returns a borrowed reference to the Python DataSlice type.
//
// Precondition: InitPyDataSliceType() has succeeded, e.g. because
// the data_slice_py_ext module has been imported.
PyTypeObject* absl_nonnull PyDataSlice_Type();

// Returns true iff `attr_name` can be accessed through:
//   getattr(slice, attr_name)
PyObject* absl_nullable PyDataSliceModule_is_compliant_attr_name(
    PyObject* /*module*/, PyObject* attr_name);

// Registers a name in method_name to be reserved as a method of the DataSlice
// class or its subclasses. For these registered method names, getattr will
// invoke a PyObject_GenericGetAttr.
//
// This must be called when adding new methods to the class or its subclasses in
// Python.
PyObject* absl_nullable PyDataSliceModule_register_reserved_class_method_name(
    PyObject* /*module*/, PyObject* method_name);

// Returns a frozenset of method names that are either defined on the CPython
// DataSlice implementation or specifically reserved using
// register_reserved_class_method_name.
PyObject* absl_nullable PyDataSliceModule_get_reserved_attrs(
    PyObject* /*module*/, PyObject* /*py_args*/);

// Advisory heuristic returning true if destroying `ds` is expected to be fast
// and bounded enough to run without releasing the Python GIL.
//
// Exposed in this header for testing purposes only.
bool IsCheapToDestroyDataSlice(const DataSlice& ds) noexcept;

}  // namespace koladata::python

#endif  // PY_KOLADATA_TYPES_DATA_SLICE_H_

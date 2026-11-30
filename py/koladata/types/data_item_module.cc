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

#include "py/arolla/py_utils/py_utils.h"
#include "py/koladata/types/data_item.h"

namespace koladata::python {
namespace {

using ::arolla::python::PyObjectPtr;

constexpr const char* kThisModuleName = "koladata.types.data_item";

struct PyModuleDef data_item = {
    PyModuleDef_HEAD_INIT,
    kThisModuleName,
    /*module docstring*/ "A DataItem definition.",
    -1,
    /*methods=*/nullptr,
};

// NOTE: This PyInit function must be named this way
// (PyInit_{py_extension.name}). Otherwise it does not get initialized.
PyMODINIT_FUNC PyInit_data_item_py_ext(void) {
  auto m = PyObjectPtr::Own(PyModule_Create(&data_item));
  if (m == nullptr) {
    return nullptr;
  }
  if (!InitPyDataItemType() ||
      PyModule_AddType(m.get(), PyDataItem_Type()) < 0) {
    return nullptr;
  }
  return m.release();
}

}  // namespace
}  // namespace koladata::python

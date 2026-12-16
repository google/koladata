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

#include <cstddef>
#include <optional>
#include <vector>

#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "absl/types/span.h"
#include "py/arolla/abc/pybind11_utils.h"
#include "py/arolla/py_utils/py_utils.h"
#include "py/koladata/base/py_conversions/dataclasses_util.h"
#include "py/koladata/base/py_conversions/py_container_factory.h"
#include "pybind11/pytypes.h"
#include "pybind11/stl.h"
#include "pybind11_abseil/absl_casters.h"
namespace koladata::python {
namespace {
namespace py = pybind11;

std::vector<PyObject*> ToPyObjects(absl::Span<const py::handle> handles) {
  std::vector<PyObject*> res;
  res.reserve(handles.size());
  for (const auto& h : handles) {
    res.push_back(h.ptr());
  }
  return res;
}

std::vector<arolla::python::PyObjectPtr> ToPyObjectPtrs(
    absl::Span<const py::handle> handles) {
  std::vector<arolla::python::PyObjectPtr> res;
  res.reserve(handles.size());
  for (const auto& h : handles) {
    res.push_back(arolla::python::PyObjectPtr::NewRef(h.ptr()));
  }
  return res;
}

PYBIND11_MODULE(testing_clib, m) {
  m.def(
      "preallocate_py_sequence",
      [](py::handle target_class) -> py::object {
        arolla::python::PyObjectPtr res =
            arolla::python::pybind11_unstatus_or(PreallocatePySequence(
                target_class.is_none() ? nullptr : target_class.ptr()));
        if (res == nullptr) {
          return py::none();
        }
        return py::reinterpret_steal<py::object>(res.release());
      },
      py::arg("target_class") = py::none());
  m.def("build_py_sequence",
        [](py::handle slot, py::handle target_class,
           absl::Span<const py::handle> items) -> py::object {
          arolla::python::PyObjectPtr py_slot;
          if (!slot.is_none()) {
            py_slot = arolla::python::PyObjectPtr::NewRef(slot.ptr());
          }
          arolla::python::pybind11_throw_if_error(BuildPySequence(
              py_slot, target_class.is_none() ? nullptr : target_class.ptr(),
              ToPyObjectPtrs(items)));
          return py::reinterpret_steal<py::object>(py_slot.release());
        });

  py::class_<PyKeyValueFactory>(m, "PyKeyValueFactory")
      .def_static("dict", &PyKeyValueFactory::Dict,
                  py::return_value_policy::reference)
      .def_static(
          "simple_namespace",
          []() {
            return arolla::python::pybind11_unstatus_or(
                PyKeyValueFactory::SimpleNamespace());
          },
          py::return_value_policy::reference)
      .def_static("for_target_class",
                  [](py::handle target_class) {
                    return arolla::python::pybind11_unstatus_or(
                        PyKeyValueFactory::ForTargetClass(target_class.ptr()));
                  })
      .def("requires_string_keys", &PyKeyValueFactory::requires_string_keys)
      .def("preallocate",
           [](const PyKeyValueFactory& self) -> py::object {
             arolla::python::PyObjectPtr res =
                 arolla::python::pybind11_unstatus_or(self.Preallocate());
             if (res == nullptr) {
               return py::none();
             }
             return py::reinterpret_steal<py::object>(res.release());
           })
      .def("build",
           [](const PyKeyValueFactory& self, py::handle slot,
              absl::Span<const py::handle> keys,
              absl::Span<const py::handle> values) -> py::object {
             arolla::python::PyObjectPtr py_slot;
             if (!slot.is_none()) {
               py_slot = arolla::python::PyObjectPtr::NewRef(slot.ptr());
             }
             arolla::python::pybind11_throw_if_error(self.Build(
                 py_slot, ToPyObjects(keys), ToPyObjectPtrs(values)));
             return py::reinterpret_steal<py::object>(py_slot.release());
           });

  py::class_<DataClassesUtil>(m, "DataClassesUtil")
      .def(py::init<>())
      .def("get_py_str",
           [](DataClassesUtil& self, absl::string_view str) -> py::object {
             PyObject* py_obj =
                 arolla::python::pybind11_unstatus_or(self.GetPyStr(str));
             return py::reinterpret_borrow<py::object>(py_obj);
           })
      .def("get_class_field_type",
           [](DataClassesUtil& self, py::handle py_class,
              absl::string_view attr_name) -> py::object {
             absl::StatusOr<std::optional<DataClassesUtil::FieldTypeDescriptor>>
                 field_type = self.GetClassFieldType(
                     arolla::python::PyObjectPtr::NewRef(py_class.ptr()),
                     attr_name);

             if (!field_type.ok()) {
               arolla::python::SetPyErrFromStatus(field_type.status());
               throw pybind11::error_already_set();
             }
             if (!field_type->has_value()) {
               return py::none();
             }
             auto type = py::reinterpret_steal<py::object>(
                 field_type->value().type.release());
             auto is_optional = py::bool_(field_type->value().is_optional);
             return py::make_tuple(type, is_optional);
           })
      .def("maybe_decay_optional",
           [](DataClassesUtil& self, py::handle py_class) -> py::tuple {
             absl::StatusOr<DataClassesUtil::FieldTypeDescriptor> field_type =
                 self.MaybeDecayOptional(
                     arolla::python::PyObjectPtr::NewRef(py_class.ptr()));

             if (!field_type.ok()) {
               arolla::python::SetPyErrFromStatus(field_type.status());
               throw pybind11::error_already_set();
             }

             auto type =
                 py::reinterpret_steal<py::object>(field_type->type.release());
             auto is_optional = py::bool_(field_type->is_optional);
             return py::make_tuple(type, is_optional);
           })
      .def(
          "get_attr_values",
          [](DataClassesUtil& self, py::handle dataclass_obj,
             absl::Span<const absl::string_view> attr_names)
              -> std::vector<py::object> {
            auto attr_values = arolla::python::pybind11_unstatus_or(
                self.GetAttrValues(dataclass_obj.ptr(), attr_names));
            std::vector<py::object> res;
            res.reserve(attr_names.size());
            for (size_t i = 0; i < attr_names.size(); ++i) {
              res.push_back(py::reinterpret_borrow<py::object>(attr_values[i]));
            }
            return res;
          })
      .def("create_class_instance_kwargs",
           [](DataClassesUtil& self, py::handle py_class,
              absl::Span<const absl::string_view> attr_names,
              absl::Span<const py::handle> attr_values) -> py::object {
             std::vector<arolla::python::PyObjectPtr> attr_values_ptrs;
             for (const auto& attr_value : attr_values) {
               attr_values_ptrs.push_back(
                   arolla::python::PyObjectPtr::NewRef(attr_value.ptr()));
             }
             auto res = arolla::python::pybind11_unstatus_or(
                 self.CreateClassInstanceKwargs(
                     arolla::python::PyObjectPtr::NewRef(py_class.ptr()),
                     attr_names, attr_values_ptrs));
             return py::reinterpret_steal<py::object>(res.release());
           });
}
}  // namespace
}  // namespace koladata::python

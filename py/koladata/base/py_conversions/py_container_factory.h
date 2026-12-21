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

#include <memory>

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

// Constructs Python key-value containers (`dict`, `types.SimpleNamespace`,
// dataclasses, `dict` subclasses, and arbitrary callables).
//
// In the common case, callers skip `Preallocate` and pass a null `slot` to
// `Build`, which allocates and initializes the instance immediately. To break
// circular references, callers first call `Preallocate` to obtain an empty
// instance and later pass that `slot` to `Build` to populate it in place.
//
// Some factories do not support preallocation; their `Preallocate` returns
// nullptr, so they cannot be used to break circular references.
//
// Holds references to Python objects, so all operations (including destruction)
// require holding the GIL.
class PyKeyValueFactory {
 public:
  virtual ~PyKeyValueFactory() = default;

  PyKeyValueFactory(const PyKeyValueFactory&) = delete;
  PyKeyValueFactory& operator=(const PyKeyValueFactory&) = delete;

  // Built-in singleton factory for plain Python dicts.
  static const PyKeyValueFactory* absl_nonnull Dict();
  // Built-in singleton factory for `types.SimpleNamespace`.
  static absl::StatusOr<const PyKeyValueFactory* absl_nonnull>
  SimpleNamespace();

  // Parses a user-provided `dict_factory` (`fn(d)`) or `obj_factory`
  // (`fn(**attrs)`) callable argument. Returns nullptr for `None`, or a
  // `TypeError` status on invalid input.
  //
  // Only `dict` and (for `FromObjArg`) `types.SimpleNamespace` support
  // preallocation (circular references); all other callables construct objects
  // in one step (`Preallocate()` returns nullptr).
  static absl::StatusOr<std::unique_ptr<PyKeyValueFactory> absl_nullable>
  FromDictArg(PyObject* absl_nonnull arg);
  static absl::StatusOr<std::unique_ptr<PyKeyValueFactory> absl_nullable>
  FromObjArg(PyObject* absl_nonnull arg);

  // Returns a factory for converting a Koda dict or entity to `target_class`
  // (decaying `GenericAlias` such as `dict[K, V]` first).
  //
  // Supports classes constructible as `cls({k1: v1, ...})` (for `dict`
  // subclasses) or `cls(k1=v1, ...)` (otherwise, e.g. dataclasses,
  // `types.SimpleNamespace`, or callables). If the class uses the default
  // `__new__` (and default metaclass `__call__`), `Preallocate` constructs an
  // empty instance via `cls.__new__(cls)` and `Build` initializes it via
  // `slot.__init__(...)` (with direct fast paths for `dict` and
  // `types.SimpleNamespace`); otherwise `Preallocate` returns nullptr and
  // `Build` calls `cls` directly.
  static absl::StatusOr<std::unique_ptr<PyKeyValueFactory> absl_nonnull>
  ForTargetClass(PyObject* absl_nonnull target_class);

  // Returns true if `Build` requires keys to be Python `str` (when passed as
  // keyword arguments or attributes), and false when arbitrary keys are
  // accepted (e.g. `dict` targets).
  bool requires_string_keys() const { return requires_string_keys_; }

  // Optional Phase 1 (for circular references): returns an empty instance to be
  // populated by `Build`, or nullptr if the factory constructs objects in one
  // step.
  virtual absl::StatusOr<arolla::python::PyObjectPtr absl_nullable>
  Preallocate() const = 0;

  // Phase 2: `slot` must be null or the result of `Preallocate`, `keys.size()`
  // must equal `values.size()`, and `keys` must contain unique keys. If `slot`
  // is not null, the pre-allocated instance is populated in place; otherwise, a
  // new object is constructed and stored into `slot`.
  virtual absl::Status Build(
      arolla::python::PyObjectPtr absl_nullable& slot,
      absl::Span<PyObject* absl_nonnull const> keys,
      absl::Span<const arolla::python::PyObjectPtr absl_nonnull> values)
      const = 0;

 protected:
  explicit PyKeyValueFactory(bool requires_string_keys)
      : requires_string_keys_(requires_string_keys) {}

 private:
  bool requires_string_keys_;
};

}  // namespace koladata::python

#endif  // PY_KOLADATA_BASE_PY_CONVERSIONS_PY_CONTAINER_FACTORY_H_

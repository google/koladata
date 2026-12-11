# Copyright 2025 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""User-facing module for Koda extensions."""

import sys as _sys
import types as _py_types
import typing as _typing

from koladata import kd as _kd
from koladata.expr import tracing_mode as _tracing_mode
from koladata.ext import kde_operators as _kde_operators
from koladata.ext import py_cloudpickle as _py_cloudpickle
from koladata.ext.contrib import functions as _contrib_functions
from koladata.operators import eager_op_utils as _eager_op_utils

_HAS_DYNAMIC_ATTRIBUTES = True

_tracing_config = {}
_dispatch = lambda eager, tracing: _tracing_mode.configure_tracing(
    _tracing_config, eager=eager, tracing=tracing
)
_eager_only = lambda obj: _tracing_mode.eager_only(_tracing_config, obj)
_same_when_tracing = lambda obj: _tracing_mode.same_when_tracing(
    _tracing_config, obj
)


# CamelCase versions in ext since we're still not sure what we will eventually
# recommend, and 'kd' is consistently lowercase for all operations.
Fn = _eager_only(_kd.fn)
PyFn = _eager_only(_kd.py_fn)

py_cloudpickle = _eager_only(_py_cloudpickle.py_cloudpickle)


def _init_ops_and_containers():
  kd_ext_ops = _kde_operators.kd_ext
  for op_or_container_name in dir(kd_ext_ops):
    globals()[op_or_container_name] = _dispatch(
        eager=getattr(kd_ext_ops, op_or_container_name),
        tracing=getattr(_kde_operators.kde_ext, op_or_container_name),
    )


_init_ops_and_containers()


def _load_functions(namespace: str, module: _py_types.ModuleType):
  """Overrides an operator container with functions from the provided module."""
  fake_module = _py_types.SimpleNamespace(
      **{attr: getattr(module, attr) for attr in module.__dir__()}
  )
  return _dispatch(
      eager=_eager_op_utils.add_overrides(globals()[namespace], fake_module),
      tracing=getattr(_kde_operators.kde_ext, namespace),
  )


# SimpleNamespace that lazily imports a Python module on first access
# (unrelated to `kd_ext.lazy`, which exposes Arolla Expr operators).
class _LazyImportNamespace(_py_types.SimpleNamespace):  # pylint: disable=missing-class-docstring
  # Omit __init__ so SimpleNamespace.__reduce__ / copy.copy() keeps working.

  def _load(self):
    loader = self.__dict__.get('_loader')
    if loader is not None:
      mod = loader()
      # Populate before popping '_loader' for thread-safe concurrent access.
      self.__dict__.update({attr: getattr(mod, attr) for attr in mod.__dir__()})
      self.__dict__.pop('_loader', None)

  # Load the module docstring when inspect.getdoc() runs on an unloaded
  # namespace.
  @property
  def __doc__(self) -> str | None:  # pyrefly: ignore[bad-override]
    self._load()
    return self.__dict__.get('__doc__', _py_types.SimpleNamespace.__doc__)

  def __getattr__(self, name: str) -> _typing.Any:
    self._load()
    return super().__getattribute__(name)

  def __dir__(self) -> list[str]:
    self._load()
    return list(self.__dict__)


def _lazy_import_namespace(
    loader: _typing.Callable[[], _py_types.ModuleType],
):
  return _eager_only(_LazyImportNamespace(_loader=loader))


# pylint: disable=g-import-not-at-top
@_lazy_import_namespace
def npkd():
  from koladata.ext import npkd as mod

  return mod


@_lazy_import_namespace
def pdkd():
  from koladata.ext import pdkd as mod

  return mod


@_lazy_import_namespace
def nested_data():
  from koladata.ext import nested_data as mod

  return mod


@_lazy_import_namespace
def storage():
  from koladata.ext.storage import storage as mod

  return mod


@_lazy_import_namespace
def vis():
  from koladata.ext import vis as mod

  return mod


contrib = _load_functions('contrib', _contrib_functions)


@_lazy_import_namespace
def kv():
  from koladata.ext.view import kv as mod

  return mod


@_lazy_import_namespace
def pseudo_random():
  from koladata.ext.pseudo_random import pseudo_random as mod

  return mod


@_lazy_import_namespace
def tqdm():
  from koladata.ext.tqdm import kd_ext_tqdm as mod

  return mod


@_lazy_import_namespace
def functor():
  from koladata.ext.functor import functor as mod

  return mod


# pylint: enable=g-import-not-at-top


lazy = _eager_only(_kde_operators.kde_ext)
eager = _same_when_tracing(_py_types.ModuleType('eager'))


__all__ = [api for api in globals().keys() if not api.startswith('_')]


def __dir__():  # pylint: disable=invalid-name
  return __all__


# `eager` has eager versions of everything, available even in tracing mode.
def _set_up_eager():
  for name in __all__:
    if name != 'eager':
      setattr(eager, name, globals()[name])
  eager.__all__ = [x for x in __all__ if x != 'eager']
  eager.__dir__ = lambda: eager.__all__


_set_up_eager()

# Set up the tracing mode machinery. This must be the last thing in this file.
if not _typing.TYPE_CHECKING:
  _sys.modules[__name__] = _tracing_mode.prepare_module_for_tracing(
      _sys.modules[__name__], _tracing_config
  )

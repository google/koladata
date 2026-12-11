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

import inspect
import sys

from absl.testing import absltest
from koladata import kd_ext
from koladata.expr import tracing_mode


def _try_access_pdkd_in_tracing_mode() -> str | None:
  with tracing_mode.enable_tracing():
    try:
      _ = kd_ext.pdkd
    except AttributeError as e:
      return str(e)
  return None


# Snapshot loaded modules right after importing kd_ext (and inspecting its
# namespace listings / tracing-mode access) before any test triggers deferred
# submodule imports.
dir(kd_ext)
dir(kd_ext.eager)
_ = kd_ext.pdkd
_ = kd_ext.eager.pdkd
_TRACING_ACCESS_ERROR = _try_access_pdkd_in_tracing_mode()
_MODULES_AFTER_KD_EXT_IMPORT = frozenset(sys.modules)

# Capture __doc__ on an unloaded namespace before any other test loads it.
_PDKD_DOC = inspect.getdoc(kd_ext.pdkd)
_PDKD_LOADED_BY_DOC = 'koladata.ext.pdkd' in sys.modules

# Capture dir() on an unloaded namespace before any other test loads it.
_FUNCTOR_DIR = dir(kd_ext.functor)
_FUNCTOR_LOADED_BY_DIR = 'koladata.ext.functor.functor' in sys.modules


class KdExtLazyImportsTest(absltest.TestCase):

  def test_deferred_submodules_not_imported(self):
    deferred_modules = {
        'koladata.ext.functor.functor',
        'koladata.ext.nested_data',
        'koladata.ext.npkd',
        'koladata.ext.pdkd',
        'koladata.ext.pseudo_random.pseudo_random',
        'koladata.ext.storage.storage',
        'koladata.ext.tqdm.kd_ext_tqdm',
        'koladata.ext.view.kv',
        'koladata.ext.vis',
        'IPython',
        'numpy',
        'optree',
        'pandas',
        'tqdm',
    }
    self.assertEmpty(_MODULES_AFTER_KD_EXT_IMPORT & deferred_modules)

  def test_tracing_mode_access_raises(self):
    self.assertEqual(
        _TRACING_ACCESS_ERROR,
        "attribute 'pdkd' is not available in tracing mode on"
        " 'koladata.kd_ext'",
    )

  def test_doc_loads_namespace(self):
    self.assertTrue(_PDKD_LOADED_BY_DOC)
    pdkd_doc = _PDKD_DOC
    self.assertIsNotNone(pdkd_doc)
    self.assertIn('pandas', pdkd_doc.lower())

  def test_dir_loads_namespace(self):
    self.assertTrue(_FUNCTOR_LOADED_BY_DIR)
    self.assertIn('to_py', _FUNCTOR_DIR)
    self.assertNotIn('_loader', _FUNCTOR_DIR)

  def test_missing_attr_raises(self):
    with self.assertRaisesRegex(
        AttributeError, "has no attribute 'nonexistent_attr'"
    ):
      getattr(kd_ext.nested_data, 'nonexistent_attr')


if __name__ == '__main__':
  absltest.main()

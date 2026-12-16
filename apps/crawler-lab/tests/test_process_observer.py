import runpy
import sys
from types import ModuleType
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch
from process_observer import command_line, record_raylet


class Process:
    def __init__(self, value): self.value = value
    def cmdline(self):
        if isinstance(self.value, Exception): raise self.value
        return self.value


class ProcessObserverContracts(unittest.TestCase):
    def test_private_ray_gateway_owns_workers_in_both_connection_modes(self):
        script = Path(__file__).resolve().parents[1] / 'deploy/ray_gateway.py'
        for target in ['', '127.0.0.1:12345']:
            with self.subTest(target=target):
                ray = ModuleType('ray')
                ray.shutdown = Mock()
                gateway = ModuleType('parrot_protocol.ray_gw')
                gateway.serve = Mock(side_effect=KeyboardInterrupt)
                with patch.dict(sys.modules, {'ray': ray, 'parrot_protocol.ray_gw': gateway}), \
                        patch.object(sys, 'argv', [str(script), '/tmp/private-ray', target]), \
                        patch('signal.signal'):
                    runpy.run_path(str(script))
                gateway.serve.assert_called_once()
                options = gateway.serve.call_args.kwargs
                self.assertIs(options.get('owned_workers'), True)
                self.assertEqual(options['ray_kwargs']['address'], 'local')
                self.assertEqual(options['parrot_addr'], target or None)
                ray.shutdown.assert_called_once_with()

    def test_only_the_installed_raylet_executable_proves_runtime_presence(self):
        with TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            raylet = root / 'installed' / 'raylet'
            raylet.parent.mkdir()
            raylet.touch()
            alias = root / 'alias'
            alias.symlink_to(raylet)
            row = {'command': ['python', '--raylet-name=/tmp/raylet.sock']}
            for executable in ('', sys.executable, str(root / 'other' / 'raylet')):
                record_raylet(row, executable, raylet)
                self.assertNotIn('raylet_executable', row)
            record_raylet(row, str(alias), raylet)
            record_raylet(row, '', raylet)
            self.assertEqual(row['raylet_executable'], str(alias))

    def test_exiting_macos_process_keeps_an_explicit_metadata_marker(self):
        process = Process(OSError(0, 'Undefined error: 0 (originated from sysctl(KERN_PROCARGS2))'))
        with patch('process_observer.sys.platform', 'darwin'):
            self.assertEqual(command_line(process), ['<command unavailable: macOS process-exit sysctl race>'])

    def test_unrelated_errors_propagate_and_success_preserves_arguments(self):
        self.assertEqual(command_line(Process(['python3', 'gateway.py'])), ['python3', 'gateway.py'])
        for platform, error in [('darwin', OSError(1, 'permission')), ('darwin', OSError(0, 'different syscall')),
                                ('linux', OSError(0, 'sysctl(KERN_PROCARGS2)'))]:
            with self.subTest(platform=platform, error=error), patch('process_observer.sys.platform', platform):
                with self.assertRaises(OSError): command_line(Process(error))

"""Live document allowlist changes must work without recreating the HTTP server."""
import importlib.util
import json
from pathlib import Path
import tempfile
import threading
import unittest
from urllib.error import HTTPError
from urllib.request import urlopen

SPEC = importlib.util.spec_from_file_location('progress_tracker', Path(__file__).resolve().parents[1] / 'progress_tracker.py')
tracker = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(tracker)


class TaskDetails(unittest.TestCase):
    def test_verified_task_must_be_named_in_the_pinned_report(self):
        with tempfile.TemporaryDirectory(prefix='parrot-tracker-verdict-') as directory:
            root = Path(directory)
            docs = root / 'docs'
            progress = docs / 'progress'
            progress.mkdir(parents=True)
            task_id = 'T00-01'
            task = (f'### {task_id} 原始报告裁定\n状态：已验证\n剩余人日：0-0\n依赖：无\n'
                    '已做：完成检查\n待做：无\n验收：报告指名本任务\n证据：receipt\n')
            for filename in ('TASKS.md', 'EXECUTION-PLAN.md'):
                (docs / filename).write_text(task, encoding='utf-8')
            def save(path, value):
                path.write_text(json.dumps(value), encoding='utf-8')
            save(progress / 'config.json', {
                'schema_version': 1, 'project_name': 'verdict', 'scope': 'test', 'port': 0,
                'repositories': {'main': '.'}, 'phases': {'T00': '验收'},
                'documents': {'tasks': {'name': 'tasks', 'repository': 'main', 'path': 'docs/TASKS.md'}},
            })
            save(progress / 'scope.json', {'schema_version': 1, 'revision': 'test',
                                           'active_task_ids': [task_id], 'removed_tasks': []})
            report = docs / 'report.json'
            batch = dict(id='receipt', title='证据', detail='实际裁定', repository='main',
                         report='docs/report.json', document='tasks', task_ids=[task_id],
                         verified_task_ids=[task_id])
            notes = dict(schema_version=1, updated='2026-11-27', scope_change='test', headline='test',
                         current_task_id=task_id, current_detail='test', boundary='test', queue=[task_id],
                         delivery_groups=[], batches=[batch], limits=[])
            cases = [
                ({}, False),
                ({'verified_task_ids': []}, False),
                ({'verified_task_ids': ['T00-02']}, False),
                ({'verified_task_ids': task_id}, False),
                ({'verified_task_ids': [task_id], 'passed': False}, False),
                ({'verified_task_ids': [task_id], 'stages': [{'exit_code': 1}]}, False),
                ({'verified_task_ids': [task_id], 'success': False}, False),
                ({'verified_task_ids': [task_id], 'stages': [{'passed': True, 'expected_exit': 101}]}, False),
                ({'verified_task_ids': [task_id], 'stages': [{'actual_exit': 0, 'expected_exit': 101}]}, False),
                ({'verified_task_ids': [task_id]}, True),
                ({'verified_task_ids': [task_id], 'stages': [{'code': 101, 'expected_code': 101}]}, True),
            ]
            for fields, valid in cases:
                with self.subTest(fields=fields):
                    raw = {'passed': True, **fields}
                    save(report, raw)
                    batch['sha256'] = tracker.digest(report)
                    save(progress / 'current.json', notes)
                    if valid:
                        state = tracker.load_state(root)
                        self.assertEqual(state['states'], {'已验证': 1})
                        self.assertEqual(state['notes']['queue'], [])
                    else:
                        with self.assertRaisesRegex(ValueError, '裁定'):
                            tracker.load_state(root)

            active = task.replace('状态：已验证', '状态：进行中').replace('剩余人日：0-0', '剩余人日：1-1')
            for filename in ('TASKS.md', 'EXECUTION-PLAN.md'):
                (docs / filename).write_text(active, encoding='utf-8')
            batch['verified_task_ids'] = []
            for fields, outcome in [
                ({}, 'unverified'), ({'passed': False}, 'failed'), ({'passed': True}, 'passed'),
                ({'passed': True, 'stages': [{'exit_code': 1}]}, 'failed'),
                ({'passed': True, 'stages': [{'commands': ['a', 'b'], 'exit_codes': [0, 1]}]}, 'failed'),
                ({'passed': True, 'stages': [{'log': 'run.log'}]}, 'unverified'),
                ({'passed': True, 'stages': [{'expected_failure': 'duplicate', 'log': 'old.log'}]}, 'unverified'),
                ({'passed': True, 'stages': [{'commands': ['a', 'b'], 'exit_codes': [0, 0]}]}, 'passed'),
                ({'passed': True, 'stages': [{'passed': 4, 'failed': 1}]}, 'failed'),
                ({'passed': True, 'stages': [{'expected_code': 101}]}, 'unverified'),
                ({'passed': True, 'stages': [{'exit_code': False}]}, 'failed'),
                ({'passed': True, 'stages': [{'exit_code': 0, 'actual_exit': 1}]}, 'failed'),
                ({'passed': True, 'stages': [{'exit_code': 0, 'expected_exit': 1, 'expected_code': 0}]}, 'failed'),
                ({'passed': True, 'stages': [{'actual_exit': 101, 'expected_exit': 101}]}, 'passed'),
                ({'passed': True, 'stages': [{'success': False}]}, 'failed'),
            ]:
                with self.subTest(outcome=outcome, fields=fields):
                    save(report, fields)
                    batch['sha256'] = tracker.digest(report)
                    save(progress / 'current.json', notes)
                    state = tracker.load_state(root)['notes']
                    self.assertEqual([t['id'] for t in state['queue']], [task_id])
                    self.assertEqual(state['batches'][0]['outcome'], outcome)
                    self.assertEqual(state['batches'][0]['passed'], outcome == 'passed')
            batch['task_ids'] = []
            save(progress / 'current.json', notes)
            with self.assertRaisesRegex(ValueError, '任务范围'):
                tracker.load_state(root)
            batch['task_ids'] = [task_id]
            save(progress / 'current.json', notes)
            (docs / 'TASKS.md').write_text(active.replace('证据：receipt', '证据：无'), encoding='utf-8')
            with self.assertRaisesRegex(ValueError, 'T00-01.*receipt'):
                tracker.load_state(root)

            step = '- 小步 T00-01.01 | 已验证 | 复现 | 命中旧版本退出码 | receipt\n'
            def set_steps(body, steps):
                (docs / 'TASKS.md').write_text(body + steps, encoding='utf-8')
                (docs / 'EXECUTION-PLAN.md').write_text(body, encoding='utf-8')

            save(report, {'passed': True, 'verified_task_ids': [task_id]})
            batch['sha256'] = tracker.digest(report)
            save(progress / 'current.json', notes)
            set_steps(active, step)
            state = tracker.load_state(root)
            self.assertEqual(state['step_summary']['states']['已验证'], 1)
            self.assertEqual(state['tasks'][0]['status'], '进行中')
            for bad in [step + step, step.replace('01.01', '02.01'), step.replace('receipt', '无'),
                        step.replace('receipt', 'unknown'), step.replace('已验证', '完成')]:
                with self.subTest(bad=bad), self.assertRaises(ValueError):
                    set_steps(active, bad)
                    tracker.load_state(root)
            batch['task_ids'] = []
            save(progress / 'current.json', notes)
            set_steps(active.replace('证据：receipt', '证据：无'), step)
            with self.assertRaisesRegex(ValueError, '未覆盖所属主任务'):
                tracker.load_state(root)
            batch['task_ids'] = batch['verified_task_ids'] = [task_id]
            save(progress / 'current.json', notes)
            set_steps(task, step.replace('已验证', '进行中'))
            with self.assertRaisesRegex(ValueError, '未验收的小步'):
                tracker.load_state(root)

    def test_page_view_keeps_recent_receipts_and_indexes_history(self):
        batches = [dict(id=f"batch-{i}", title=f"批次 {i}", outcome="passed", passed=True,
                        document="tasks", report_exists=True, detail="诊断详情", failed_stages=["old"])
                   for i in range(82)]
        state = {"notes": {"batches": batches}, "tasks": []}
        projected = tracker.page_view(state)
        self.assertEqual(len(projected["notes"]["batches"]), 82)
        self.assertEqual(projected["notes"]["batches"][0], {
            "id": "batch-0", "title": "批次 0", "outcome": "passed", "passed": True,
            "document": "tasks", "report_exists": True})
        self.assertIn("failed_stages", projected["notes"]["batches"][-1])
        self.assertIn("failed_stages", state["notes"]["batches"][0])

    def test_multi_command_stage_requires_each_observed_result(self):
        for codes in ([], [0], [0, 0, 0], [0, False], [0, 1], '00', None):
            with self.subTest(codes=codes):
                stage = dict(name='two', commands=['a', 'b'], passed=True, exit_codes=codes)
                self.assertEqual(tracker.failed_stage_names([stage]), ['two'])
        for stage in [dict(command='a'), dict(args=['a']), dict(commands=['a']),
                      dict(log='a.log'), dict(expected_failure='timeout')]:
            self.assertEqual(tracker.stage_results([dict(name='unknown', **stage)]),
                             ([], ['unknown']))
        for stage in [dict(passed='true'), dict(passed=-1), dict(success=1), dict(oom=True),
                      dict(failed=1, passed=2), dict(expected_failure_observed=False)]:
            self.assertEqual(tracker.failed_stage_names([dict(name='invalid', **stage)]), ['invalid'])
        self.assertEqual(tracker.stage_results([dict(name='review'), dict(log='a', passed=True),
                                                dict(passed=2, failed=0)]), ([], []))

    def test_expected_exit_needs_the_matching_pinned_sidecar(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            code = root / 'old.exit'
            code.write_text('101\n')
            hashes = {'old.exit': tracker.digest(code)}
            stages = [dict(name='old', log='old.log', passed=True, expected_exit=101)]
            def assess():
                return tracker.stage_results(stages, report_dir=root, hashes=hashes)
            self.assertEqual(assess(), ([], []))
            code.write_text('0\n')
            with self.assertRaisesRegex(ValueError, '摘要'):
                assess()
            hashes['old.exit'] = tracker.digest(code)
            self.assertEqual(assess(), (['old'], []))
            hashes.clear()
            self.assertEqual(assess(), ([], ['old']))
            stages[0]['log'] = '../old.log'
            hashes['../old.exit'] = 'a' * 64
            with self.assertRaisesRegex(ValueError, '越出'):
                assess()

    def test_pinned_historical_control_must_match_the_named_stage_and_code(self):
        controls = {'old binary': 101}
        self.assertEqual(tracker.failed_stage_names([dict(name='old binary', exit_code=101)], controls), [])
        for stage in [dict(exit_code=0), dict(exit_code=101, timed_out=True), dict(exit_code=101, passed=False)]:
            self.assertEqual(tracker.failed_stage_names([dict(stage, name='old binary')], controls), ['old binary'])
        for stages in [[], [dict(name='old binary')], [dict(name='old binary', exit_code=101, expected_code=0)]]:
            with self.assertRaises(ValueError):
                tracker.failed_stage_names(stages, controls)

    def test_expected_nonzero_controls_and_timeouts_have_distinct_results(self):
        stages = [
            dict(name="historical control", exit_code=1, expected_exit_code=1),
            dict(name="standard control", code=101, expected_code=101),
            dict(name="unexpected success", exit_code=0, expected_exit_code=1),
            dict(name="unexpected failure", exit_code=1),
            dict(name="timed out", exit_code=1, expected_exit_code=1, timed_out=True),
            dict(name="invalid result", passed=False),
            dict(name="checks failed after successful command", passed=False, exit_code=0),
            dict(name="zero tests in expected failure control", passed=0, code=101, expected_code=101),
        ]
        self.assertEqual(tracker.failed_stage_names(stages),
                         ["unexpected success", "unexpected failure", "timed out", "invalid result",
                          "checks failed after successful command"])

    def test_completed_additions_stay_with_their_task_in_source_order(self):
        body = ("状态：进行中\n剩余人日：1-2\n依赖：无\n已做：原始进展\n"
                "待做：复验\n验收：全部通过\n证据：无\n")
        text = ("### T01-01 首项\n" + body + "已做补充：第二批\n已做补充：第三批\n"
                + "### T01-02 次项\n" + body)
        first, second = tracker.parse_tasks(text)
        self.assertEqual(first['implemented'].splitlines(), ['原始进展', '第二批', '第三批'])
        self.assertEqual(second['implemented'], '原始进展')


class LiveDocumentsTest(unittest.TestCase):
    def test_added_changed_and_removed_document_uses_current_allowlist(self):
        with tempfile.TemporaryDirectory(prefix='parrot-tracker-http-') as directory:
            root = Path(directory)
            (root / 'docs/progress').mkdir(parents=True)
            task = '### T00-01 HTTP\n状态：进行中\n剩余人日：1-1\n依赖：无\n已做：启动服务\n待做：验证文档\n验收：实时白名单\n证据：无\n'
            (root / 'docs/TASKS.md').write_text(task, encoding='utf-8')
            (root / 'docs/EXECUTION-PLAN.md').write_text(task, encoding='utf-8')
            config = {
                'schema_version': 1, 'project_name': 'HTTP test', 'scope': 'documents',
                'port': 0, 'repositories': {'main': '.'}, 'phases': {'T00': 'HTTP'},
                'documents': {'tasks': {'name': 'tasks', 'repository': 'main', 'path': 'docs/TASKS.md'}},
            }
            config_path = root / 'docs/progress/config.json'
            def save_config():
                config_path.write_text(json.dumps(config), encoding='utf-8')
            save_config()
            (root / 'docs/progress/scope.json').write_text(json.dumps({
                'schema_version': 1, 'revision': 'http-1', 'active_task_ids': ['T00-01'], 'removed_tasks': [],
            }), encoding='utf-8')
            (root / 'docs/progress/current.json').write_text(json.dumps({
                'schema_version': 1, 'updated': '2026-11-21', 'scope_change': 'HTTP test',
                'headline': '当前任务标题', 'current_task_id': 'T00-01', 'current_detail': '当前任务详情',
                'boundary': 'HTTP only', 'queue': ['T00-01'], 'delivery_groups': [], 'batches': [], 'limits': [],
            }), encoding='utf-8')
            (root / 'docs/late.md').write_text('first document', encoding='utf-8')
            (root / 'docs/replacement.md').write_text('replacement document', encoding='utf-8')
            with tracker.make_server(root, port=0) as server:
                thread = threading.Thread(target=server.serve_forever, daemon=True)
                thread.start()
                url = 'http://127.0.0.1:' + str(server.server_port) + '/documents/late'
                try:
                    status_url = f'http://127.0.0.1:{server.server_port}/api/status'
                    with urlopen(status_url, timeout=5) as response:
                        status = json.load(response)
                    self.assertEqual((status['current_title'], status['current_text']),
                                     ('当前任务标题', '当前任务详情'))
                    with urlopen(status_url + '?view=page', timeout=5) as response:
                        page_status = json.load(response)
                    self.assertEqual(page_status['total'], status['total'])
                    self.assertEqual(page_status['tasks'], status['tasks'])
                    health_url = f'http://127.0.0.1:{server.server_port}/healthz'
                    with urlopen(health_url, timeout=5) as response:
                        health = json.load(response)
                    self.assertTrue(health['ok'])
                    self.assertEqual(health['total'], 1)
                    self.assertEqual(health['states'], {'进行中': 1})
                    (root / 'docs/TASKS.md').write_text('## 当前：手工标题\n手工详情\n## 任务\n' + task,
                                                      encoding='utf-8')
                    with urlopen(status_url, timeout=5) as response:
                        status = json.load(response)
                    self.assertEqual((status['current_title'], status['current_text']),
                                     ('手工标题', '手工详情'))
                    self.assert_not_found(url)
                    config['documents']['late'] = {'name': 'late', 'repository': 'main', 'path': 'docs/late.md'}
                    save_config()
                    with urlopen(url, timeout=5) as response:
                        self.assertEqual(response.read(), b'first document')
                    config['documents']['late']['path'] = 'docs/replacement.md'
                    save_config()
                    with urlopen(url, timeout=5) as response:
                        self.assertEqual(response.read(), b'replacement document')
                    del config['documents']['late']
                    save_config()
                    self.assert_not_found(url)
                finally:
                    server.shutdown()
                    thread.join(timeout=5)
                    self.assertFalse(thread.is_alive())

    def assert_not_found(self, url):
        with self.assertRaises(HTTPError) as caught:
            urlopen(url, timeout=5)
        self.assertEqual(caught.exception.code, 404)
        caught.exception.close()


if __name__ == '__main__':
    unittest.main()

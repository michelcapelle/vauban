import json
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import PyPDF2
import requests
from reportlab.pdfgen import canvas

import pdf_queue
import translate_pdf
import translate_pdf_batch
from translate_pdf import PDFTranslator


class FakeChannel:
    def __init__(self):
        self.messages = []
        self.acked = []
        self.callback = None
        self.fail_publish = False

    def confirm_delivery(self):
        pass

    def basic_publish(self, **kwargs):
        if self.fail_publish:
            raise RuntimeError("broker unavailable")
        self.messages.append(kwargs)

    def basic_qos(self, prefetch_count):
        self.prefetch_count = prefetch_count

    def basic_consume(self, **kwargs):
        self.callback = kwargs["on_message_callback"]

    def basic_ack(self, delivery_tag):
        self.acked.append(delivery_tag)

    def start_consuming(self):
        for index, message in enumerate(self.messages, 1):
            self.callback(self, SimpleNamespace(delivery_tag=index), None, message["body"])


class FakeConnection:
    is_open = True

    def close(self):
        self.is_open = False


class Translator:
    calls = []

    def __init__(self, **kwargs):
        self.kwargs = kwargs

    def translate_pages(self, pages):
        self.calls.append(pages[0][0])
        return [(number, text, f"translated {number}: {text}") for number, text in pages]


class QueueTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.input = self.root / "source.pdf"
        self.output = self.root / "output.pdf"
        pdf = canvas.Canvas(str(self.input))
        pdf.drawString(72, 720, "first")
        pdf.showPage()
        pdf.showPage()
        pdf.drawString(72, 720, "third")
        pdf.save()
        self.channel = FakeChannel()
        Translator.calls = []

    def tearDown(self):
        self.temp.cleanup()

    def enqueue(self):
        with patch.object(pdf_queue, "_connect", return_value=(FakeConnection(), self.channel)):
            return pdf_queue.enqueue_pdf(str(self.input), str(self.output), task_dir=str(self.root))

    def work(self):
        with patch.object(pdf_queue, "_connect", return_value=(FakeConnection(), self.channel)), \
                patch.object(pdf_queue, "PDFTranslator", Translator):
            # Keep the real PDF writer while replacing only the LLM translator.
            Translator.create_translated_pdf = staticmethod(PDFTranslator.create_translated_pdf)
            pdf_queue.run_worker(task_dir=str(self.root))

    def test_pages_are_queued_and_combined_in_original_order(self):
        task_id = self.enqueue()
        messages = [json.loads(message["body"]) for message in self.channel.messages[:3]]
        self.assertEqual([message["page"] for message in messages], [1, 2, 3])
        self.assertEqual([message["task_id"] for message in messages], [task_id] * 3)
        self.assertEqual(messages[1]["text"], "")
        self.assertTrue(all(message["properties"].delivery_mode == 2 for message in self.channel.messages))
        self.assertFalse(self.output.exists())

        self.channel.messages = [self.channel.messages[2], self.channel.messages[0],
                                 self.channel.messages[0], self.channel.messages[1],
                                 self.channel.messages[3]]
        self.work()
        self.assertEqual(Translator.calls, [3, 1, 2])
        self.assertEqual(self.channel.prefetch_count, 1)
        self.assertEqual(self.channel.acked, [1, 2, 3, 4, 5])
        self.assertTrue((self.root / task_id / "completed.json").exists())
        text = "\n".join(page.extract_text() for page in PyPDF2.PdfReader(str(self.output)).pages)
        self.assertLess(text.index("Page 1"), text.index("Page 2"))
        self.assertLess(text.index("Page 2"), text.index("Page 3"))
        self.assertIn("translated 3", text)

    def test_interleaved_tasks_are_assembled_separately(self):
        first_id = self.enqueue()
        second_output = self.root / "second.pdf"
        with patch.object(pdf_queue, "_connect", return_value=(FakeConnection(), self.channel)):
            second_id = pdf_queue.enqueue_pdf(str(self.input), str(second_output),
                                              task_dir=str(self.root))
        messages = self.channel.messages
        self.channel.messages = [messages[index] for index in (0, 4, 1, 5, 2, 6, 3, 7)]
        self.work()
        self.assertNotEqual(first_id, second_id)
        self.assertTrue((self.root / first_id / "completed.json").exists())
        self.assertTrue((self.root / second_id / "completed.json").exists())
        self.assertEqual(len(PyPDF2.PdfReader(str(self.output)).pages), 3)
        self.assertEqual(len(PyPDF2.PdfReader(str(second_output)).pages), 3)

    def test_multiple_models_use_first_available_model(self):
        slow_started = threading.Event()
        release_slow = threading.Event()
        used = {}

        class ModelTranslator:
            create_translated_pdf = staticmethod(PDFTranslator.create_translated_pdf)

            def __init__(self, model_name, **kwargs):
                self.model_name = model_name

            def translate_pages(self, pages):
                number, text = pages[0]
                used[number] = self.model_name
                if self.model_name == "slow":
                    slow_started.set()
                    if not release_slow.wait(timeout=10):
                        raise TimeoutError("slow model was not released")
                return [(number, text, f"translated by {self.model_name}")]

        with patch.object(pdf_queue, "_connect", return_value=(FakeConnection(), self.channel)):
            task_id = pdf_queue.enqueue_pdf(str(self.input), str(self.output),
                                            task_dir=str(self.root), models=["slow", "fast"])
        manifest = json.loads((self.root / task_id / "manifest.json").read_text())
        self.assertEqual(manifest["models"], ["slow", "fast"])
        messages = [json.loads(message["body"]) for message in self.channel.messages]
        with patch.object(pdf_queue, "PDFTranslator", ModelTranslator), \
                ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(pdf_queue._process_page, self.root, messages[0])
            try:
                self.assertTrue(slow_started.wait(timeout=10))
                pool.submit(pdf_queue._process_page, self.root, messages[1]).result(timeout=10)
                pool.submit(pdf_queue._process_page, self.root, messages[2]).result(timeout=10)
            finally:
                release_slow.set()
            first.result(timeout=10)
            pdf_queue._process_page(self.root, messages[3])
        self.assertEqual(used, {1: "slow", 2: "fast", 3: "fast"})
        self.assertTrue((self.root / task_id / "completed.json").exists())
        self.assertEqual(len(PyPDF2.PdfReader(str(self.output)).pages), 3)

    def test_invalid_multiple_models_are_rejected_before_publication(self):
        for models in ([], ["mistral"], ["mistral", "mistral:latest"], ["mistral", ""]):
            with self.subTest(models=models), self.assertRaises(ValueError):
                pdf_queue.enqueue_pdf(str(self.input), str(self.output),
                                      task_dir=str(self.root), models=models)
        self.assertEqual(self.channel.messages, [])

    def test_multi_model_cli_passes_models_to_enqueue(self):
        with patch("sys.argv", ["translate_pdf.py", str(self.input), "--models", "mistral", "qwen"]), \
                patch.object(pdf_queue, "enqueue_pdf", return_value="task") as enqueue, \
                self.assertRaises(SystemExit) as exit_code:
            translate_pdf.main()
        self.assertEqual(exit_code.exception.code, 0)
        self.assertEqual(enqueue.call_args.kwargs["models"], ["mistral", "qwen"])

    def test_batch_cli_passes_models_to_batch(self):
        with patch("sys.argv", ["translate_pdf_batch.py", str(self.root),
                                "--models", "mistral", "qwen"]), \
                patch.object(translate_pdf_batch, "translate_batch", return_value=True) as batch:
            translate_pdf_batch.main()
        self.assertEqual(batch.call_args.kwargs["models"], ["mistral", "qwen"])

    def test_batch_submits_model_choices_for_each_pdf(self):
        with patch.object(translate_pdf_batch, "enqueue_pdf", return_value="task") as enqueue:
            self.assertTrue(translate_pdf_batch.translate_batch(
                str(self.root), models=["mistral", "qwen"]))
        self.assertEqual(enqueue.call_args.kwargs["models"], ["mistral", "qwen"])

    def test_waiting_model_selection_stops_after_task_failure(self):
        task_path = self.root / "task"
        task_path.mkdir()
        models = ["mistral", "qwen"]
        url = "http://localhost:11434/api/generate"

        def wait_for_model():
            with pdf_queue._available_model(self.root, task_path, models, url) as model:
                return model

        with pdf_queue._available_model(self.root, task_path, models, url) as first, \
                pdf_queue._available_model(self.root, task_path, models, url) as second, \
                ThreadPoolExecutor(max_workers=1) as pool:
            self.assertEqual((first, second), ("mistral", "qwen"))
            waiting = pool.submit(wait_for_model)
            pdf_queue._write_json(task_path / "failed.json", {"error": "failed"})
            self.assertIsNone(waiting.result(timeout=5))

    def test_model_reservation_is_released_after_exception(self):
        task_path = self.root / "task"
        task_path.mkdir()
        models = ["mistral", "qwen"]
        url = "http://localhost:11434/api/generate"
        with self.assertRaisesRegex(RuntimeError, "failed"):
            with pdf_queue._available_model(self.root, task_path, models, url) as model:
                self.assertEqual(model, "mistral")
                raise RuntimeError("failed")
        with pdf_queue._available_model(self.root, task_path, models, url) as model:
            self.assertEqual(model, "mistral")

    def test_llm_failure_is_not_returned_as_original_text(self):
        translator = object.__new__(PDFTranslator)
        translator.max_retries = 1
        translator.llm_api_url = "http://localhost"
        translator.model_name = "test"
        translator.request_timeout = 1
        translator.session = SimpleNamespace(
            post=lambda *args, **kwargs: SimpleNamespace(
                status_code=500, close=Mock())
        )
        with self.assertRaisesRegex(RuntimeError, "Translation failed"):
            translator._translate_with_llm("not translated")

    def test_ollama_connection_error_mentions_container_start(self):
        translator = object.__new__(PDFTranslator)
        translator.llm_api_url = "http://localhost:11434/api/generate"
        translator.model_name = "mistral"
        translator.session = SimpleNamespace(
            get=Mock(side_effect=requests.exceptions.ConnectionError())
        )
        with self.assertRaisesRegex(RuntimeError, "Cannot connect") as error:
            translator._test_connection()
        self.assertIn("docker compose up -d --wait", str(error.exception))
        self.assertIn("docker compose exec ollama ollama pull mistral", str(error.exception))

    def test_connection_check_does_not_queue_a_generation(self):
        translator = object.__new__(PDFTranslator)
        translator.llm_api_url = "http://localhost:11434/api/generate"
        translator.model_name = "mistral"
        translator.session = SimpleNamespace(
            get=Mock(return_value=SimpleNamespace(
                status_code=200, json=lambda: {"models": [{"name": "mistral:latest"}]})),
            post=Mock(),
        )
        translator._test_connection()
        translator.session.get.assert_called_once_with("http://localhost:11434/api/tags", timeout=10)
        translator.session.post.assert_not_called()

    def test_connection_reports_missing_model(self):
        translator = object.__new__(PDFTranslator)
        translator.llm_api_url = "http://localhost:11434/api/generate"
        translator.model_name = "mistral"
        translator.session = SimpleNamespace(get=Mock(return_value=SimpleNamespace(
            status_code=200, json=lambda: {"models": [{"name": "other:latest"}]})))
        with self.assertRaisesRegex(RuntimeError, "Model 'mistral' not found"):
            translator._test_connection()

    def test_translation_streams_until_done(self):
        translator = object.__new__(PDFTranslator)
        translator.max_retries = 1
        translator.llm_api_url = "http://localhost:11434/api/generate"
        translator.model_name = "mistral"
        translator.request_timeout = 3600
        response = SimpleNamespace(
            status_code=200, close=Mock(),
            iter_lines=lambda **kwargs: iter([
                b'{"response":"Hello", "done":false}',
                b'{"response":" world", "done":false}',
                b'{"response":"!", "done":true}',
            ]))
        translator.session = SimpleNamespace(post=Mock(return_value=response))
        self.assertEqual(translator._translate_with_llm("Bonjour"), "Hello world!")
        self.assertTrue(translator.session.post.call_args.kwargs["json"]["stream"])
        self.assertTrue(translator.session.post.call_args.kwargs["stream"])
        response.close.assert_called_once()

    def test_incomplete_stream_and_timeout_are_reported(self):
        translator = object.__new__(PDFTranslator)
        translator.max_retries = 1
        translator.llm_api_url = "http://localhost:11434/api/generate"
        translator.model_name = "mistral"
        translator.request_timeout = 3600
        response = SimpleNamespace(status_code=200, close=Mock(),
                                   iter_lines=lambda **kwargs: iter([b'{"response":"partial"}']))
        translator.session = SimpleNamespace(post=Mock(return_value=response))
        with self.assertRaisesRegex(RuntimeError, "stream ended before completion"):
            translator._translate_with_llm("Bonjour")
        translator.session.post.side_effect = requests.exceptions.ReadTimeout("Read timed out")
        with self.assertRaisesRegex(RuntimeError, "Read timed out"):
            translator._translate_with_llm("Bonjour")

    def test_slow_stream_can_exceed_read_timeout_when_data_keeps_arriving(self):
        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                chunks = [b'{"response":"a","done":false}\n'] * 6
                chunks.append(b'{"response":"b","done":true}\n')
                self.send_response(200)
                self.send_header("Content-Length", str(sum(len(chunk) for chunk in chunks)))
                self.end_headers()
                for chunk in chunks:
                    self.wfile.write(chunk)
                    self.wfile.flush()
                    time.sleep(0.12)

            def log_message(self, format, *args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            translator = object.__new__(PDFTranslator)
            translator.max_retries = 1
            translator.llm_api_url = f"http://127.0.0.1:{server.server_port}/api/generate"
            translator.model_name = "mistral"
            translator.request_timeout = 0.4
            translator.session = requests.Session()
            started = time.monotonic()
            self.assertEqual(translator._translate_with_llm("Bonjour"), "aaaaaab")
            self.assertGreater(time.monotonic() - started, translator.request_timeout)
        finally:
            server.shutdown()
            thread.join()
            server.server_close()

    def test_failed_page_retries_at_back_and_can_recover(self):
        task_id = self.enqueue()
        calls = []

        def translate(pages):
            number, text = pages[0]
            calls.append(number)
            if number == 1 and calls.count(1) == 1:
                raise RuntimeError("LLM failed")
            return [(number, text, f"translated {number}")]

        with patch.object(Translator, "translate_pages", side_effect=translate):
            self.work()
        self.assertEqual(calls, [1, 2, 3, 1])
        self.assertEqual(self.channel.acked, [1, 2, 3, 4, 5])
        completed = json.loads((self.root / task_id / "completed.json").read_text())
        self.assertEqual(completed["failed_pages"], [])
        self.assertEqual(len(PyPDF2.PdfReader(str(self.output)).pages), 3)

    def test_three_failures_produce_partial_pdf_and_report(self):
        task_id = self.enqueue()
        calls = []

        def translate(pages):
            number, text = pages[0]
            calls.append(number)
            if number == 2:
                raise RuntimeError("LLM failed")
            return [(number, text, f"translated {number}")]

        with patch.object(Translator, "translate_pages", side_effect=translate):
            self.work()
        self.assertEqual(calls, [1, 2, 3, 2, 2])
        completed = json.loads((self.root / task_id / "completed.json").read_text())
        self.assertEqual(completed["failed_pages"],
                         [{"page": 2, "attempts": 3, "error": "LLM failed"}])
        text = "\n".join(page.extract_text() for page in PyPDF2.PdfReader(str(self.output)).pages)
        self.assertIn("Page 1", text)
        self.assertNotIn("Page 2", text)
        self.assertIn("Page 3", text)

    def test_all_failed_pages_are_reported(self):
        task_id = self.enqueue()
        with patch.object(Translator, "translate_pages", side_effect=RuntimeError("LLM failed")) as translate:
            self.work()
        self.assertEqual(translate.call_count, 9)
        completed = json.loads((self.root / task_id / "completed.json").read_text())
        self.assertEqual([entry["page"] for entry in completed["failed_pages"]], [1, 2, 3])
        self.assertEqual(len(PyPDF2.PdfReader(str(self.output)).pages), 0)

    def test_retry_publish_failure_leaves_original_unacknowledged(self):
        task_id = self.enqueue()
        self.channel.fail_publish = True
        calls = []

        def translate(pages):
            number, text = pages[0]
            calls.append(number)
            if number == 1 and calls.count(1) == 1:
                raise RuntimeError("LLM failed")
            return [(number, text, f"translated {number}")]

        with patch.object(Translator, "translate_pages", side_effect=translate):
            with self.assertRaisesRegex(pdf_queue.RetryPublishError, "Could not requeue"):
                self.work()
            self.assertEqual(self.channel.acked, [])
            self.assertFalse((self.root / task_id / "failed.json").exists())
            self.channel.fail_publish = False
            self.work()

        self.assertEqual(calls, [1, 2, 3, 1])
        self.assertTrue((self.root / task_id / "completed.json").exists())

    def test_duplicate_delivery_cannot_exceed_three_failed_attempts(self):
        task_id = self.enqueue()
        self.channel.messages.insert(1, self.channel.messages[0])
        calls = []

        def translate(pages):
            number, text = pages[0]
            calls.append(number)
            if number == 1:
                raise RuntimeError("LLM failed")
            return [(number, text, f"translated {number}")]

        with patch.object(Translator, "translate_pages", side_effect=translate):
            self.work()
        self.assertEqual(calls.count(1), 3)
        completed = json.loads((self.root / task_id / "completed.json").read_text())
        self.assertEqual([entry["page"] for entry in completed["failed_pages"]], [1])

    def test_redelivery_recovers_recorded_final_failure_without_another_attempt(self):
        task_id = self.enqueue()
        task_path = self.root / task_id
        pdf_queue._write_json(task_path / "failure-1.json",
                              {"page": 1, "attempts": 3, "error": "LLM failed"})
        with patch.object(Translator, "translate_pages", wraps=Translator().translate_pages) as translate:
            self.work()
        self.assertEqual([call.args[0][0][0] for call in translate.call_args_list], [2, 3])
        completed = json.loads((task_path / "completed.json").read_text())
        self.assertEqual(completed["failed_pages"],
                         [{"page": 1, "attempts": 3, "error": "LLM failed"}])

    def test_no_pdf_is_created_before_submission_finishes(self):
        task_id = self.enqueue()
        self.channel.messages.pop()
        self.work()
        self.assertFalse(self.output.exists())
        self.assertFalse((self.root / task_id / "completed.json").exists())

    def test_finish_before_parallel_pages_waits_and_assembles_once(self):
        task_id = self.enqueue()
        messages = [json.loads(message["body"]) for message in self.channel.messages]
        barrier = threading.Barrier(2)

        def translate(pages):
            number, text = pages[0]
            if number in (1, 2):
                barrier.wait(timeout=10)
            return [(number, text, f"translated {number}: {text}")]

        with patch.object(pdf_queue, "PDFTranslator", Translator), \
                patch.object(Translator, "translate_pages", side_effect=translate), \
                patch.object(Translator, "create_translated_pdf",
                             side_effect=PDFTranslator.create_translated_pdf, create=True) as create:
            pdf_queue._process_page(self.root, messages[3])
            self.assertFalse(self.output.exists())
            with ThreadPoolExecutor(max_workers=2) as pool:
                futures = [pool.submit(pdf_queue._process_page, self.root, messages[i])
                           for i in (0, 1)]
                for future in futures:
                    future.result(timeout=15)
            self.assertFalse(self.output.exists())
            pdf_queue._process_page(self.root, messages[2])
            pdf_queue._process_page(self.root, messages[3])
            self.assertEqual(create.call_count, 1)

        self.assertTrue((self.root / task_id / "completed.json").exists())
        text = "\n".join(page.extract_text() for page in PyPDF2.PdfReader(str(self.output)).pages)
        self.assertLess(text.index("Page 1"), text.index("Page 2"))
        self.assertLess(text.index("Page 2"), text.index("Page 3"))

    def test_failure_does_not_block_inflight_page_and_completion(self):
        task_id = self.enqueue()
        messages = [json.loads(message["body"]) for message in self.channel.messages]
        started = threading.Event()
        release = threading.Event()

        def translate(pages):
            number, text = pages[0]
            if number == 1:
                started.set()
                if not release.wait(timeout=10):
                    raise TimeoutError("page was not released")
                return [(number, text, "translated")]
            raise RuntimeError("LLM failed")

        self.channel.messages = [self.channel.messages[1], self.channel.messages[3]]
        with patch.object(pdf_queue, "PDFTranslator", Translator), \
                patch.object(Translator, "translate_pages", side_effect=translate), \
                ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(pdf_queue._process_page, self.root, messages[0])
            try:
                self.assertTrue(started.wait(timeout=10))
                self.work()
            finally:
                release.set()
            future.result(timeout=10)
        self.assertTrue((self.root / task_id / "page-1.json").exists())
        self.assertFalse((self.root / task_id / "failed.json").exists())
        self.assertFalse(self.output.exists())

    def test_consumer_count_must_be_positive(self):
        self.assertEqual(pdf_queue._positive_int("3"), 3)
        for value in ("0", "-1", "abc"):
            with self.assertRaises(pdf_queue.argparse.ArgumentTypeError):
                pdf_queue._positive_int(value)

    def test_worker_cli_passes_read_timeout_to_consumers(self):
        with patch("sys.argv", ["pdf_queue.py", "--consumers", "2", "--read-timeout", "7200"]), \
                patch.object(pdf_queue, "run_consumers") as run:
            pdf_queue.main()
        run.assert_called_once_with(pdf_queue.DEFAULT_URL, "pdf_tasks", 2, 7200)

    def test_redelivered_page_finishes_after_results_were_saved(self):
        task_id = self.enqueue()
        messages = [json.loads(message["body"]) for message in self.channel.messages]
        task_path = self.root / task_id
        pdf_queue._write_json(task_path / "finish.json", {})
        for number in range(1, 4):
            pdf_queue._write_json(task_path / f"page-{number}.json",
                                  {"page": number, "original": "", "translated": f"page {number}"})
        with patch.object(pdf_queue.PDFTranslator, "create_translated_pdf",
                          wraps=PDFTranslator.create_translated_pdf) as create:
            pdf_queue._process_page(self.root, messages[2])
            self.assertEqual(create.call_count, 1)
        self.assertTrue((task_path / "completed.json").exists())

    def test_consumer_failure_stops_other_consumers(self):
        failed = Mock(pid=1, exitcode=1)
        failed.is_alive.return_value = False
        running = Mock(pid=2, exitcode=None)
        running.is_alive.return_value = True
        with patch.object(pdf_queue.multiprocessing, "Process", side_effect=[failed, running]):
            with self.assertRaisesRegex(RuntimeError, "Consumer 1 stopped"):
                pdf_queue.run_consumers(pdf_queue.DEFAULT_URL, str(self.root), 2)
        running.terminate.assert_called_once()
        failed.terminate.assert_not_called()
        running.join.assert_called_once()

    def test_publish_failure_is_reported_and_recorded(self):
        self.channel.fail_publish = True
        with self.assertRaisesRegex(RuntimeError, "Could not queue task"):
            self.enqueue()
        failure_files = list(self.root.glob("*/failed.json"))
        self.assertEqual(len(failure_files), 1)
        self.assertIn("broker unavailable", failure_files[0].read_text())

    def test_missing_shared_task_directory_does_not_acknowledge(self):
        self.enqueue()
        other_root = self.root / "other"
        with patch.object(pdf_queue, "_connect", return_value=(FakeConnection(), self.channel)):
            with self.assertRaises(FileNotFoundError):
                pdf_queue.run_worker(task_dir=str(other_root))
        self.assertEqual(self.channel.acked, [])

    def test_batch_reports_submission_failure(self):
        with patch.object(translate_pdf_batch, "enqueue_pdf", side_effect=RuntimeError("broker down")):
            self.assertFalse(translate_pdf_batch.translate_batch(str(self.root)))


if __name__ == "__main__":
    unittest.main()

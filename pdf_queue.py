"""RabbitMQ-backed page jobs and parallel translation consumers."""

import argparse
import errno
import hashlib
import json
import multiprocessing
import os
import sys
import tempfile
import time
import uuid
from contextlib import contextmanager, nullcontext
from pathlib import Path

import pika

from translate_pdf import DEFAULT_READ_TIMEOUT, PDFTranslator

DEFAULT_URL = "amqp://guest:guest@localhost:5672/%2F"
QUEUE = "pdf_translation_pages_parallel"
MAX_PAGE_ATTEMPTS = 3


class PageProcessingError(Exception):
    """A page translation failed and can be retried."""


class RetryPublishError(Exception):
    """A retry could not be published; the original must remain unacknowledged."""

if os.name == "nt":
    import msvcrt
else:
    import fcntl


@contextmanager
def _file_lock(path, blocking=True):
    with path.open("a+b") as lock:
        while True:
            try:
                if os.name == "nt":
                    lock.seek(0)
                    msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except OSError as exc:
                if exc.errno not in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                    raise
                if not blocking:
                    yield False
                    return
                time.sleep(0.1)
        try:
            yield True
        finally:
            if os.name == "nt":
                lock.seek(0)
                msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(lock.fileno(), fcntl.LOCK_UN)


@contextmanager
def _task_lock(task_path):
    """Serialize task state changes across consumers sharing the task directory."""
    with _file_lock(task_path / ".lock"):
        yield


def _model_identity(model):
    name = model.lower()
    if ":" not in name.rsplit("/", 1)[-1]:
        name += ":latest"
    return name


def _validate_models(models):
    if not isinstance(models, (list, tuple)) or len(models) < 2:
        raise ValueError("--models requires at least two distinct model names")
    if any(not isinstance(model, str) or not model.strip() or model != model.strip()
           for model in models):
        raise ValueError("Model names must be nonempty and contain no surrounding whitespace")
    if len({_model_identity(model) for model in models}) != len(models):
        raise ValueError("--models requires distinct model names")


@contextmanager
def _available_model(root, task_path, models, llm_url):
    _validate_models(models)
    lock_dir = root / ".model-locks"
    lock_dir.mkdir(exist_ok=True)
    paths = [
        lock_dir / (hashlib.sha256(
            (llm_url + "\0" + _model_identity(model)).encode("utf-8")
        ).hexdigest() + ".lock")
        for model in models
    ]
    while True:
        if (task_path / "failed.json").exists() or (task_path / "completed.json").exists():
            yield None
            return
        for model, path in zip(models, paths):
            with _file_lock(path, blocking=False) as acquired:
                if acquired:
                    yield model
                    return
        time.sleep(0.1)


def _write_json(path, value):
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=str(path.parent),
                                         delete=False) as file:
            temporary = Path(file.name)
            json.dump(value, file, ensure_ascii=False)
            file.flush()
            os.fsync(file.fileno())
        os.replace(str(temporary), str(path))
    finally:
        if temporary is not None and temporary.exists():
            temporary.unlink()


def _connect(url, worker=False):
    parameters = pika.URLParameters(url)
    if worker:
        # Blocking LLM calls prevent pika from servicing heartbeats.
        parameters.heartbeat = 0
    connection = pika.BlockingConnection(parameters)
    try:
        channel = connection.channel()
        channel.queue_declare(queue=QUEUE, durable=True)
        return connection, channel
    except Exception:
        connection.close()
        raise


def enqueue_pdf(input_pdf, output_pdf, model_name="mistral",
                llm_url="http://localhost:11434/api/generate",
                rabbitmq_url=DEFAULT_URL, task_dir="pdf_tasks", models=None):
    """Persist task metadata and publish one durable message per source page."""
    if models is not None:
        _validate_models(models)
    input_path = Path(input_pdf).resolve()
    if not input_path.is_file():
        raise FileNotFoundError(f"Input PDF not found: {input_path}")
    pages = PDFTranslator.extract_text_from_pdf(str(input_path))
    if not pages:
        raise ValueError(f"PDF has no pages: {input_path}")

    root = Path(task_dir).resolve()
    root.mkdir(parents=True, exist_ok=True)
    task_id = str(uuid.uuid4())
    task_path = root / task_id
    task_path.mkdir()
    manifest = {
        "task_id": task_id,
        "page_count": len(pages),
        "output_pdf": str(Path(output_pdf).resolve()),
        "llm_url": llm_url,
    }
    if models is None:
        manifest["model"] = model_name
    else:
        manifest["models"] = list(models)
    _write_json(task_path / "manifest.json", manifest)
    try:
        connection, channel = _connect(rabbitmq_url)
        try:
            channel.confirm_delivery()
            for page_num, text in pages:
                body = json.dumps({"kind": "page", "task_id": task_id,
                                   "page": page_num, "text": text},
                                  ensure_ascii=False).encode("utf-8")
                channel.basic_publish(
                    exchange="", routing_key=QUEUE, body=body, mandatory=True,
                    properties=pika.BasicProperties(delivery_mode=2, content_type="application/json",
                                                    message_id=f"{task_id}:{page_num}"),
                )
            channel.basic_publish(
                exchange="", routing_key=QUEUE,
                body=json.dumps({"kind": "finish", "task_id": task_id}).encode("utf-8"),
                mandatory=True,
                properties=pika.BasicProperties(delivery_mode=2, content_type="application/json",
                                                message_id=f"{task_id}:finish"),
            )
        finally:
            connection.close()
    except Exception as exc:
        with _task_lock(task_path):
            _write_json(task_path / "failed.json", {"error": f"Publishing failed: {exc}"})
        raise RuntimeError(f"Could not queue task {task_id}: {exc}") from exc
    return task_id


def _process_page(root, message, read_timeout=DEFAULT_READ_TIMEOUT):
    task_id = message["task_id"]
    if str(uuid.UUID(task_id)) != task_id:
        raise ValueError("Invalid task ID")
    task_path = root / task_id
    with (task_path / "manifest.json").open(encoding="utf-8") as file:
        manifest = json.load(file)
    if manifest["task_id"] != task_id:
        raise ValueError("Task manifest does not match message")
    if message["kind"] == "page":
        page = message["page"]
        if not isinstance(page, int) or isinstance(page, bool) or not 1 <= page <= manifest["page_count"]:
            raise ValueError("Invalid page number")
        text = message["text"]
        if not isinstance(text, str):
            raise ValueError("Invalid page text")
        result_path = task_path / f"page-{page}.json"
        with _task_lock(task_path):
            if (task_path / "failed.json").exists() or (task_path / "completed.json").exists():
                return
            needs_translation = not result_path.exists()
        if needs_translation:
            selection = (_available_model(root, task_path, manifest["models"], manifest["llm_url"])
                         if "models" in manifest else nullcontext(manifest["model"]))
            with selection as model:
                if model is None:
                    return
                with _task_lock(task_path):
                    if (task_path / "failed.json").exists() or (task_path / "completed.json").exists():
                        return
                    if result_path.exists():
                        _finish_if_ready(task_path, manifest)
                        return
                print(f"Task {task_id}, page {page}: using model {model}", flush=True)
                try:
                    translator = PDFTranslator(llm_api_url=manifest["llm_url"],
                                               model_name=model, max_retries=1,
                                               request_timeout=read_timeout)
                    translated = translator.translate_pages([(page, text)])[0][2]
                except Exception as exc:
                    raise PageProcessingError(str(exc)) from exc
        with _task_lock(task_path):
            if (task_path / "failed.json").exists() or (task_path / "completed.json").exists():
                return
            if needs_translation and not result_path.exists():
                _write_json(result_path, {"page": page, "original": text, "translated": translated,
                                          "model": model})
            _finish_if_ready(task_path, manifest)
        return
    if message["kind"] != "finish":
        raise ValueError("Invalid message kind")

    with _task_lock(task_path):
        if (task_path / "failed.json").exists() or (task_path / "completed.json").exists():
            return
        _write_json(task_path / "finish.json", {})
        _finish_if_ready(task_path, manifest)


def _finish_if_ready(task_path, manifest):
    if not (task_path / "finish.json").exists():
        return
    result_paths = [task_path / f"page-{number}.json"
                    for number in range(1, manifest["page_count"] + 1)]
    if not all(path.exists() for path in result_paths):
        return

    try:
        _assemble_pdf(task_path, manifest, result_paths)
    except (Exception, SystemExit) as exc:
        _write_json(task_path / "failed.json", {"error": str(exc)})
        raise


def _assemble_pdf(task_path, manifest, result_paths):
    translated_pages = []
    failed_pages = []
    for number, path in enumerate(result_paths, 1):
        with path.open(encoding="utf-8") as file:
            result = json.load(file)
        if result["page"] != number:
            raise ValueError(f"Unexpected result for page {number}")
        if "error" in result:
            failed_pages.append({"page": number, "attempts": result["attempts"],
                                 "error": result["error"]})
            continue
        translated_pages.append((number, result["original"], result["translated"]))

    output = Path(manifest["output_pdf"])
    with tempfile.NamedTemporaryFile(dir=str(output.parent), suffix=".pdf", delete=False) as file:
        temporary = Path(file.name)
    try:
        # PDF creation does not require an Ollama connection.
        PDFTranslator.create_translated_pdf(translated_pages, str(temporary))
        os.replace(str(temporary), str(output))
    finally:
        if temporary.exists():
            temporary.unlink()
    _write_json(task_path / "completed.json", {"output_pdf": str(output),
                                              "failed_pages": failed_pages})
    print(f"Task {manifest['task_id']} completed: {output}", flush=True)
    if failed_pages:
        print(f"Task {manifest['task_id']}: failed pages: " +
              ", ".join(str(entry["page"]) for entry in failed_pages), file=sys.stderr, flush=True)


def _consume_page(root, channel, message, read_timeout):
    task_path = root / message["task_id"]
    page = message["page"]
    attempt = message.get("attempt", 1)
    if (not isinstance(page, int) or isinstance(page, bool) or page < 1 or
            not isinstance(attempt, int) or isinstance(attempt, bool) or
            not 1 <= attempt <= MAX_PAGE_ATTEMPTS):
        raise ValueError("Invalid page number or attempt")
    if not task_path.is_dir():
        raise FileNotFoundError(f"Task directory unavailable: {task_path}")

    with _file_lock(task_path / f".page-{page}.lock"):
        failure_path = task_path / f"failure-{page}.json"
        result_path = task_path / f"page-{page}.json"
        if ((task_path / "failed.json").exists() or
                (task_path / "completed.json").exists() or result_path.exists()):
            _process_page(root, message, read_timeout)
            return

        failure = None
        if failure_path.exists():
            with failure_path.open(encoding="utf-8") as file:
                failure = json.load(file)
        failures = failure["attempts"] if failure else 0
        if attempt > failures + 1:
            raise ValueError("Page attempt is ahead of recorded failures")

        if attempt == failures + 1:
            try:
                _process_page(root, message, read_timeout)
                return
            except PageProcessingError as exc:
                failures += 1
                failure = {"page": page, "attempts": failures, "error": str(exc)}
                _write_json(failure_path, failure)
                print(f"Task {message['task_id']}, page {page}, attempt {failures} failed: {exc}",
                      file=sys.stderr, flush=True)

        if failures >= MAX_PAGE_ATTEMPTS:
            with _task_lock(task_path):
                if not (task_path / "failed.json").exists() and not (task_path / "completed.json").exists():
                    _write_json(result_path, failure)
                    with (task_path / "manifest.json").open(encoding="utf-8") as file:
                        manifest = json.load(file)
                    _finish_if_ready(task_path, manifest)
            return

        retry = dict(message, attempt=failures + 1)
        try:
            channel.basic_publish(
                exchange="", routing_key=QUEUE,
                body=json.dumps(retry, ensure_ascii=False).encode("utf-8"), mandatory=True,
                properties=pika.BasicProperties(delivery_mode=2, content_type="application/json",
                                                message_id=f"{message['task_id']}:{page}"),
            )
        except Exception as exc:
            raise RetryPublishError(f"Could not requeue page {page}: {exc}") from exc
        print(f"Task {message['task_id']}, page {page}: queued attempt {failures + 1}",
              flush=True)


def run_worker(rabbitmq_url=DEFAULT_URL, task_dir="pdf_tasks", read_timeout=DEFAULT_READ_TIMEOUT):
    """Consume messages serially; acknowledge only after results are persisted."""
    root = Path(task_dir).resolve()
    root.mkdir(parents=True, exist_ok=True)
    connection, channel = _connect(rabbitmq_url, worker=True)
    channel.confirm_delivery()
    channel.basic_qos(prefetch_count=1)

    def consume(channel, method, properties, body):
        task_path = None
        try:
            message = json.loads(body)
            task_id = message["task_id"]
            if str(uuid.UUID(task_id)) != task_id:
                raise ValueError("Invalid task ID")
            task_path = root / task_id
            if message["kind"] == "page":
                _consume_page(root, channel, message, read_timeout)
            else:
                _process_page(root, message, read_timeout)
        except RetryPublishError as exc:
            print(str(exc), file=sys.stderr, flush=True)
            raise
        except (Exception, SystemExit) as exc:
            print(f"Page processing failed: {exc}", file=sys.stderr, flush=True)
            if task_path is not None and task_path.is_dir():
                # If this write fails, leave the message unacknowledged for redelivery.
                with _task_lock(task_path):
                    if not (task_path / "completed.json").exists():
                        _write_json(task_path / "failed.json", {"error": str(exc)})
            else:
                print("Task directory unavailable; stopping worker without acknowledging.",
                      file=sys.stderr, flush=True)
                raise
        channel.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_consume(queue=QUEUE, on_message_callback=consume, auto_ack=False)
    print(f"Worker listening on {QUEUE}; task directory: {root}", flush=True)
    try:
        channel.start_consuming()
    finally:
        if connection.is_open:
            connection.close()


def run_consumers(rabbitmq_url, task_dir, count, read_timeout=DEFAULT_READ_TIMEOUT):
    if count == 1:
        run_worker(rabbitmq_url, task_dir, read_timeout)
        return

    workers = []
    try:
        for _ in range(count):
            worker = multiprocessing.Process(target=run_worker, args=(rabbitmq_url, task_dir, read_timeout))
            worker.start()
            workers.append(worker)
        while True:
            for worker in workers:
                worker.join(timeout=0.2)
                if worker.exitcode is not None:
                    raise RuntimeError(f"Consumer {worker.pid} stopped (exit code {worker.exitcode})")
    finally:
        for worker in workers:
            if worker.is_alive():
                worker.terminate()
        for worker in workers:
            worker.join()


def _positive_int(value):
    try:
        number = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be a positive integer") from exc
    if number < 1:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return number


def main():
    parser = argparse.ArgumentParser(description="Process PDF page translation jobs")
    parser.add_argument("--rabbitmq-url", default=DEFAULT_URL)
    parser.add_argument("--task-dir", default="pdf_tasks")
    parser.add_argument("--consumers", type=_positive_int, default=1,
                        help="number of parallel consumers (default: 1)")
    parser.add_argument("--read-timeout", type=_positive_int, default=DEFAULT_READ_TIMEOUT,
                        help="maximum seconds waiting for Ollama data (default: 3600)")
    args = parser.parse_args()
    try:
        run_consumers(args.rabbitmq_url, args.task_dir, args.consumers, args.read_timeout)
    except KeyboardInterrupt:
        print("Worker stopped.")
    except Exception as exc:
        print(f"Worker error: {exc}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()

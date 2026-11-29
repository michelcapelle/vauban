# PDF Translation - Quick Start Guide

## Installation & Setup (5 minutes)

### 1. Start Docker Desktop

Install and start Docker Desktop. If Ollama is already running on the host, stop it first so that port `11434` is available for the container.

### 2. Start RabbitMQ and Ollama

```bash
docker compose up -d --wait
```

Run this from the project directory. The first run downloads both container images. RabbitMQ listens on `localhost:5672` with the local development credentials `guest`/`guest`; Ollama listens on `http://localhost:11434`. Queue data and downloaded models persist in separate Docker volumes. Stop the containers with `docker compose stop` and restart them with `docker compose up -d --wait`. GPU access is not configured in this setup; Ollama runs on the CPU.

To monitor the queue, open the RabbitMQ Management UI at http://localhost:15672 and log in with `guest` / `guest`. Under **Queues and Streams**, select `pdf_translation_pages_parallel` to see waiting and unacknowledged messages.

### 3. Download a Model (First time only)

```bash
docker compose exec ollama ollama pull mistral
```

This downloads the Mistral model into the container's volume. Existing models in a host Ollama installation are not automatically available to the container.

### 4. Install dependencies and start the worker

```bash
python -m pip install -r requirements.txt
```

Start the worker in a terminal from the project directory. Run submission commands from the same directory, or use the same absolute shared task directory for both:

```bash
python pdf_queue.py --task-dir pdf_tasks
```

For parallel processing, add `--consumers 4` (the default is 1). Each consumer processes one page at a time; Ollama and available hardware determine the actual speedup. On CPU-only setups, start with 1 or 2 consumers: too many simultaneous requests can wait in Ollama and time out. The worker streams responses and waits up to 3600 seconds without data; adjust this with `--read-timeout` (in seconds). The Compose RabbitMQ acknowledgement timeout is 4 hours; run `docker compose up -d --wait` to apply it to an existing container. The parallel queue is separate from the old `pdf_translation_pages` queue, whose existing messages are not migrated.

### 5. Test the Ollama Setup

```bash
python test_translation.py
```

If it says "✓ Connection test successful!", Ollama is reachable and the model is installed. This check does not generate a response.

## Basic Usage

### Translate a single PDF

```bash
python translate_pdf.py my_document.pdf --task-dir pdf_tasks
```

The command prints a task ID and exits after queueing. The worker creates `my_document_translated.pdf` when every page has been processed.
Failed page translations are requeued at the back, up to three attempts total.
After that, the PDF contains the successful pages in order. The worker reports
failed page numbers, and `pdf_tasks/<task-ID>/completed.json` lists them with
their errors in `failed_pages`. If every page fails, the PDF has no pages.
Restart existing workers to use this behavior; previously failed tasks must be
submitted again.

To distribute one PDF across multiple installed models, restart all workers with the current code, start at least two consumers, and submit:

```bash
python translate_pdf.py my_document.pdf --task-dir pdf_tasks --models mistral qwen
```

Each page is assigned to the first model available to multi-model tasks sharing the task directory and Ollama URL. Single-model and external requests do not participate in these reservations. Actual concurrency depends on Ollama and
available memory.

### Translate multiple PDFs in a folder

```bash
python translate_pdf_batch.py path/to/folder --task-dir pdf_tasks
```

This queues all PDF files in that folder for the worker.

## Available Models

| Model | Speed | Quality | RAM | Use Case |
|-------|-------|---------|-----|----------|
| **mistral** | Fast | Excellent | 4GB | Recommended for most users |
| llama2 | Slower | Excellent | 7GB | High quality output |
| neural-chat | Fast | Good | 4GB | Natural language |
| qwen | Medium | Excellent | 9GB | Multilingual content |

## Common Issues

**"Cannot connect to local LLM"**
- Check `docker compose ps` and `docker compose logs ollama`.
- Check that the model is downloaded: `docker compose exec ollama ollama list`.

**Port 11434 is already in use**
- Stop the existing host Ollama server before starting the containers.

**"Worker error" at startup**
- Check that Docker Desktop is running and `docker compose up -d --wait` succeeded.
- Check the broker with `docker compose ps` and `docker compose logs rabbitmq`.

**"Model not found"**
- Download it: `docker compose exec ollama ollama pull model_name`

**Slow translation**
- Normal for large PDFs or on slower hardware
- Try using `mistral` model for better speed
- Ensure your computer has at least 4GB free RAM

## Advanced Options

```bash
# Use different model
python translate_pdf.py input.pdf -m llama2

# Specify output file
python translate_pdf.py input.pdf -o translated.pdf

# Custom Ollama URL (if not on localhost)
python translate_pdf.py input.pdf -u http://192.168.1.100:11434/api/generate

# All options together
python translate_pdf.py input.pdf -o output.pdf -m neural-chat -u http://localhost:11434/api/generate
```

## Privacy & Security

✓ **Your documents stay on your configured systems** - Use trusted RabbitMQ and shared storage  
✓ **No API keys needed** - Everything is local  
✓ **Free** - No subscription or costs  
✓ **Works offline** - After downloading the model and container images once  

## System Requirements

- Python 3.7+
- 4GB RAM (8GB recommended)
- 5-10GB disk space for models
- Supported on: Windows, macOS, Linux

## Need Help?

See `PDF_TRANSLATION_README.md` for detailed documentation.

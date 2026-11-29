#!/usr/bin/env python3
"""
Batch PDF Translation Script
Translates multiple PDF files in a directory.
"""

import os
import sys
import argparse
from pathlib import Path
from pdf_queue import enqueue_pdf


def translate_batch(directory, model_name="mistral", llm_url="http://localhost:11434/api/generate",
                    rabbitmq_url="amqp://guest:guest@localhost:5672/%2F", task_dir="pdf_tasks",
                    models=None):
    """
    Translate all PDF files in a directory.
    
    Args:
        directory: Directory containing PDF files
        model_name: Ollama model to use
        llm_url: Ollama API URL
    """
    directory = Path(directory)
    
    if not directory.exists():
        print(f"Error: Directory '{directory}' does not exist")
        sys.exit(1)
    
    # Find all PDF files
    pdf_files = list(directory.glob("*.pdf"))
    
    if not pdf_files:
        print(f"No PDF files found in {directory}")
        sys.exit(0)
    
    print(f"\nFound {len(pdf_files)} PDF file(s) to translate")
    print(f"Models: {', '.join(models)}" if models is not None else f"Model: {model_name}")
    print(f"Output directory: {directory}\n")
    
    failed = 0
    # Queue each file
    for i, pdf_file in enumerate(pdf_files, 1):
        print(f"\n[{i}/{len(pdf_files)}] Processing: {pdf_file.name}")
        print("-" * 60)
        
        try:
            output_file = pdf_file.parent / f"{pdf_file.stem}_translated.pdf"
            task_id = enqueue_pdf(str(pdf_file), str(output_file), model_name, llm_url,
                                  rabbitmq_url, task_dir, models=models)
            print(f"✓ Queued task {task_id}: {output_file.name}")
        
        except Exception as e:
            print(f"✗ Error translating {pdf_file.name}: {e}")
            failed += 1
            continue
    
    print("\n" + "="*60)
    print(f"Batch submission complete: {len(pdf_files) - failed} queued, {failed} failed.")
    print("="*60 + "\n")
    return failed == 0


def main():
    """Main entry point."""
    parser = argparse.ArgumentParser(
        description="Translate multiple PDF files in a directory to English"
    )
    parser.add_argument(
        "directory",
        help="Directory containing PDF files to translate",
        default=".",
        nargs="?"
    )
    model_group = parser.add_mutually_exclusive_group()
    model_group.add_argument(
        "-m", "--model",
        help="Ollama model name (default: mistral)",
        default="mistral"
    )
    model_group.add_argument(
        "--models", nargs="+", metavar="MODEL",
        help="use at least two models, assigning each page to the first available model"
    )
    parser.add_argument(
        "-u", "--url",
        help="Ollama API URL (default: http://localhost:11434/api/generate)",
        default="http://localhost:11434/api/generate"
    )
    parser.add_argument("--rabbitmq-url", default="amqp://guest:guest@localhost:5672/%2F")
    parser.add_argument("--task-dir", default="pdf_tasks")
    
    args = parser.parse_args()
    
    if not translate_batch(args.directory, args.model, args.url, args.rabbitmq_url, args.task_dir,
                           models=args.models):
        sys.exit(1)


if __name__ == "__main__":
    main()

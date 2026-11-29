#!/usr/bin/env python3
"""
Test script to verify PDF translation setup and demonstrate usage.
"""

import sys
import os
from pathlib import Path

# Add the repo to the path
sys.path.insert(0, str(Path(__file__).parent))

from translate_pdf import PDFTranslator


def test_connection():
    """Test connection to Ollama."""
    print("\n" + "="*60)
    print("PDF Translation Script - Connection Test")
    print("="*60 + "\n")
    
    try:
        # Try to connect to Ollama with default settings
        translator = PDFTranslator(
            llm_api_url="http://localhost:11434/api/generate",
            model_name="mistral"
        )
        print("\n✓ Connection test successful!")
        print("The PDF translator is ready to use.\n")
        return True
    
    except RuntimeError as exc:
        print(f"\n✗ {exc}")
        print("\n✗ Connection test failed.")
        print("\nTo use the PDF translation script, you need to:")
        print("1. Start Docker Desktop")
        print("2. Run 'docker compose up -d --wait'")
        print("3. Download a model: 'docker compose exec ollama ollama pull mistral'")
        print("4. Try again\n")
        return False


def print_usage():
    """Print usage instructions."""
    print("\n" + "="*60)
    print("Usage Instructions")
    print("="*60 + "\n")
    
    print("Basic usage:")
    print("  python translate_pdf.py input.pdf\n")
    
    print("Advanced options:")
    print("  python translate_pdf.py input.pdf -o output.pdf -m llama2\n")
    
    print("Options:")
    print("  -o, --output PATH     Output PDF file path")
    print("  -m, --model NAME      Ollama model name (default: mistral)")
    print("  -u, --url URL         Ollama API URL\n")
    
    print("Supported models:")
    print("  - mistral      (Recommended, good balance)")
    print("  - llama2       (High quality, slower)")
    print("  - neural-chat  (Good for conversations)")
    print("  - dolphin-mixtral (Highest quality, requires 26GB RAM)")
    print("  - qwen         (Good for multilingual texts)\n")


if __name__ == "__main__":
    print("\nPDF Translation Script Test\n")
    
    # Test connection
    if test_connection():
        print_usage()
        print("="*60)
        print("Next steps:")
        print("1. Place your PDF file in the same directory")
        print("2. Run: python translate_pdf.py your_file.pdf")
        print("3. Wait for the translation to complete")
        print("4. Find your_file_translated.pdf in the same directory")
        print("="*60 + "\n")
    else:
        sys.exit(1)

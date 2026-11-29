#!/usr/bin/env python3
"""
PDF Translation Script with Local LLM
Translates PDF documents from any language to English using a local LLM (Ollama).
Supports any Ollama model that can perform translations.
"""

import os
import sys
import argparse
import json
import time
from pathlib import Path
from typing import List, Tuple
import requests

# Avoid UnicodeEncodeError for ✓/✗ on Windows consoles
for _stream in (sys.stdout, sys.stderr):
    if hasattr(_stream, "reconfigure"):
        _stream.reconfigure(encoding="utf-8", errors="replace")

try:
    import PyPDF2
except ImportError:
    print("Error: PyPDF2 is not installed. Installing...")
    os.system("pip install PyPDF2 -q")
    import PyPDF2

try:
    from reportlab.lib.pagesizes import letter
    from reportlab.lib.units import inch
    from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
    from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, PageBreak
except ImportError:
    print("Error: ReportLab is not installed. Installing...")
    os.system("pip install reportlab -q")
    from reportlab.lib.pagesizes import letter
    from reportlab.lib.units import inch
    from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
    from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, PageBreak

try:
    from langdetect import detect, LangDetectException
except ImportError:
    print("Error: langdetect is not installed. Installing...")
    os.system("pip install langdetect -q")
    from langdetect import detect, LangDetectException

try:
    import requests
except ImportError:
    print("Error: requests is not installed. Installing...")
    os.system("pip install requests -q")
    import requests


DEFAULT_READ_TIMEOUT = 3600


class PDFTranslator:
    """Handles PDF extraction, translation, and generation using local LLM."""
    
    def __init__(self, llm_api_url: str = "http://localhost:11434/api/generate",
                 model_name: str = "mistral", max_retries: int = 3,
                 request_timeout: int = DEFAULT_READ_TIMEOUT):
        """
        Initialize the PDF translator with local LLM support.
        
        Args:
            llm_api_url: URL to the local LLM API endpoint
                        Default: Ollama API endpoint (localhost:11434)
            model_name: Name of the model to use (e.g., 'mistral', 'llama2', 'neural-chat')
            max_retries: Maximum number of retries for API calls
            request_timeout: Maximum seconds without a response from Ollama
        """
        self.llm_api_url = llm_api_url
        self.model_name = model_name
        self.max_retries = max_retries
        self.session = requests.Session()
        self.request_timeout = request_timeout
        
        # Test connection to LLM
        self._test_connection()
    
    def _test_connection(self):
        """Test if the local LLM is accessible."""
        print(f"Testing connection to local LLM at {self.llm_api_url}")
        try:
            tags_url = self.llm_api_url.rsplit("/api/", 1)[0] + "/api/tags"
            response = self.session.get(tags_url, timeout=10)
            if response.status_code != 200:
                raise RuntimeError(f"Ollama returned status {response.status_code} for {tags_url}")
            names = [model["name"] for model in response.json()["models"]]
            model_name = self.model_name
            if ":" not in model_name.rsplit("/", 1)[-1]:
                model_name += ":latest"
            if model_name not in names and self.model_name not in names:
                raise RuntimeError(
                    f"Model '{self.model_name}' not found. Installed models: {', '.join(names) or 'none'}. "
                    f"Install it with: docker compose exec ollama ollama pull {self.model_name}"
                )
            print(f"✓ Successfully connected to local LLM (model: {self.model_name})")
        except requests.exceptions.ConnectionError as exc:
            raise RuntimeError(
                f"Cannot connect to local LLM at {self.llm_api_url}. "
                "Start Docker Compose with: docker compose up -d --wait. "
                f"Install the model with: docker compose exec ollama ollama pull {self.model_name}"
            ) from exc
        except (requests.exceptions.RequestException, ValueError, KeyError, TypeError) as exc:
            raise RuntimeError(f"Error checking Ollama connection: {exc}") from exc
    
    def _translate_with_llm(self, text: str, source_lang: str = "auto") -> str:
        """
        Translate text using local LLM via Ollama API.
        
        Args:
            text: Text to translate
            source_lang: Source language (auto-detected if 'auto')
            
        Returns:
            Translated text
        """
        if not text or text.isspace():
            return text
        
        # Create translation prompt
        prompt = f"""You are a professional translator. Translate the following text to English.
Only provide the translation, without any explanation or additional text.
If the text is already in English, return it unchanged.

Text to translate:
{text}

Translation:"""
        
        last_error = None
        for attempt in range(self.max_retries):
            try:
                response = self.session.post(
                    self.llm_api_url,
                    json={
                        "model": self.model_name,
                        "prompt": prompt,
                        "stream": True,
                        "temperature": 0.3,
                    },
                    stream=True,
                    timeout=(10, self.request_timeout)
                )
                try:
                    if response.status_code != 200:
                        raise RuntimeError(f"LLM returned status {response.status_code}")
                    chunks = []
                    done = False
                    for line in response.iter_lines():
                        if not line:
                            continue
                        result = json.loads(line)
                        if "error" in result:
                            raise RuntimeError(f"Ollama error: {result['error']}")
                        chunks.append(result.get("response", ""))
                        if result.get("done") is True:
                            done = True
                            break
                    if not done:
                        raise RuntimeError("Ollama stream ended before completion")
                    translated_text = "".join(chunks).strip()
                    if not translated_text:
                        raise RuntimeError("Ollama returned an empty translation")
                    if translated_text.startswith('"') and translated_text.endswith('"'):
                        translated_text = translated_text[1:-1]
                    return translated_text
                finally:
                    response.close()
            except (requests.exceptions.RequestException, ValueError, TypeError, RuntimeError) as exc:
                last_error = exc
                print(f"  Error on attempt {attempt + 1}/{self.max_retries}: {exc}")
                if attempt + 1 < self.max_retries:
                    time.sleep(2 ** attempt)

        raise RuntimeError(f"Translation failed after {self.max_retries} attempts: {last_error}") from last_error
    
    @staticmethod
    def extract_text_from_pdf(pdf_path: str) -> List[Tuple[int, str]]:
        """
        Extract text from PDF file.
        
        Args:
            pdf_path: Path to the PDF file
            
        Returns:
            List of tuples (page_number, text)
        """
        print(f"Extracting text from: {pdf_path}")
        pages_text = []
        
        try:
            with open(pdf_path, 'rb') as file:
                pdf_reader = PyPDF2.PdfReader(file)
                num_pages = len(pdf_reader.pages)
                
                for page_num in range(num_pages):
                    page = pdf_reader.pages[page_num]
                    text = page.extract_text()
                    pages_text.append((page_num + 1, text or ""))
                    print(f"  Extracted page {page_num + 1}/{num_pages}")
        
        except Exception as e:
            print(f"Error extracting text from PDF: {e}")
            raise
        
        return pages_text
    
    def detect_language(self, text: str) -> str:
        """
        Detect the language of the given text.
        
        Args:
            text: Text to detect language from
            
        Returns:
            Language code (e.g., 'fr' for French, 'en' for English)
        """
        try:
            clean_text = text[:1000].strip()
            if not clean_text:
                return 'unknown'
            
            language = detect(clean_text)
            return language
        except LangDetectException:
            return 'unknown'
    
    def translate_pages(self, pages_text: List[Tuple[int, str]]) -> List[Tuple[int, str, str]]:
        """
        Translate all extracted pages using local LLM.
        
        Args:
            pages_text: List of (page_number, text) tuples
            
        Returns:
            List of (page_number, original_text, translated_text) tuples
        """
        translated_pages = []
        
        for page_num, text in pages_text:
            print(f"Translating page {page_num}...")
            
            # Detect language
            detected_lang = self.detect_language(text)
            print(f"  Detected language: {detected_lang}")
            
            # Skip if already English
            if detected_lang == 'en':
                print(f"  Page {page_num} is already in English, skipping translation")
                translated_pages.append((page_num, text, text))
                continue
            
            # Translate using local LLM
            translated_text = self._translate_with_llm(text, detected_lang)
            translated_pages.append((page_num, text, translated_text))
        
        return translated_pages
    
    @staticmethod
    def create_translated_pdf(translated_pages: List[Tuple[int, str, str]],
                             output_path: str):
        """
        Create a new PDF with translated text.
        
        Args:
            translated_pages: List of (page_number, original_text, translated_text) tuples
            output_path: Path to save the output PDF
        """
        print(f"Creating translated PDF: {output_path}")
        
        try:
            styles = getSampleStyleSheet()
            story = []
            
            # Custom style for body text
            body_style = ParagraphStyle(
                'CustomBody',
                parent=styles['Normal'],
                fontSize=11,
                leading=14,
                alignment=4,
            )
            
            for page_num, original_text, translated_text in translated_pages:
                # Add page header
                title_style = ParagraphStyle(
                    'PageTitle',
                    parent=styles['Heading2'],
                    fontSize=14,
                    textColor='#333333',
                    spaceAfter=12,
                )
                
                title = Paragraph(f"<b>Page {page_num}</b>", title_style)
                story.append(title)
                story.append(Spacer(1, 0.2 * inch))
                
                # Add translated text
                try:
                    # Split text into chunks to avoid issues with long paragraphs
                    chunks = translated_text.split('\n\n')
                    for chunk in chunks:
                        if chunk.strip():
                            para = Paragraph(chunk.strip(), body_style)
                            story.append(para)
                            story.append(Spacer(1, 0.1 * inch))
                except Exception as e:
                    print(f"  Warning: Could not format page {page_num}: {e}")
                    para = Paragraph(
                        translated_text.replace('\n', '<br/>'), 
                        body_style
                    )
                    story.append(para)
                
                # Add page break
                story.append(PageBreak())
            
            # Build PDF
            doc = SimpleDocTemplate(
                output_path,
                pagesize=letter,
                rightMargin=0.75 * inch,
                leftMargin=0.75 * inch,
                topMargin=0.75 * inch,
                bottomMargin=0.75 * inch,
            )
            doc.build(story)
            print(f"PDF created successfully: {output_path}")
        
        except Exception as e:
            print(f"Error creating PDF: {e}")
            raise
    
    def translate_pdf(self, input_pdf: str, output_pdf: str = None) -> str:
        """
        Queue a PDF for translation by the separate worker.
        
        Args:
            input_pdf: Path to input PDF
            output_pdf: Path to output PDF (optional, defaults to input + '_translated.pdf')
            
        Returns:
            Expected path to the output PDF; it may not exist yet.
        """
        from pdf_queue import enqueue_pdf

        base_path = Path(input_pdf)
        if output_pdf is None:
            output_pdf = str(base_path.parent / f"{base_path.stem}_translated.pdf")
        task_id = enqueue_pdf(input_pdf, output_pdf, self.model_name, self.llm_api_url)
        print(f"Task {task_id} queued; output will be saved to: {output_pdf}")
        return output_pdf


def main():
    """Main entry point."""
    parser = argparse.ArgumentParser(
        description="Translate PDF documents from any language to English using a local LLM"
    )
    parser.add_argument(
        "input_pdf",
        help="Path to the input PDF file"
    )
    parser.add_argument(
        "-o", "--output",
        help="Path to the output PDF file (default: input_name_translated.pdf)",
        default=None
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
    parser.add_argument(
        "--rabbitmq-url", default="amqp://guest:guest@localhost:5672/%2F",
        help="RabbitMQ connection URL"
    )
    parser.add_argument(
        "--task-dir", default="pdf_tasks",
        help="Shared task directory (must be accessible to the worker)"
    )
    
    args = parser.parse_args()
    
    try:
        from pdf_queue import enqueue_pdf

        input_path = Path(args.input_pdf)
        output_path = args.output or str(input_path.with_name(input_path.stem + "_translated.pdf"))
        task_id = enqueue_pdf(
            args.input_pdf, output_path, args.model, args.url,
            args.rabbitmq_url, args.task_dir, models=args.models
        )
        print(f"Task {task_id} queued. Expected output: {output_path}")
        sys.exit(0)
    
    except Exception as e:
        print(f"Error: {e}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()

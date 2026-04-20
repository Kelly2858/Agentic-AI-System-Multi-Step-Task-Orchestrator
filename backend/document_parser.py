"""
Document Parser — Extracts text from uploaded files in various formats.
Supports PDF, DOCX, XLSX, CSV, TXT, MD, JSON, XML, HTML.
"""

import io
import csv
import json
import logging
from pathlib import Path

logger = logging.getLogger(__name__)

SUPPORTED_EXTENSIONS = {
    '.txt', '.md', '.csv', '.json', '.xml', '.html', '.htm',
    '.py', '.js', '.ts', '.java', '.c', '.cpp', '.go', '.rs',
    '.pdf', '.docx', '.xlsx', '.xls', '.log', '.yaml', '.yml',
    '.env', '.ini', '.cfg', '.toml', '.sql', '.sh', '.bat',
}

MAX_CHARS = 50000  # Limit to avoid overwhelming the LLM


def get_supported_formats() -> list[str]:
    """Return list of supported file extensions."""
    return sorted(SUPPORTED_EXTENSIONS)


def extract_text(filename: str, content: bytes) -> str:
    """
    Extract text from a file based on its extension.
    
    Args:
        filename: Original filename with extension.
        content: Raw file bytes.
    
    Returns:
        Extracted text content.
    """
    ext = Path(filename).suffix.lower()
    
    try:
        if ext == '.pdf':
            return _extract_pdf(content)
        elif ext == '.docx':
            return _extract_docx(content)
        elif ext in ('.xlsx', '.xls'):
            return _extract_xlsx(content)
        elif ext == '.csv':
            return _extract_csv(content)
        elif ext == '.json':
            return _extract_json(content)
        else:
            return _extract_text(content)
    except Exception as e:
        logger.error(f"Failed to extract text from {filename}: {e}")
        # Fallback: try as plain text
        try:
            return _extract_text(content)
        except Exception:
            raise ValueError(f"Cannot read file '{filename}': {e}")


def _extract_pdf(content: bytes) -> str:
    """Extract text from PDF."""
    from PyPDF2 import PdfReader
    reader = PdfReader(io.BytesIO(content))
    pages = []
    for i, page in enumerate(reader.pages):
        text = page.extract_text()
        if text:
            pages.append(f"[Page {i+1}]\n{text}")
    result = "\n\n".join(pages)
    return result[:MAX_CHARS] if len(result) > MAX_CHARS else result


def _extract_docx(content: bytes) -> str:
    """Extract text from DOCX."""
    from docx import Document
    doc = Document(io.BytesIO(content))
    paragraphs = [p.text for p in doc.paragraphs if p.text.strip()]
    result = "\n\n".join(paragraphs)
    return result[:MAX_CHARS] if len(result) > MAX_CHARS else result


def _extract_xlsx(content: bytes) -> str:
    """Extract text from Excel files."""
    from openpyxl import load_workbook
    wb = load_workbook(io.BytesIO(content), read_only=True, data_only=True)
    sheets = []
    for sheet_name in wb.sheetnames:
        ws = wb[sheet_name]
        rows = []
        for row in ws.iter_rows(values_only=True):
            row_data = [str(c) if c is not None else '' for c in row]
            if any(r.strip() for r in row_data):
                rows.append(" | ".join(row_data))
        if rows:
            sheets.append(f"[Sheet: {sheet_name}]\n" + "\n".join(rows))
    wb.close()
    result = "\n\n".join(sheets)
    return result[:MAX_CHARS] if len(result) > MAX_CHARS else result


def _extract_csv(content: bytes) -> str:
    """Extract text from CSV."""
    text = content.decode('utf-8', errors='replace')
    reader = csv.reader(io.StringIO(text))
    rows = []
    for row in reader:
        rows.append(" | ".join(row))
    result = "\n".join(rows)
    return result[:MAX_CHARS] if len(result) > MAX_CHARS else result


def _extract_json(content: bytes) -> str:
    """Format JSON content."""
    text = content.decode('utf-8', errors='replace')
    try:
        data = json.loads(text)
        result = json.dumps(data, indent=2, ensure_ascii=False)
    except json.JSONDecodeError:
        result = text
    return result[:MAX_CHARS] if len(result) > MAX_CHARS else result


def _extract_text(content: bytes) -> str:
    """Read as plain text."""
    for encoding in ('utf-8', 'latin-1', 'cp1252'):
        try:
            text = content.decode(encoding)
            return text[:MAX_CHARS] if len(text) > MAX_CHARS else text
        except (UnicodeDecodeError, ValueError):
            continue
    raise ValueError("Could not decode file as text")

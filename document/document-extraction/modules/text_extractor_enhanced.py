import logging
import os
import re
import unicodedata

log_level = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=getattr(logging, log_level, logging.INFO),
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)

SUPPORTED_EXTENSIONS = {
    ".pdf", ".doc", ".docx", ".xlsx", ".xls", ".pptx", ".ppt",
    ".txt", ".csv", ".html", ".htm", ".json",
}


def get_minio_client():
    global _minio_client
    if _minio_client is None:
        endpoint = os.getenv("S3_ENDPOINT")
        access_key = os.getenv("S3_ACCESS_KEY")
        secret_key = os.getenv("S3_SECRET_KEY")
        if not endpoint or not access_key or not secret_key:
            raise ValueError("S3 credentials not properly configured")

        _minio_client = Minio(
            endpoint=endpoint,
            access_key=access_key,
            secret_key=secret_key,
            secure=False,
        )
    return _minio_client


def extract_text_from_pdf(file_path):
    """Extract native PDF text while preserving page numbers."""

    import fitz

    pages = []

    with fitz.open(file_path) as document:
        for page_number, page in enumerate(document, start=1):
            text = page.get_text("text")

            pages.append({
                "page": page_number,
                "text": clean_text(text),
            })

    return pages


def extract_text_from_docx(file_path):
    text = ""

    try:
        import subprocess

        result = subprocess.run(
            ["pandoc", "--from=docx", "--to=markdown", file_path],
            capture_output=True,
            text=True,
            timeout=30,
        )
        if result.returncode == 0 and result.stdout.strip():
            return result.stdout
    except Exception:
        pass

    try:
        from docx import Document

        doc = Document(file_path)
        paragraphs = []
        for para in doc.paragraphs:
            if para.text.strip():
                paragraphs.append(para.text)

        for table in doc.tables:
            for row in table.rows:
                row_data = [cell.text.strip() for cell in row.cells]
                paragraphs.append(" | ".join(row_data))

        text = "\n\n".join(paragraphs)
        if text.strip():
            return text
    except Exception:
        pass

    return text


def extract_text_from_xlsx(file_path):
    text = ""
    try:
        import pandas as pd

        excel_file = pd.ExcelFile(file_path)
        for sheet_name in excel_file.sheet_names:
            df = pd.read_excel(file_path, sheet_name=sheet_name)
            if not df.empty:
                text += f"# Sheet: {sheet_name}\n\n"
                text += df.to_markdown(index=False) + "\n\n"
    except Exception:
        pass

    return text


def extract_text_from_pptx(file_path):
    text = ""
    try:
        from pptx import Presentation

        prs = Presentation(file_path)
        for i, slide in enumerate(prs.slides, 1):
            text += f"# Slide {i}\n\n"
            for shape in slide.shapes:
                if hasattr(shape, "text") and shape.text.strip():
                    text += shape.text + "\n"
            text += "\n"
    except Exception:
        pass

    return text


def extract_text_from_file(file_path):
    """Extract document text in a consistent page-based format."""

    file_ext = os.path.splitext(file_path.lower())[1]

    if file_ext not in SUPPORTED_EXTENSIONS:
        raise ValueError(f"Unsupported file format: {file_ext}")

    if file_ext == ".pdf":
        return extract_text_from_pdf(file_path)

    elif file_ext in [".docx", ".doc"]:
        text = extract_text_from_docx(file_path)

    elif file_ext in [".xlsx", ".xls"]:
        text = extract_text_from_xlsx(file_path)

    elif file_ext in [".pptx", ".ppt"]:
        text = extract_text_from_pptx(file_path)

    elif file_ext in [".txt", ".csv", ".json", ".html", ".htm"]:
        with open(file_path, "r", encoding="utf-8", errors="ignore") as f:
            text = f.read()

    else:
        raise ValueError(f"Unsupported file format: {file_ext}")

    return [
        {
            "page": 1,
            "text": clean_text(text),
        }
    ]


def clean_text(text):
    """Normalize extracted text without altering its content."""

    if not text:
        return text

    text = unicodedata.normalize("NFC", text)

    # Normalize line endings
    text = text.replace("\r\n", "\n").replace("\r", "\n")

    # Remove unwanted control characters
    text = re.sub(r"[\x00-\x08\x0B\x0E-\x1F]", "", text)

    # Normalize page breaks
    text = text.replace("\x0c", "\n\n")

    # Remove excessive blank lines
    text = re.sub(r"\n{3,}", "\n\n", text)

    return text.strip()


def detect_language(text):
    if not text or len(text.strip()) < 50:
        return "unknown"

    try:
        from langdetect import detect, LangDetectException

        sample = text[: min(5000, len(text))]
        try:
            return detect(sample)
        except LangDetectException:
            return "unknown"
    except Exception:
        return "unknown"

def execute(file_path):
    """Extract text from an already downloaded document."""

    if not os.path.isfile(file_path):
        raise FileNotFoundError(file_path)

    pages = extract_text_from_file(file_path)

    full_text = "\n\n".join(
        page["text"]
        for page in pages
        if page["text"].strip()
    )

    language = detect_language(full_text)

    return {
        "success": True,
        "pages": pages,
        "text": full_text,
        "language": language,
        "word_count": len(full_text.split()),
        "char_count": len(full_text),
        "page_count": len(pages),
        "is_empty": not bool(full_text.strip()),
        "error": None,
    }
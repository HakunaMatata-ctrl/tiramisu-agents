import logging
import mimetypes
import os
import subprocess
from io import BytesIO

import fitz
from docx import Document
from minio import Minio
from openpyxl import load_workbook
from PIL import Image, UnidentifiedImageError
from pptx import Presentation
from modules import config

logger = logging.getLogger(__name__)

_minio_client = None
SUPPORTED_EXTENSIONS = {".docx", ".pdf", ".xlsx", ".pptx", ".doc", ".ppt", ".xls"}

def get_minio_client():
    global _minio_client

    if _minio_client is None:
        _minio_client = Minio(
            endpoint=config.S3_ENDPOINT,
            access_key=config.S3_ACCESS_KEY,
            secret_key=config.S3_SECRET_KEY,
            secure=config.S3_SECURE,
        )

    return _minio_client

def convert_to_modern_format(file_path):
    output_dir = os.path.dirname(file_path)
    if file_path.lower().endswith(".doc"):
        target_format = "docx"
    elif file_path.lower().endswith(".xls"):
        target_format = "xlsx"
    elif file_path.lower().endswith(".ppt"):
        target_format = "pptx"
    else:
        return file_path

    subprocess.run(
        ["libreoffice", "--headless", "--convert-to", target_format, file_path, "--outdir", output_dir],
        check=True,
    )
    return f"{os.path.splitext(file_path)[0]}.{target_format}"



def save_image_with_correct_extension(
    image_data,
    base_filename,
    output_folder,
    bucket,
    base_object_path,
    workspace_id,
    uploader_id,
):
    """Validate, upload and return extracted image metadata."""

    minio_client = get_minio_client()

    try:
        with Image.open(BytesIO(image_data)) as image:
            image_format = image.format
            image.verify()

        extension = {
            "JPEG": "jpg",
            "PNG": "png",
            "TIFF": "tiff",
            "GIF": "gif",
            "BMP": "bmp",
            "WEBP": "webp",
        }.get(image_format, image_format.lower())

        image_filename = f"{base_filename}.{extension}"
        image_path = os.path.join(output_folder, image_filename)

        with open(image_path, "wb") as output:
            output.write(image_data)

        s3_path = f"{base_object_path}/{image_filename}"

        content_type = (
            Image.MIME.get(image_format)
            or mimetypes.guess_type(image_filename)[0]
            or "application/octet-stream"
        )

        metadata = {
            "Filetype": "IMAGE",
            "Originalname": image_filename,
            "Uploadedby": str(uploader_id),
            "Workspaceid": str(workspace_id),
        }

        minio_client.fput_object(
            bucket,
            s3_path,
            image_path,
            content_type=content_type,
            metadata=metadata,
        )

        logger.info("Uploaded extracted image: %s", s3_path)

        return {
            "file_name": image_filename,
            "file_path": s3_path,
            "file_size": os.path.getsize(image_path),
            "mime_type": content_type,
        }

    except UnidentifiedImageError:
        logger.warning(
            "Unsupported or corrupted image: %s",
            base_filename,
        )
        return None



def extract_images_from_docx(docx_path, bucket, base_object_path, document_id, output_folder, workspace_id, uploader_id):
    image_objects = []
    image_count = 0
    doc = Document(docx_path)
    for rel in doc.part.rels.values():
        if "image" in rel.target_ref:
            try:
                image_data = rel.target_part.blob
                base_filename = f"{document_id}-img{image_count}"
                s3_path = save_image_with_correct_extension(
                    image_data, base_filename, output_folder, bucket, base_object_path, workspace_id, uploader_id
                )
                if s3_path:
                    image_objects.append(s3_path)
                    image_count += 1
            except Exception as e:
                logger.warning("Failed to extract image: %s", e)
    logger.info("Total images extracted from Word document: %d", image_count)
    return image_objects

def extract_images_from_pdf(
    pdf_path,
    bucket,
    base_object_path,
    document_id,
    output_folder,
    workspace_id,
    uploader_id,
):
    """Extract embedded images and render pages without native text."""

    image_objects = []

    with fitz.open(pdf_path) as pdf_document:

        for page_number, page in enumerate(
            pdf_document, start=1
        ):

            # Extract embedded images
            for image_number, img in enumerate(
                page.get_images(full=True), start=1
            ):
                xref = img[0]

                base_image = pdf_document.extract_image(xref)

                if not base_image:
                    continue

                base_filename = (
                    f"{document_id}-page{page_number}"
                    f"-img{image_number}"
                )

                image = save_image_with_correct_extension(
                    base_image["image"],
                    base_filename,
                    output_folder,
                    bucket,
                    base_object_path,
                    workspace_id,
                    uploader_id,
                )

                if image:
                    image_objects.append(image)

            # Render pages without native text for OCR
            if not page.get_text("text").strip():

                pixmap = page.get_pixmap(
                    dpi=200,
                    alpha=False,
                )

                base_filename = (
                    f"{document_id}-page{page_number}-scan"
                )

                image = save_image_with_correct_extension(
                    pixmap.tobytes("png"),
                    base_filename,
                    output_folder,
                    bucket,
                    base_object_path,
                    workspace_id,
                    uploader_id,
                )

                if image:
                    image_objects.append(image)

                logger.info(
                    "Rendered page %d for OCR",
                    page_number,
                )

    logger.info(
        "Total images extracted from PDF: %d",
        len(image_objects),
    )

    return image_objects

def extract_images_from_xlsx(xlsx_path, bucket, base_object_path, document_id, output_folder, workspace_id, uploader_id):
    image_objects = []
    image_count = 0
    workbook = load_workbook(xlsx_path)
    for sheet_index, sheet_name in enumerate(workbook.sheetnames, start=1):
        worksheet = workbook[sheet_name]
        for image in worksheet._images:
            try:
                image_data = image._data()
                base_filename = f"{document_id}-page{sheet_index}-img{image_count}"
                s3_path = save_image_with_correct_extension(
                    image_data, base_filename, output_folder, bucket, base_object_path, workspace_id, uploader_id
                )
                if s3_path:
                    image_objects.append(s3_path)
                    image_count += 1
            except Exception as e:
                logger.warning("Failed to extract image from sheet %s: %s", sheet_name, e)

    logger.info("Total images extracted from Excel file: %d", image_count)
    return image_objects


def extract_images_from_pptx(pptx_path, bucket, base_object_path, document_id, output_folder, workspace_id, uploader_id):
    image_objects = []
    image_count = 0
    presentation = Presentation(pptx_path)
    for slide_index, slide in enumerate(presentation.slides, start=1):
        for shape in slide.shapes:
            if hasattr(shape, "image") and shape.image:
                try:
                    image_data = shape.image.blob
                    base_filename = f"{document_id}-page{slide_index}-img{image_count}"
                    s3_path = save_image_with_correct_extension(
                        image_data, base_filename, output_folder, bucket, base_object_path, workspace_id, uploader_id
                    )
                    if s3_path:
                        image_objects.append(s3_path)
                        image_count += 1
                except Exception as e:
                    logger.warning("Failed to extract image from slide %d: %s", slide_index, e)

    logger.info("Total images extracted from PowerPoint: %d", image_count)
    return image_objects


def extract_images(doc_path, bucket, base_object_path, document_id, output_folder, workspace_id, uploader_id):
    if doc_path.lower().endswith((".doc", ".ppt", ".xls")):
        doc_path = convert_to_modern_format(doc_path)

    if doc_path.lower().endswith(".docx"):
        return extract_images_from_docx(doc_path, bucket, base_object_path, document_id, output_folder, workspace_id, uploader_id)
    if doc_path.lower().endswith(".pdf"):
        return extract_images_from_pdf(doc_path, bucket, base_object_path, document_id, output_folder, workspace_id, uploader_id)
    if doc_path.lower().endswith(".xlsx"):
        return extract_images_from_xlsx(doc_path, bucket, base_object_path, document_id, output_folder, workspace_id, uploader_id)
    if doc_path.lower().endswith(".pptx"):
        return extract_images_from_pptx(doc_path, bucket, base_object_path, document_id, output_folder, workspace_id, uploader_id)
    return []

def execute(
    file_path,
    document_id,
    output_folder,
    workspace_id,
    uploader_id,
):
    """Extract and upload images from an already downloaded document."""

    if not os.path.isfile(file_path):
        raise FileNotFoundError(file_path)

    file_extension = os.path.splitext(file_path)[1].lower()

    if file_extension not in SUPPORTED_EXTENSIONS:
        return {
            "success": True,
            "images": [],
            "image_count": 0,
            "error": None,
        }

    if not workspace_id or not uploader_id:
        raise ValueError("Missing workspace or uploader ID")

    os.makedirs(output_folder, exist_ok=True)

    base_object_path = f"uploads/image/{workspace_id}"

    image_objects = extract_images(
        file_path,
        config.S3_BUCKET,
        base_object_path,
        document_id,
        output_folder,
        workspace_id,
        uploader_id,
    )

    logger.info(
        "Extracted %d images from document %s",
        len(image_objects),
        document_id,
    )

    return {
        "success": True,
        "images": image_objects,
        "image_count": len(image_objects),
        "error": None,
    }

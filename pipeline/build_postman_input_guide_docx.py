import json
import zipfile
from pathlib import Path
from xml.sax.saxutils import escape

PIPELINE_DIR = Path(__file__).resolve().parent
COLLECTION_PATH = PIPELINE_DIR / "EduLITE_ETL_Postman_Collection.json"
OUT_PATH = PIPELINE_DIR / "EduLITE_Postman_Input_Guide.docx"
FALLBACK_OUT_PATH = PIPELINE_DIR / "EduLITE_Postman_Input_Guide_With_Bodies.docx"

CONTENT_TYPES = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
  <Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>
  <Default Extension="xml" ContentType="application/xml"/>
  <Override PartName="/word/document.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml"/>
  <Override PartName="/word/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.styles+xml"/>
</Types>
"""

RELS = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="word/document.xml"/>
</Relationships>
"""

WORD_RELS = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>
</Relationships>
"""

STYLES = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<w:styles xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">
  <w:docDefaults>
    <w:rPrDefault>
      <w:rPr>
        <w:rFonts w:ascii="Calibri" w:hAnsi="Calibri" w:cs="Calibri"/>
        <w:sz w:val="22"/>
        <w:color w:val="1F2937"/>
      </w:rPr>
    </w:rPrDefault>
    <w:pPrDefault>
      <w:pPr>
        <w:spacing w:after="110" w:line="276" w:lineRule="auto"/>
      </w:pPr>
    </w:pPrDefault>
  </w:docDefaults>
  <w:style w:type="paragraph" w:styleId="Title">
    <w:name w:val="Title"/>
    <w:pPr><w:spacing w:before="0" w:after="80"/></w:pPr>
    <w:rPr><w:b/><w:sz w:val="42"/><w:color w:val="0F172A"/></w:rPr>
  </w:style>
  <w:style w:type="paragraph" w:styleId="Subtitle">
    <w:name w:val="Subtitle"/>
    <w:pPr><w:spacing w:before="0" w:after="180"/></w:pPr>
    <w:rPr><w:sz w:val="22"/><w:color w:val="475569"/></w:rPr>
  </w:style>
  <w:style w:type="paragraph" w:styleId="Heading1">
    <w:name w:val="Heading 1"/>
    <w:pPr>
      <w:spacing w:before="240" w:after="100"/>
      <w:pBdr><w:bottom w:val="single" w:sz="6" w:space="4" w:color="2563EB"/></w:pBdr>
    </w:pPr>
    <w:rPr><w:b/><w:sz w:val="28"/><w:color w:val="1E3A8A"/></w:rPr>
  </w:style>
  <w:style w:type="paragraph" w:styleId="Heading2">
    <w:name w:val="Heading 2"/>
    <w:pPr><w:spacing w:before="180" w:after="70"/></w:pPr>
    <w:rPr><w:b/><w:sz w:val="24"/><w:color w:val="0F172A"/></w:rPr>
  </w:style>
  <w:style w:type="paragraph" w:styleId="CodeBlock">
    <w:name w:val="Code Block"/>
    <w:pPr>
      <w:shd w:val="clear" w:color="auto" w:fill="F1F5F9"/>
      <w:ind w:left="200" w:right="200"/>
      <w:spacing w:before="60" w:after="100" w:line="240" w:lineRule="auto"/>
      <w:pBdr><w:left w:val="single" w:sz="12" w:space="8" w:color="2563EB"/></w:pBdr>
    </w:pPr>
    <w:rPr>
      <w:rFonts w:ascii="Consolas" w:hAnsi="Consolas" w:cs="Consolas"/>
      <w:sz w:val="18"/>
      <w:color w:val="0F172A"/>
    </w:rPr>
  </w:style>
  <w:style w:type="paragraph" w:styleId="Callout">
    <w:name w:val="Callout"/>
    <w:pPr>
      <w:shd w:val="clear" w:color="auto" w:fill="EFF6FF"/>
      <w:ind w:left="200" w:right="200"/>
      <w:spacing w:before="80" w:after="140"/>
      <w:pBdr><w:left w:val="single" w:sz="18" w:space="10" w:color="1D4ED8"/></w:pBdr>
    </w:pPr>
    <w:rPr><w:sz w:val="21"/><w:color w:val="1E3A8A"/></w:rPr>
  </w:style>
</w:styles>
"""


def p(text: str, style: str | None = None, bold_prefix: str | None = None) -> str:
    ppr = f'<w:pPr><w:pStyle w:val="{style}"/></w:pPr>' if style else ""
    runs = ""
    if bold_prefix:
        runs += f'<w:r><w:rPr><w:b/></w:rPr><w:t xml:space="preserve">{escape(bold_prefix)}</w:t></w:r>'
    runs += f'<w:r><w:t xml:space="preserve">{escape(text)}</w:t></w:r>'
    return f"<w:p>{ppr}{runs}</w:p>"


def bullet(text: str, bold_prefix: str | None = None) -> str:
    ppr = '<w:pPr><w:ind w:left="420" w:hanging="220"/><w:spacing w:after="75"/></w:pPr>'
    runs = '<w:r><w:t xml:space="preserve">•  </w:t></w:r>'
    if bold_prefix:
        runs += f'<w:r><w:rPr><w:b/></w:rPr><w:t xml:space="preserve">{escape(bold_prefix)}</w:t></w:r>'
    runs += f'<w:r><w:t xml:space="preserve">{escape(text)}</w:t></w:r>'
    return f"<w:p>{ppr}{runs}</w:p>"


def code_block(lines: list[str]) -> str:
    runs = []
    for idx, line in enumerate(lines):
        if idx > 0:
            runs.append("<w:br/>")
        runs.append(f'<w:t xml:space="preserve">{escape(line)}</w:t>')
    return (
        '<w:p><w:pPr><w:pStyle w:val="CodeBlock"/></w:pPr>'
        f'<w:r>{"".join(runs)}</w:r></w:p>'
    )


def table(headers: list[str], rows: list[list[str]], col_widths: list[int]) -> str:
    grid = "".join(f'<w:gridCol w:w="{w}"/>' for w in col_widths)
    tbl_pr = (
        "<w:tblPr>"
        '<w:tblW w:w="9360" w:type="dxa"/>'
        "<w:tblBorders>"
        '<w:top w:val="single" w:sz="4" w:space="0" w:color="CBD5E1"/>'
        '<w:bottom w:val="single" w:sz="4" w:space="0" w:color="CBD5E1"/>'
        '<w:left w:val="single" w:sz="4" w:space="0" w:color="CBD5E1"/>'
        '<w:right w:val="single" w:sz="4" w:space="0" w:color="CBD5E1"/>'
        '<w:insideH w:val="single" w:sz="4" w:space="0" w:color="E2E8F0"/>'
        '<w:insideV w:val="single" w:sz="4" w:space="0" w:color="E2E8F0"/>'
        "</w:tblBorders>"
        "</w:tblPr>"
    )

    def make_row(cells: list[str], is_header: bool = False) -> str:
        tcs = []
        for idx, val in enumerate(cells):
            fill = "1E3A8A" if is_header else "FFFFFF"
            color = "FFFFFF" if is_header else "1F2937"
            bold = "<w:b/>" if is_header else ""
            sz = "19" if is_header else "18"
            tcs.append(
                f'<w:tc><w:tcPr><w:tcW w:w="{col_widths[idx]}" w:type="dxa"/>'
                f'<w:shd w:val="clear" w:color="auto" w:fill="{fill}"/>'
                '<w:tcMar><w:top w:w="85" w:type="dxa"/><w:bottom w:w="85" w:type="dxa"/>'
                '<w:left w:w="110" w:type="dxa"/><w:right w:w="110" w:type="dxa"/></w:tcMar>'
                "</w:tcPr>"
                f'<w:p><w:pPr><w:spacing w:after="0"/></w:pPr>'
                f'<w:r><w:rPr>{bold}<w:sz w:val="{sz}"/><w:color w:val="{color}"/></w:rPr>'
                f'<w:t xml:space="preserve">{escape(val)}</w:t></w:r></w:p></w:tc>'
            )
        return f"<w:tr>{''.join(tcs)}</w:tr>"

    body_rows = [make_row(headers, True)] + [make_row(r, False) for r in rows]
    return f"<w:tbl>{tbl_pr}<w:tblGrid>{grid}</w:tblGrid>{''.join(body_rows)}</w:tbl>"


def build_document():
    col = json.loads(COLLECTION_PATH.read_text(encoding="utf-8"))
    bodies = {}
    for idx, item in enumerate(col["item"], start=1):
        raw = item.get("request", {}).get("body", {}).get("raw")
        if raw:
            bodies[idx] = raw.splitlines()

    parts = [
        p("EduLITE Interactive Postman ETL — Step-by-Step Guide", "Title"),
        p("100% Local-Safe Testing (Zero Writes to MongoDB Atlas) | Editable JSON Input Demo", "Subtitle"),
        p(
            "This guide walks you through everything to click, input, and explain in Postman for your ETL demonstration. "
            "Every test sends real JSON input from Postman's Body to POST http://127.0.0.1:8000/etl/run, runs the real EduLITE ETL pipeline locally, "
            "returns instant SUCCESS or FAILED status with stage-by-stage details, and NEVER modifies your MongoDB Atlas database.",
            "Callout",
        ),

        p("1. Quick Setup (Before Presenting)", "Heading1"),
        p("Step 1 — Make Sure the Local ETL Server Is Running", "Heading2"),
        p("Open PowerShell and run the following commands (keep the window open during your presentation):"),
        code_block([
            'cd "c:\\Users\\Marriel\\OneDrive\\Documents\\kila andrae\\Data_Pipeline\\pipeline"',
            ".\\.venv\\Scripts\\python.exe api_server.py",
        ]),
        p("Wait until you see: EduLITE Interactive Local-Safe ETL API running at http://127.0.0.1:8000"),

        p("Step 2 — Import the Postman Collection", "Heading2"),
        bullet("Open Postman and click Import (top-left).", "1. "),
        bullet("Choose: Data_Pipeline\\pipeline\\EduLITE_ETL_Postman_Collection.json", "2. "),
        bullet("If Postman asks to replace an older version, click Replace so you get the latest editable JSON bodies.", "3. "),
        bullet("Open the folder: EduLITE Interactive Postman ETL (100% Local-Safe).", "4. "),

        p("2. Overview of All 7 Postman Requests", "Heading1"),
        table(
            ["#", "Method", "URL", "Body Input?", "Expected Response"],
            [
                ["1", "DELETE", "http://127.0.0.1:8000/storage/reset", "No", "200 OK (Clears local CSV + SQLite)"],
                ["2", "POST", "http://127.0.0.1:8000/etl/run", "Yes (Dataset 1 Valid JSON)", "200 OK | status: SUCCESS"],
                ["3", "POST", "http://127.0.0.1:8000/etl/run", "Yes (Dataset 1 Invalid JSON)", "422 Unprocessable | status: FAILED"],
                ["4", "POST", "http://127.0.0.1:8000/etl/run", "Yes (Dataset 2 Valid JSON)", "200 OK | status: SUCCESS"],
                ["5", "POST", "http://127.0.0.1:8000/etl/run", "Yes (Dataset 2 Invalid JSON)", "422 Unprocessable | status: FAILED"],
                ["6", "GET", "http://127.0.0.1:8000/storage/summary", "No", "200 OK (Shows local CSV & SQLite rows)"],
                ["7", "GET", "http://127.0.0.1:8000/mongo/databases", "No", "200 OK (Bonus: Read-only Atlas check)"],
            ],
            [450, 850, 3150, 2250, 2660],
        ),

        p("3. Step-by-Step Presentation Walkthrough", "Heading1"),

        p("Step 1 — Clear Local Storage (Request #1)", "Heading2"),
        bullet("Click Request #1 (DELETE http://127.0.0.1:8000/storage/reset) and press Send.", "What to do: "),
        bullet("Shows HTTP 200 OK and confirms your local SQLite warehouse and CSV folder are empty before starting.", "What to say: "),

        p("Step 2 — Dataset 1 (Grade 4 Sampaguita) — SUCCESSFUL ETL (Request #2)", "Heading2"),
        bullet("Click Request #2 (POST http://127.0.0.1:8000/etl/run).", "What to do: "),
        bullet("In Postman, select Body -> raw -> JSON and paste the exact JSON below (already pre-filled if you imported the collection):", "Body Input (Copy & Paste): "),
        code_block(bodies[2]),
        bullet("Click Send.", "Run it: "),
        bullet("Point to HTTP 200 OK, status: SUCCESS, mongodb_atlas_modified: false, and stage_status showing all 8 stages passed (extract -> handover -> profiling -> cleaning -> transformation -> validation -> APPROVED -> LOADED).", "What to highlight: "),
        bullet("Scroll to transformed_results.student_subject_summary to show the computed Term 1, Term 2, Term 3, and Average Initial Grades, plus storage paths.", "Show transformed data: "),

        p("Step 3 — Dataset 1 (Grade 4 Sampaguita) — FAILED ETL (Request #3)", "Heading2"),
        bullet("Click Request #3 (POST http://127.0.0.1:8000/etl/run) and open Body -> raw -> JSON.", "What to do: "),
        bullet("Point out the bad data in the JSON input below: student name is null and score is -5:", "Body Input (Copy & Paste): "),
        code_block(bodies[3]),
        bullet("Click Send.", "Run it: "),
        bullet("Point to HTTP 422 Unprocessable Entity, status: FAILED, stage_status (1_extract: FAILED, 2_handover: BLOCKED, 4_cleaning: REJECTED, 7_acceptance: REJECTED, 8_load_storage: BLOCKED), and the errors array listing every exact rule violation.", "What to highlight: "),

        p("Step 4 — Dataset 2 (Grade 6 Rizal) — SUCCESSFUL ETL (Request #4)", "Heading2"),
        bullet("Click Request #4 (POST http://127.0.0.1:8000/etl/run), open Body -> raw -> JSON (notice student name has extra spaces: '  Sofia Mendoza  '), and paste:", "Body Input (Copy & Paste): "),
        code_block(bodies[4]),
        bullet("Click Send. Show HTTP 200 OK, status: SUCCESS, and point out that data_cleaning.py automatically trimmed the whitespace via Rule S-01 so transformed_results shows 'Sofia Mendoza' cleanly!", "What to highlight: "),

        p("Step 5 — Dataset 2 (Grade 6 Rizal) — FAILED ETL (Request #5)", "Heading2"),
        bullet("Click Request #5 (POST http://127.0.0.1:8000/etl/run), open Body -> raw -> JSON (grade is 'Six' instead of integer, totalItems is null, subjectIds points to unknown 'sub-unknown-999'), and paste:", "Body Input (Copy & Paste): "),
        code_block(bodies[5]),
        bullet("Click Send. Show HTTP 422 Unprocessable Entity, status: FAILED, and errors showing C-01 (missing totalItems), C-03 (grade must be integer), and Load BLOCKED.", "What to highlight: "),

        p("Step 6 — Verify Stored Local Outputs (Request #6)", "Heading2"),
        bullet("Click Request #6 (GET http://127.0.0.1:8000/storage/summary) and press Send.", "What to do: "),
        bullet("Point to sqlite_warehouse (6 rows in term_grade_results, 2 rows in student_subject_results) and csv_files (4 saved CSV files). Emphasize that ONLY the 2 approved runs were saved — the 2 failed runs were blocked!", "What to highlight: "),
        bullet("Optionally open Data_Pipeline\\pipeline\\data\\storage\\csv\\ in File Explorer to show the actual CSV files on disk.", "Bonus proof: "),

        p("Step 7 (Bonus) — Show Read-Only MongoDB Atlas Connection (Request #7)", "Heading2"),
        bullet("Click Request #7 (GET http://127.0.0.1:8000/mongo/databases) and press Send.", "What to do: "),
        bullet("Shows atlas_ping: true and access_mode: READ_ONLY, proving the pipeline connects to your real MongoDB Atlas cluster while keeping all testing 100% local and safe.", "What to highlight: "),

        p("4. Live-Edit Trick (To Impress Your Professor!)", "Heading1"),
        p("If your professor asks 'Is this really processing my input dynamically?', do this live on Request #2:"),
        bullet("In Request #2's Body tab, click Send -> shows HTTP 200 OK and status: SUCCESS.", "1. "),
        bullet("Right in front of your professor, change ONE value in the Body JSON:", "2. "),
        code_block([
            'Option A: Change "name": "Juan Dela Cruz"  -->  "name": null',
            'Option B: Change "grade": 4                -->  "grade": "Four"',
            'Option C: Change "score": 18               -->  "score": -10',
            'Option D: Change "totalItems": 20          -->  "totalItems": 0',
        ]),
        bullet("Click Send again -> it instantly flips to HTTP 422 Unprocessable Entity with status: FAILED and lists the exact error rule that caught your edit!", "3. "),
        bullet("Change it back, click Send -> instantly returns to HTTP 200 OK / status: SUCCESS!", "4. "),

        p("5. Where Your Local Files Are Saved", "Heading1"),
        bullet("Data_Pipeline\\pipeline\\data\\storage\\csv\\ (exported CSV files for each approved run)", "CSV Files: "),
        bullet("Data_Pipeline\\pipeline\\data\\storage\\edulite_warehouse.db (SQLite warehouse loaded via SQLAlchemy)", "SQLite Database: "),
        bullet("Data_Pipeline\\pipeline\\data\\logs\\ (extraction, cleaning, rejected_records, transformation, validation, acceptance logs)", "Pipeline Logs: "),
    ]

    document_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">'
        f"<w:body>{''.join(parts)}"
        '<w:sectPr><w:pgSz w:w="12240" w:h="15840"/>'
        '<w:pgMar w:top="1080" w:right="1080" w:bottom="1080" w:left="1080"/></w:sectPr>'
        "</w:body></w:document>"
    )

    target_path = OUT_PATH
    try:
        with zipfile.ZipFile(target_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("[Content_Types].xml", CONTENT_TYPES)
            zf.writestr("_rels/.rels", RELS)
            zf.writestr("word/_rels/document.xml.rels", WORD_RELS)
            zf.writestr("word/styles.xml", STYLES)
            zf.writestr("word/document.xml", document_xml)
    except PermissionError:
        target_path = FALLBACK_OUT_PATH
        with zipfile.ZipFile(target_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("[Content_Types].xml", CONTENT_TYPES)
            zf.writestr("_rels/.rels", RELS)
            zf.writestr("word/_rels/document.xml.rels", WORD_RELS)
            zf.writestr("word/styles.xml", STYLES)
            zf.writestr("word/document.xml", document_xml)

    with zipfile.ZipFile(target_path, "r") as zf:
        assert zf.testzip() is None
        print(f"Created valid DOCX: {target_path} ({target_path.stat().st_size} bytes)")


if __name__ == "__main__":
    build_document()

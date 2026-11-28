import zipfile
from pathlib import Path
from xml.sax.saxutils import escape

OUT_PATH = Path(__file__).resolve().parent / "EduLITE_Postman_Demo_Guide_Dynamic.docx"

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
        <w:spacing w:after="120" w:line="276" w:lineRule="auto"/>
      </w:pPr>
    </w:pPrDefault>
  </w:docDefaults>
  <w:style w:type="paragraph" w:styleId="Title">
    <w:name w:val="Title"/>
    <w:pPr><w:spacing w:before="0" w:after="80"/></w:pPr>
    <w:rPr><w:b/><w:sz w:val="44"/><w:color w:val="0F172A"/></w:rPr>
  </w:style>
  <w:style w:type="paragraph" w:styleId="Subtitle">
    <w:name w:val="Subtitle"/>
    <w:pPr><w:spacing w:before="0" w:after="200"/></w:pPr>
    <w:rPr><w:sz w:val="22"/><w:color w:val="475569"/></w:rPr>
  </w:style>
  <w:style w:type="paragraph" w:styleId="Heading1">
    <w:name w:val="Heading 1"/>
    <w:pPr>
      <w:spacing w:before="260" w:after="100"/>
      <w:pBdr><w:bottom w:val="single" w:sz="6" w:space="4" w:color="2563EB"/></w:pBdr>
    </w:pPr>
    <w:rPr><w:b/><w:sz w:val="30"/><w:color w:val="1E3A8A"/></w:rPr>
  </w:style>
  <w:style w:type="paragraph" w:styleId="Heading2">
    <w:name w:val="Heading 2"/>
    <w:pPr><w:spacing w:before="200" w:after="80"/></w:pPr>
    <w:rPr><w:b/><w:sz w:val="25"/><w:color w:val="0F172A"/></w:rPr>
  </w:style>
  <w:style w:type="paragraph" w:styleId="CodeBlock">
    <w:name w:val="Code Block"/>
    <w:pPr>
      <w:shd w:val="clear" w:color="auto" w:fill="F1F5F9"/>
      <w:ind w:left="200" w:right="200"/>
      <w:spacing w:before="60" w:after="100" w:line="240" w:lineRule="auto"/>
      <w:pBdr>
        <w:left w:val="single" w:sz="12" w:space="8" w:color="2563EB"/>
      </w:pBdr>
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
      <w:pBdr>
        <w:left w:val="single" w:sz="18" w:space="10" w:color="1D4ED8"/>
      </w:pBdr>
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
    ppr = '<w:pPr><w:ind w:left="420" w:hanging="220"/><w:spacing w:after="80"/></w:pPr>'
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
                '<w:tcMar><w:top w:w="90" w:type="dxa"/><w:bottom w:w="90" w:type="dxa"/>'
                '<w:left w:w="120" w:type="dxa"/><w:right w:w="120" w:type="dxa"/></w:tcMar>'
                "</w:tcPr>"
                f'<w:p><w:pPr><w:spacing w:after="0"/></w:pPr>'
                f'<w:r><w:rPr>{bold}<w:sz w:val="{sz}"/><w:color w:val="{color}"/></w:rPr>'
                f'<w:t xml:space="preserve">{escape(val)}</w:t></w:r></w:p></w:tc>'
            )
        return f"<w:tr>{''.join(tcs)}</w:tr>"

    body_rows = [make_row(headers, True)] + [make_row(r, False) for r in rows]
    return f"<w:tbl>{tbl_pr}<w:tblGrid>{grid}</w:tblGrid>{''.join(body_rows)}</w:tbl>"


def build_document():
    parts = [
        p("EduLITE ETL Pipeline — Postman Demonstration Guide", "Title"),
        p("Live MongoDB Atlas Testing Environment | Step-by-Step Instructions for Professor Presentation", "Subtitle"),
        p(
            "This guide explains exactly what to put into Postman, what to click, and what to show your professor to demonstrate all four ETL requirements using your live MongoDB Atlas cluster (with production `edulite` kept read-only and safe).",
            "Callout",
        ),
        p("1. Before You Start (2-Minute Setup)", "Heading1"),
        p("Step A: Start the Local ETL API Server", "Heading2"),
        p("Open PowerShell and run the following commands (keep this window open during your presentation):"),
        code_block([
            'cd "c:\\Users\\Marriel\\OneDrive\\Documents\\kila andrae\\Data_Pipeline\\pipeline"',
            ".\\.venv\\Scripts\\python.exe api_server.py",
        ]),
        p("You should see: EduLITE Live MongoDB Atlas ETL API running at http://127.0.0.1:8000"),
        p("Step B: Import the Ready-Made Postman Collection (Recommended)", "Heading2"),
        bullet("Open Postman and click the Import button (top-left).", "1. "),
        bullet("Select the file: Data_Pipeline\\pipeline\\EduLITE_ETL_Postman_Collection.json", "2. "),
        bullet("All 7 requests and their automated green PASS Test Scripts are already pre-filled for you!", "3. "),
        p("If you prefer to create each request manually in Postman, use the exact settings in Sections 2 and 3 below."),

        p("2. Quick-Reference Table of Postman Requests (Zero Hardcoding)", "Heading1"),
        table(
            ["#", "Method", "URL (Paste into Postman)", "Expected Status", "Requirement Shown"],
            [
                ["1", "GET", "http://127.0.0.1:8000/mongo/databases", "200 OK", "Dynamic Atlas Discovery"],
                ["2", "DELETE", "http://127.0.0.1:8000/storage/reset", "200 OK", "Clean Warehouse Before Demo"],
                ["3", "POST", "http://127.0.0.1:8000/etl/mongo/run/edulite_test_ds1_valid", "200 OK", "Dataset 1 — Successful ETL"],
                ["4", "POST", "http://127.0.0.1:8000/etl/mongo/run/edulite_test_ds1_failed", "422 Unprocessable", "Dataset 1 — Failed ETL (Natural Errors)"],
                ["5", "POST", "http://127.0.0.1:8000/etl/mongo/run/edulite_test_ds2_valid", "200 OK", "Dataset 2 — Successful ETL"],
                ["6", "POST", "http://127.0.0.1:8000/etl/mongo/run/edulite_test_ds2_failed", "422 Unprocessable", "Dataset 2 — Failed ETL (Natural Errors)"],
                ["7", "GET", "http://127.0.0.1:8000/storage/summary", "200 OK", "Data Storage (CSV + SQLite DB)"],
                ["8", "POST", "http://127.0.0.1:8000/mongo/databases/edulite_live_prof_test/upload", "200 OK", "Bonus: Live Upload to Atlas"],
                ["9", "POST", "http://127.0.0.1:8000/etl/mongo/run/edulite", "200 OK", "Bonus: Live Production (Read-Only)"],
            ],
            [450, 850, 4260, 1500, 2300],
        ),

        p("3. Detailed Step-by-Step Guide (What to Put & What to Explain)", "Heading1"),

        # Request 1
        p("Request 1: Verify Live MongoDB Atlas Connection & Datasets", "Heading2"),
        bullet("GET", "Method: "),
        bullet("http://127.0.0.1:8000/mongo/databases", "URL: "),
        bullet("None (leave Headers and Body empty)", "Headers / Body: "),
        p("Postman Test Script (Scripts -> Post-response tab):", bold_prefix=""),
        code_block([
            "pm.test('HTTP 200 OK', () => pm.response.to.have.status(200));",
            "pm.test('MongoDB Atlas ping succeeded', () => {",
            "    const res = pm.response.json();",
            "    pm.expect(res.atlas_ping).to.eql(true);",
            "});",
        ]),
        bullet("Show atlas_ping: true to prove the API is connected live to MongoDB Atlas.", "What to show professor: "),
        bullet("Point to the 4 isolated test databases (2 datasets x valid/failed) plus your untouched production edulite database (12,086 assessmentScores).", "What to explain: "),

        # Request 2
        p("Request 2: Dataset 1 (Grade 4 Sampaguita) — SUCCESSFUL ETL", "Heading2"),
        bullet("POST", "Method: "),
        bullet("http://127.0.0.1:8000/etl/mongo/run/edulite_test_ds1_valid", "URL: "),
        bullet("None (pulls live from MongoDB Atlas database edulite_test_ds1_valid)", "Headers / Body: "),
        code_block([
            "pm.test('HTTP 200 OK', () => pm.response.to.have.status(200));",
            "pm.test('Extracted from live Atlas & APPROVED', () => {",
            "    const res = pm.response.json();",
            "    pm.expect(res.overall_status).to.eql('SUCCESS');",
            "    pm.expect(res.acceptance_decision).to.eql('APPROVED');",
            "    pm.expect(res.load_summary.term_rows_loaded).to.eql(18);",
            "});",
        ]),
        bullet("Highlight HTTP 200 OK, overall_status: SUCCESS, acceptance_decision: APPROVED, and pipeline_action: PROCEED_TO_LOAD.", "What to show professor: "),
        bullet("Scroll to load_summary.subject_rows and load_summary.term_rows to display the transformed grades (Written Work 20%, Performance Task 50%, Summative Test 30% across Terms 1-3 for Mathematics 4 & Science 4).", "What to explain: "),

        # Request 3
        p("Request 3: Dataset 1 (Grade 4 Sampaguita) — FAILED ETL", "Heading2"),
        bullet("POST", "Method: "),
        bullet("http://127.0.0.1:8000/etl/mongo/run/edulite_test_ds1_failed", "URL: "),
        bullet("None (pulls live from MongoDB Atlas database edulite_test_ds1_failed)", "Headers / Body: "),
        code_block([
            "pm.test('HTTP 422 Unprocessable Entity', () => pm.response.to.have.status(422));",
            "pm.test('Rejected, Quarantined & Load Blocked', () => {",
            "    const res = pm.response.json();",
            "    pm.expect(res.overall_status).to.eql('FAILED');",
            "    pm.expect(res.acceptance_decision).to.eql('REJECTED');",
            "    pm.expect(res.pipeline_action).to.eql('STOP_AND_QUARANTINE');",
            "});",
        ]),
        bullet("Point to the HTTP 422 status badge, acceptance_decision: REJECTED, and pipeline_action: STOP_AND_QUARANTINE.", "What to show professor: "),
        bullet("Show cleaning_rejected_sample (C-01 missing name, C-04 negative score, C-05 broken sectionId/studentId), quarantine_sample (TR-005 teacher ownerId mismatch), and steps.8_load_storage (RuntimeError: Load blocked).", "What to explain: "),

        # Request 4
        p("Request 4: Dataset 2 (Grade 6 Rizal) — SUCCESSFUL ETL", "Heading2"),
        bullet("POST", "Method: "),
        bullet("http://127.0.0.1:8000/etl/mongo/run/edulite_test_ds2_valid", "URL: "),
        bullet("None (pulls live from MongoDB Atlas database edulite_test_ds2_valid)", "Headers / Body: "),
        code_block([
            "pm.test('HTTP 200 OK', () => pm.response.to.have.status(200));",
            "pm.test('Dataset 2 APPROVED & appended to Warehouse', () => {",
            "    const res = pm.response.json();",
            "    pm.expect(res.acceptance_decision).to.eql('APPROVED');",
            "    pm.expect(res.load_summary.total_term_in_db).to.eql(36);",
            "});",
        ]),
        bullet("Point to steps.3_data_profiling (1 whitespace issue found in '  Sofia Mendoza  ') and show how data_cleaning.py automatically fixed it via Rule S-01.", "What to show professor: "),
        bullet("Show the transformed English 6 & Filipino 6 grades and note that total_term_in_db increased from 18 to 36.", "What to explain: "),

        # Request 5
        p("Request 5: Dataset 2 (Grade 6 Rizal) — FAILED ETL", "Heading2"),
        bullet("POST", "Method: "),
        bullet("http://127.0.0.1:8000/etl/mongo/run/edulite_test_ds2_failed", "URL: "),
        bullet("None (pulls live from MongoDB Atlas database edulite_test_ds2_failed)", "Headers / Body: "),
        code_block([
            "pm.test('HTTP 422 Unprocessable Entity', () => pm.response.to.have.status(422));",
            "pm.test('Critical Validation Failure & REJECTED', () => {",
            "    const res = pm.response.json();",
            "    pm.expect(res.acceptance_decision).to.eql('REJECTED');",
            "    pm.expect(res.validation_summary.overall_status).to.eql('FAILED');",
            "});",
        ]),
        bullet("Show that Dataset 2 demonstrates different errors than Dataset 1: C-01 missing totalItems, C-03 non-integer grade ('Six'), TR-002 unknown subjectId, and 4 Critical Validation Failures (invalid term=99, percentage=145.5%).", "What to show professor: "),

        # Request 6
        p("Request 6: Inspect Stored Outputs (CSV Files & SQLite Warehouse)", "Heading2"),
        bullet("GET", "Method: "),
        bullet("http://127.0.0.1:8000/storage/summary", "URL: "),
        bullet("None", "Headers / Body: "),
        code_block([
            "pm.test('HTTP 200 OK', () => pm.response.to.have.status(200));",
            "pm.test('SQLite DB & CSV files contain approved datasets', () => {",
            "    const res = pm.response.json();",
            "    pm.expect(res.sqlite_warehouse.term_grade_results_count).to.eql(36);",
            "    pm.expect(res.sqlite_warehouse.student_subject_results_count).to.eql(12);",
            "});",
        ]),
        bullet("Show sqlite_warehouse (36 rows in term_grade_results and 12 rows in student_subject_results queried from edulite_warehouse.db) and csv_files (all exported CSV files in data/storage/csv/).", "What to show professor: "),
        bullet("Emphasize that ONLY approved datasets were loaded — failed datasets were blocked and quarantined.", "What to explain: "),

        # Request 7
        p("Request 7 (Bonus): Live Read-Only Run Against Production `edulite`", "Heading2"),
        bullet("POST", "Method: "),
        bullet("http://127.0.0.1:8000/etl/mongo/run/edulite", "URL: "),
        bullet("None (read-only — never modifies your production Atlas database)", "Headers / Body: "),
        bullet("Demonstrates live extraction directly from your actual EduLITE production database (12,000+ assessment scores).", "What to explain: "),

        # Live custom test
        p("4. Bonus: Live Upload of Any Custom Dataset to MongoDB Atlas", "Heading1"),
        p("If your professor wants to send custom JSON directly from Postman into MongoDB Atlas and run the real ETL on it:"),
        bullet("POST", "Method: "),
        bullet("http://127.0.0.1:8000/mongo/databases/edulite_live_prof_test/upload", "URL: "),
        bullet("Body -> raw -> JSON (all 5 EduLITE collections):", "Body: "),
        code_block([
            "{",
            '  "sections": [{"_id": "sec1", "name": "Live Test Section"}],',
            '  "subjects": [{"_id": "sub1", "name": "Math Test", "ownerId": "t1"}],',
            '  "students": [{"_id": "stu1", "name": null, "grade": "bad", "sectionId": "sec1", "subjectIds": ["sub1"], "ownerId": "t1"}],',
            '  "assessments": [{"_id": "a1", "name": "Quiz 1", "subjectId": "sub1", "totalItems": 20, "category": "written_work", "term": 1, "ownerId": "t1"}],',
            '  "assessmentScores": [{"_id": "sc1", "studentId": "stu1", "assessmentId": "a1", "score": -10, "ownerId": "t1"}]',
            "}",
        ]),
        p("Then run POST http://127.0.0.1:8000/etl/mongo/run/edulite_live_prof_test — the ETL extracts those exact documents from MongoDB Atlas and catches every error naturally (HTTP 422)!"),

        p("5. Pro Tips for a Smooth Presentation", "Heading1"),
        bullet("Click the '...' icon next to the imported Postman Collection and choose 'Run collection' to run all requests in sequence and show a full green summary screen.", "One-Click Demo: "),
        bullet("Run DELETE http://127.0.0.1:8000/storage/reset before presenting to start with a clean SQLite warehouse and CSV folder.", "Clean Slate: "),
        bullet("Zero hardcoding: you can substitute ANY database name from GET /mongo/databases into POST /etl/mongo/run/{database_name} (including edulite_demo_success or edulite_demo_failed).", "100% Dynamic: "),
    ]

    document_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">'
        f"<w:body>{''.join(parts)}"
        '<w:sectPr><w:pgSz w:w="12240" w:h="15840"/>'
        '<w:pgMar w:top="1080" w:right="1080" w:bottom="1080" w:left="1080"/></w:sectPr>'
        "</w:body></w:document>"
    )

    with zipfile.ZipFile(OUT_PATH, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("[Content_Types].xml", CONTENT_TYPES)
        zf.writestr("_rels/.rels", RELS)
        zf.writestr("word/_rels/document.xml.rels", WORD_RELS)
        zf.writestr("word/styles.xml", STYLES)
        zf.writestr("word/document.xml", document_xml)

    # Verify archive integrity
    with zipfile.ZipFile(OUT_PATH, "r") as zf:
        assert zf.testzip() is None
        print(f"Created valid DOCX: {OUT_PATH} ({OUT_PATH.stat().st_size} bytes)")


if __name__ == "__main__":
    build_document()

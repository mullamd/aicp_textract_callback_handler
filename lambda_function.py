 import boto3
import json
import os
import re
import random
from datetime import datetime

s3 = boto3.client("s3")
textract = boto3.client("textract")
region = os.environ.get("AWS_REGION", "us-east-1")

def get_previous_claims_count(policy_number):
    # Simulate previous claims (replace with real lookup if needed)
    return random.randint(0, 5)

def extract_value(lines, keyword):
    for i, line in enumerate(lines):
        if keyword.lower() in line.lower():
            parts = line.split(":", 1)
            if len(parts) > 1 and parts[1].strip():
                return parts[1].strip()
            elif i + 1 < len(lines):
                return lines[i + 1].strip()
    return "N/A"

def lambda_handler(event, context):
    print("📩 SNS Event Received:", json.dumps(event))

    # Step 1: Extract Job ID from SNS
    try:
        message = json.loads(event["Records"][0]["Sns"]["Message"])
        job_id = message["JobId"]
        print("📎 Extracted Job ID:", job_id)
    except Exception as e:
        print("❌ Failed to parse SNS message:", str(e))
        return

    # Step 2: Poll Textract result
    try:
        result = textract.get_document_text_detection(JobId=job_id)
        blocks = result.get("Blocks", [])
        lines = [b["Text"] for b in blocks if b["BlockType"] == "LINE"]
        print(f"📄 Extracted {len(lines)} text lines")
    except Exception as e:
        print("❌ Failed to get Textract result:", str(e))
        return

    # Step 3: Extract values from text
    claim_id = extract_value(lines, "Claim ID:")
    if claim_id in ("", "N/A"):
        print("⚠️ Skipping: Missing Claim ID")
        return

    # Multi-line capture for damage & docs
    desc_lines, docs_lines = [], []
    capture_desc = capture_docs = False
    for line in lines:
        if "Description of Damage:" in line:
            capture_desc = True
            continue
        if "Estimated Damage Cost:" in line:
            capture_desc = False
        if capture_desc and line.startswith("-"):
            desc_lines.append(line)

        if "Supporting Documents:" in line:
            capture_docs = True
            continue
        if "Additional Notes:" in line:
            capture_docs = False
        if capture_docs and line.startswith("-"):
            docs_lines.append(line)

    clean_data = {
        "claim_id": claim_id,
        "policy_number": extract_value(lines, "Policy Number:"),
        "claimant_name": extract_value(lines, "Claimant Name:"),
        "date_of_loss": extract_value(lines, "Date of Loss:"),
        "policy_start_date": extract_value(lines, "Policy Start Date:"),
        "type_of_claim": extract_value(lines, "Type of Claim:"),
        "accident_location": extract_value(lines, "Accident Location:"),
        "vehicle_details": extract_value(lines, "Vehicle Details:"),
        "estimated_damage_cost": extract_value(lines, "Estimated Damage Cost:"),
        "claim_amount_requested": extract_value(lines, "Claim Amount Requested:"),
        "additional_notes": extract_value(lines, "Additional Notes:"),
        "description_of_damage": " ".join(desc_lines) or "N/A",
        "supporting_documents": " ".join(docs_lines) or "N/A"
    }

    # Step 4: Parse vehicle details
    v = clean_data["vehicle_details"]
    clean_data["vehicle_year"] = re.search(r"\b(19|20)\d{2}\b", v).group(0) if re.search(r"\b(19|20)\d{2}\b", v) else "N/A"
    clean_data["vehicle_make"] = re.search(r"\b\d{4}\s+(\w+)", v).group(1) if re.search(r"\b\d{4}\s+(\w+)", v) else "N/A"
    clean_data["vehicle_model"] = re.search(r"\b\d{4}\s+\w+\s+([A-Za-z0-9\-]+)", v).group(1) if re.search(r"\b\d{4}\s+\w+\s+([A-Za-z0-9\-]+)", v) else "N/A"
    clean_data["license_plate"] = re.search(r"License Plate\s+([A-Z0-9\-]+)", v).group(1) if re.search(r"License Plate\s+([A-Z0-9\-]+)", v) else "N/A"

    # Step 5: Add enrichment
    clean_data["previous_claims_count"] = get_previous_claims_count(clean_data["policy_number"])
    clean_data["processed_by"] = "lambda-cleaner"
    clean_data["processed_at"] = datetime.now().isoformat()

    # Step 6: Upload to S3
    output_key = f"processed/claims-extracted-data/clean-claim-{claim_id}.json"
    try:
        s3.put_object(
            Bucket="aicp-claims-data",
            Key=output_key,
            Body=json.dumps(clean_data),
            ContentType="application/json"
        )
        print(f"✅ Cleaned claim saved to s3://aicp-claims-data/{output_key}")
    except Exception as e:
        print("❌ Failed to upload cleaned claim:", str(e))


import json
import asyncio
import re
import os
import io
import time
import random
import zipfile
from curl_cffi.requests import AsyncSession
from pypdf import PdfReader

# Configuration
INPUT_FILE = "c:\\Users\\jdutra\\Desktop\\projeto emissoes\\detalhes_ofertas.json"
OUTPUT_FILE = "c:\\Users\\jdutra\\Desktop\\projeto emissoes\\detalhes_ofertas.json" # Overwrite same file
BASE_URL = "https://web.cvm.gov.br/sre-publico-cvm/rest/download"

# Concurrency & Safety
CONCURRENT_DOWNLOADS = 5
REQUEST_DELAY = (0.5, 1.5)

# Regex for Brazilian ISIN
ISIN_PATTERN = r"BR[A-Z0-9]{10}"

async def download_file(session, uuid):
    url = f"{BASE_URL}/{uuid}"
    try:
        await asyncio.sleep(random.uniform(*REQUEST_DELAY))
        response = await session.get(url, timeout=30)
        if response.status_code == 200:
            return response.content
        else:
            print(f"  ❌ Error downloading {uuid}: Status {response.status_code}")
            return None
    except Exception as e:
        print(f"  ❌ Exception downloading {uuid}: {e}")
        return None

def extract_text_from_pdf(pdf_bytes):
    try:
        if not pdf_bytes: return ""
        
        with io.BytesIO(pdf_bytes) as f:
            reader = PdfReader(f)
            text = ""
            for page in reader.pages:
                extracted = page.extract_text()
                if extracted:
                    text += extracted + "\n"
            return text
    except Exception as e:
        # Don't print stack trace for simple PDF errors, just warning
        # print(f"  ⚠️ Error parsing PDF: {e}")
        return ""

def extract_text_from_content(content):
    """
    Tries to extract text handling both PDF and ZIP formats.
    """
    if not content: return ""

    # Check for ZIP signature (PK..)
    if content.startswith(b'PK\x03\x04'):
        try:
            text_agg = ""
            with io.BytesIO(content) as f:
                with zipfile.ZipFile(f, 'r') as z:
                    for filename in z.namelist():
                        if filename.lower().endswith('.pdf'):
                            with z.open(filename) as pdf_file:
                                pdf_data = pdf_file.read()
                                text_agg += extract_text_from_pdf(pdf_data) + "\n"
            return text_agg
        except Exception as e:
            print(f"  ⚠️ Error parsing ZIP: {e}")
            return ""
    else:
        # Assume regular PDF
        return extract_text_from_pdf(content)

async def process_record(sem, session, record, counter, total):
    async with sem:
        try:
            # Wrap processing in a timeout to prevent locking
            return await asyncio.wait_for(_process_record_body(session, record, counter, total), timeout=60)
        except asyncio.TimeoutError:
            print(f"  ⚠️ ID {record.get('id')}: TIMEOUT - Skipping (took >60s)")
            record['isin_checked'] = True
            return True # Save progress
        except Exception as e:
            print(f"  ❌ ID {record.get('id')}: Unexpected error: {e}")
            return False

async def _process_record_body(session, record, counter, total):
    # We process everything that is passed here (filtering is done in main)
    # Initialize with existing ISINs to preserve them
    existing_isins = record.get('isins', [])
    if not isinstance(existing_isins, list): existing_isins = []
    found_isins = set(existing_isins)
        
    docs = record.get('data', {}).get('documentosPublicados', [])
    if not isinstance(docs, list) or not docs:
        # Mark as checked anyway since there are no docs to check
        record['isin_checked'] = True
        return True

    # Sort docs by priority
    # 1. Anúncio de Início
    # 2. Prospecto Definitivo
    # 3. Lâmina
    # 4. Others
    def get_priority(doc):
        if not isinstance(doc, dict): return 100
        name = doc.get('nome', '').lower()
        if "início" in name and "distribuição" in name: return 1
        if "prospecto" in name and "definitivo" in name: return 2
        if "lâmina" in name: return 3
        if "encerramento" in name: return 4
        return 10

    sorted_docs = sorted(docs, key=get_priority)

    current = counter['val']
    counter['val'] += 1
    print(f"[{current}/{total}] Processing ID {record.get('id')} ({len(sorted_docs)} docs)...", end='\r')


    
    # Iterate through docs until we find something
    for doc in sorted_docs:
        if not isinstance(doc, dict): continue
        
        uuid = doc.get('valor')
        if not uuid: continue
        
        # Download
        content_bytes = await download_file(session, uuid)
        if content_bytes:
            # Run CPU intensive task in executor to avoid blocking the loop
            loop = asyncio.get_running_loop()
            try:
                text = await loop.run_in_executor(None, extract_text_from_content, content_bytes)
            except Exception as e:
                print(f"  ⚠️ ID {record.get('id')}: PDF Parsing Error: {e}")
                text = ""

            if text:
                # Find ISINs
                found = set(re.findall(ISIN_PATTERN, text))
                if found:
                    found_isins.update(found)
                    # We found ISINs, we can stop checking other docs for this offer
                    # (assuming all variants are in the key documents)
                    break
    
    if found_isins:
        record['isins'] = sorted(list(found_isins))
        record['isin_checked'] = True # Mark as checked/found
        print(f"  ✅ ID {record.get('id')}: Found {len(found_isins)} ISINs: {', '.join(found_isins)}")
        return True
    else:
        # Checked all docs, found nothing
        record['isin_checked'] = True
        # print(f"  ⚠️ ID {record.get('id')}: No ISINs found after checking {len(sorted_docs)} docs.")
        return True # Return True to save the 'isin_checked' flag

async def main():
    print("Starting ISIN Extraction Script (v2 with ZIP support)...")
    
    if not os.path.exists(INPUT_FILE):
        print("Input file not found.")
        return

    # Load all records
    print("Loading records...")
    records = []
    try:
        with open(INPUT_FILE, 'r', encoding='utf-8') as f:
            for line in f:
                try:
                    line = line.strip()
                    if line:
                        records.append(json.loads(line))
                except: pass
    except Exception as e:
        print(f"Error loading file: {e}")
        return
            
    total_records = len(records)
    print(f"Loaded {total_records} records.")

    # Filter for records that need processing
    # Filter for records that need processing
    # Criteria: 'isin_checked' if False. We ignore 'has_isins' because we want to RE-CHECK 
    # even those that might have been partially filled by the old script (implied by user).
    to_process = []
    for r in records:
        already_checked = r.get('isin_checked', False)
        
        has_docs = False
        docs = r.get('data', {}).get('documentosPublicados', [])
        if isinstance(docs, list) and len(docs) > 0:
            has_docs = True
        
        if not already_checked and has_docs:
            to_process.append(r)

    print(f"Records to process (not checked by v2): {len(to_process)}")
    
    if not to_process:
        print("No records to process.")
        return

    sem = asyncio.Semaphore(CONCURRENT_DOWNLOADS)
    counter = {'val': 1}
    total_process = len(to_process)
    
    # Process in chunks to save progress
    CHUNK_SIZE = 50
    
    async with AsyncSession(impersonate="chrome110") as session:
        for i in range(0, len(to_process), CHUNK_SIZE):
            chunk = to_process[i:i+CHUNK_SIZE]
            print(f"\n--- Processing Batch {i} to {i+len(chunk)} ---")
            
            tasks = [process_record(sem, session, rec, counter, total_process) for rec in chunk]
            results = await asyncio.gather(*tasks)
            
            modified_count = sum(1 for r in results if r)
            
            if modified_count > 0:
                print(f"\nSaving progress... ({modified_count} updated in this batch)")
                try:
                    with open(OUTPUT_FILE, 'w', encoding='utf-8') as f:
                        for r in records:
                            f.write(json.dumps(r, ensure_ascii=False) + "\n")
                except Exception as e:
                    print(f"Error saving file: {e}")
            else:
                 print("\nNo ISINs found in this batch (or download errors).")

    print("\n\nDone! All records processed.")

if __name__ == "__main__":
    asyncio.run(main())

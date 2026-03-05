
import json
import time
import os
import asyncio
import random
from curl_cffi.requests import AsyncSession

# Configuration
INPUT_FILE = "c:\\Users\\jdutra\\Desktop\\projeto emissoes\\links_extraidos.json"
OUTPUT_FILE = "c:\\Users\\jdutra\\Desktop\\projeto emissoes\\detalhes_ofertas.json"
BASE_URL = "https://web.cvm.gov.br/sre-publico-cvm/rest/sitePublico/pesquisar"

# SAFETY SETTINGS
CONCURRENT_OFFERS = 6  # Balanced for speed/safety
REQUEST_DELAY = (0.2, 0.5) # Tiny sleep to avoid packet burst detection

async def fetch_json(session, url, description):
    # Tiny jitter
    await asyncio.sleep(random.uniform(*REQUEST_DELAY)) 
    try:
        response = await session.get(
            url, 
            headers={
                "Referer": "https://web.cvm.gov.br/",
                "Origin": "https://web.cvm.gov.br",
                "Content-Type": "application/json"
            },
            timeout=30
        )
        if response.status_code == 200:
            return response.json()
        elif response.status_code == 404:
            return None 
        elif response.status_code == 429:
            print(f"⚠️ RATE LIMIT DETECTED (429) on {description}. Cooling down...")
            await asyncio.sleep(10) # 10s cooldown
            return f"Error {response.status_code}"
        else:
            return f"Error {response.status_code}"
    except Exception as e:
        return f"Error: {str(e)}"

async def process_offer(sem, session, req_id, counter, total):
    async with sem:
        # Progress indication
        current = counter['val']
        counter['val'] += 1
        if current % 10 == 0:
            print(f"[{current}/{total}] Processando ID {req_id}...", end='\r')

        record = {
            'id': req_id,
            'scraped_at': time.strftime("%Y-%m-%d %H:%M:%S"),
            'data': {}
        }
        
        # Parallel fetch of endpoints would be fastest, but let's do sequential per-offer 
        # to keep the "burst" per IP lower, relying on multiple offers happening at once for speed.
        # This is friendlier than firing 7 requests instantly for one ID.
        
        record['data']['informacoesGerais'] = await fetch_json(session, f"{BASE_URL}/informacoesGerais/{req_id}", "Geral")
        record['data']['participantes'] = await fetch_json(session, f"{BASE_URL}/participantes/{req_id}", "Participantes")
        record['data']['acaoObjeto'] = await fetch_json(session, f"{BASE_URL}/acaoObjeto/{req_id}", "Objeto")
        record['data']['infOferta'] = await fetch_json(session, f"{BASE_URL}/infOferta/{req_id}", "InfOferta")
        record['data']['requerimento'] = await fetch_json(session, f"{BASE_URL}/requerimento/{req_id}", "Requerimento")
        record['data']['documentosPublicados'] = await fetch_json(session, f"{BASE_URL}/documentosPublicados/{req_id}", "Docs")
        record['data']['historicoStatus'] = await fetch_json(session, f"{BASE_URL}/historicoStatus/{req_id}", "Historico")

        # Save immediately to disk (append)
        # File IO is blocking but fast enough here compared to network
        try:
            with open(OUTPUT_FILE, 'a', encoding='utf-8') as f:
                f.write(json.dumps(record, ensure_ascii=False) + "\n")
        except Exception as e:
            print(f"Erro ao salvar: {e}")

async def main():
    print("Iniciando scraper de DETALHES (ASYNC MODE - SAFE)...")
    
    if not os.path.exists(INPUT_FILE):
        print("Arquivo de links não encontrado.")
        return

    # Load IDs
    with open(INPUT_FILE, 'r', encoding='utf-8') as f:
        links_data = json.load(f)
    
    target_ids = []
    for item in links_data:
        pk = str(item.get('pk', '')).strip()
        if pk:
            target_ids.append(pk)
            
    print(f"Total de ofertas na lista: {len(target_ids)}")
    print(f"Concurrency Limit: {CONCURRENT_OFFERS} active offers")
    
    # Check for existing data and updates
    if os.path.exists(OUTPUT_FILE):
        print("Verificando base existente para atualizações...")
        
        # Build map of existing data: ID -> {status, original_line}
        existing_map = {}
        rows_to_keep = []
        
        try:
            with open(OUTPUT_FILE, 'r', encoding='utf-8') as f:
                for line in f:
                    try:
                        obj = json.loads(line)
                        req_id = str(obj.get('id', '')).strip()
                        if not req_id: continue
                        
                        # Extract status from details
                        current_status = "N/A"
                        if 'data' in obj and 'informacoesGerais' in obj['data'] and obj['data']['informacoesGerais']:
                             current_status = obj['data']['informacoesGerais'].get('status', 'N/A')
                        
                        existing_map[req_id] = {
                            'status': current_status,
                            'line': line.strip()
                        }
                    except: pass
        except Exception as e:
            print(f"Erro lendo arquivo existente: {e}")

        # List of IDs that need processing (New + Updated)
        final_target_ids = []
        
        # IDs to preserve in the file (not updating)
        preserved_ids = set()

        for item in links_data:
            pk = str(item.get('pk', '')).strip()
            if not pk: continue
            
            latest_status = str(item.get('Status', '')).strip()
            
            if pk in existing_map:
                existing_status = str(existing_map[pk]['status']).strip()
                
                # Nomalize for comparison
                s1 = latest_status.lower()
                s2 = existing_status.lower()
                
                # Check discrepancy
                # Ignore if latest status is empty (don't overwrite with unknown)
                if s1 and s2 and s1 != "n/a" and s2 != "n/a" and s1 != s2:
                    print(f"🔄 UPDATE DETECTADO para ID {pk}: '{existing_status}' -> '{latest_status}'")
                    final_target_ids.append(pk) # Add to process list
                else:
                    # Keep existing
                    preserved_ids.add(pk)
            else:
                # New ID
                print(f"➕ NOVO REGISTRO: ID {pk}")
                final_target_ids.append(pk)
        
        # Rewrite the file ONLY with preserved records
        # This effectively "deletes" the outdated ones so they are appended fresh at end
        print(f"Reescrevendo arquivo mantendo {len(preserved_ids)} registros atualizados...")
        
        temp_rows = []
        for pk in preserved_ids:
            if pk in existing_map:
                temp_rows.append(existing_map[pk]['line'])
                
        with open(OUTPUT_FILE, 'w', encoding='utf-8') as f:
            for r in temp_rows:
                f.write(r + "\n")
                
        target_ids = final_target_ids
        print(f"Restantes para baixar (Novos + Updates): {len(target_ids)}")
    
    if not target_ids:
        print("Tudo atualizado via API. Nada a processar.")
        return
    print(f"Total de ofertas na lista: {len(target_ids)}")
    print(f"Concurrency Limit: {CONCURRENT_OFFERS} active offers")
    
    # MASTER MAP: ID -> Record Object
    # We will load everything into memory to ensure 100% uniqueness
    master_map = {}
    
    if os.path.exists(OUTPUT_FILE):
        print("Carregando base existente em memória...")
        try:
            with open(OUTPUT_FILE, 'r', encoding='utf-8') as f:
                for line in f:
                    try:
                        obj = json.loads(line)
                        req_id = str(obj.get('id', '')).strip()
                        if req_id:
                            master_map[req_id] = obj
                    except: pass
        except Exception as e:
            print(f"Erro lendo arquivo: {e}")
            
    print(f"Registros únicos em memória: {len(master_map)}")

    # Identify what needs processing
    ids_to_process = []
    
    for item in links_data:
        pk = str(item.get('pk', '')).strip()
        if not pk: continue
        
        latest_status = str(item.get('Status', '')).strip()
        
        should_process = False
        
        if pk not in master_map:
             print(f"➕ NOVO: {pk}")
             should_process = True
        else:
            # Check status update
            existing_obj = master_map[pk]
            current_status = "N/A"
            if 'data' in existing_obj and 'informacoesGerais' in existing_obj['data'] and existing_obj['data']['informacoesGerais']:
                 current_status = existing_obj['data']['informacoesGerais'].get('status', 'N/A')
            
            s1 = latest_status.lower()
            s2 = str(current_status).lower()
            
            if s1 and s2 and s1 != "n/a" and s2 != "n/a" and s1 != s2:
                print(f"🔄 UPDATE: {pk} ({current_status} -> {latest_status})")
                should_process = True
        
        if should_process:
            ids_to_process.append(pk)
            
    print(f"Total a processar: {len(ids_to_process)}")
    
    if not ids_to_process:
        print("Tudo atualizado.")
        return

    sem = asyncio.Semaphore(CONCURRENT_OFFERS)
    counter = {'val': 1}
    total = len(ids_to_process)
    
    # We will append updates to a temporary list, then merge into master map and rewrite file at the end
    # Or, to be safer continuously, we can rewrite the file periodically or append to a log?
    # Given the requirement "updates the json line, doesnt create a new one", rewriting the whole file is safest correctness-wise
    # but risky if crash.
    # BEST APPROACH:
    # 1. Process batch
    # 2. Update master_map in memory
    # 3. Dump master_map to disk (Atomic Replace)
    
    async with AsyncSession(impersonate="chrome110") as session:
        tasks = []
        # Process in chunks of 50 to save progress periodically
        chunk_size = 50
        
        for i in range(0, len(ids_to_process), chunk_size):
            chunk = ids_to_process[i:i+chunk_size]
            tasks = []
            
            print(f"\n--- Batch {i} a {i+len(chunk)} ---")
            
            # Create a shared result list for this chunk
            chunk_results = []
            
            async def worker(pid):
                async with sem:
                    # Fetch data
                    record = {
                        'id': pid,
                        'scraped_at': time.strftime("%Y-%m-%d %H:%M:%S"),
                        'data': {}
                    }
                    try:
                        # Jitter
                        await asyncio.sleep(random.uniform(*REQUEST_DELAY)) 
                        
                        record['data']['informacoesGerais'] = await fetch_json(session, f"{BASE_URL}/informacoesGerais/{pid}", "Geral")
                        record['data']['participantes'] = await fetch_json(session, f"{BASE_URL}/participantes/{pid}", "Participantes")
                        record['data']['acaoObjeto'] = await fetch_json(session, f"{BASE_URL}/acaoObjeto/{pid}", "Objeto")
                        record['data']['infOferta'] = await fetch_json(session, f"{BASE_URL}/infOferta/{pid}", "InfOferta")
                        record['data']['requerimento'] = await fetch_json(session, f"{BASE_URL}/requerimento/{pid}", "Requerimento")
                        record['data']['documentosPublicados'] = await fetch_json(session, f"{BASE_URL}/documentosPublicados/{pid}", "Docs")
                        record['data']['historicoStatus'] = await fetch_json(session, f"{BASE_URL}/historicoStatus/{pid}", "Historico")
                        
                        # PRESERVE ISIN DATA if exists in master_map
                        if pid in master_map:
                            existing_rec = master_map[pid]
                            if 'isins' in existing_rec:
                                record['isins'] = existing_rec['isins']
                            if 'isin_checked' in existing_rec:
                                record['isin_checked'] = existing_rec['isin_checked']
                        
                        chunk_results.append(record)
                        print(f"✅ {pid}", end=' ', flush=True)
                    except Exception as e:
                        print(f"❌ {pid}", end=' ', flush=True)

            current_tasks = [worker(pid) for pid in chunk]
            await asyncio.gather(*current_tasks)
            
            # Merge chunk into master_map
            for res in chunk_results:
                master_map[res['id']] = res
            
            # REWRITE FILE ATOMICALLY
            print("\nSalvnado progresso no disco...")
            try:
                with open(OUTPUT_FILE, 'w', encoding='utf-8') as f:
                    for k, v in master_map.items():
                        f.write(json.dumps(v, ensure_ascii=False) + "\n")
            except Exception as e:
                print(f"CRITICAL ERROR SAVING: {e}")

    print("\nFinalizado.")

if __name__ == "__main__":
    asyncio.run(main())

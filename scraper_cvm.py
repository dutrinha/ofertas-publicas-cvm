
import time
import os
import json
from curl_cffi import requests

def run_scraper():
    print("Iniciando scraper via API (substituindo Selenium)...")
    
    file_path = "c:\\Users\\jdutra\\Desktop\\projeto emissoes\\links_extraidos.json"
    all_data = []
    # Map: "pk" -> Index in all_data
    existing_map = {} 

    # 0. Load existing data if available
    if os.path.exists(file_path):
        try:
            print("Carregando base existente...")
            with open(file_path, 'r', encoding='utf-8') as f:
                all_data = json.load(f)
            
            # Build Index Map using PK (idRequerimento) derived from Link or existing 'pk' column
            for idx, row in enumerate(all_data):
                pk = str(row.get('pk', '')).strip()
                if not pk:
                    link_val = str(row.get('Link', '')).strip()
                    if link_val and '/' in link_val:
                        pk = link_val.split('/')[-1]
                
                if pk:
                    existing_map[pk] = idx
            
            print(f"[{len(all_data)}] registros carregados. [{len(existing_map)}] PKs indexadas.")
        except Exception as e:
            print(f"Erro ao carregar arquivo existente: {e}")
            all_data = []

    # API Configuration
    url = "https://web.cvm.gov.br/sre-publico-cvm/rest/sitePublico/pesquisar/detalhado"
    
    # Payload base (will update 'pagina')
    payload = {
        "periodoCriacaoProcesso": {
            "de": "01/01/2020",
            "ate": "23/01/2026"
        },
        "opa": False,
        "colunaOrdenacao": "data",
        "direcaoOrdenacao": "DESC",
        "modalidade": "TODAS",
        "pagina": 1,
        "tamanhoPagina": "12000", 
        "tipoOferta": "OFERTA_REGULAR"
    }

    current_page = 1
    total_registros_api = None
    
    while True:
        print(f"Processando página {current_page}...", end='\r')
        payload["pagina"] = current_page
        
        try:
            # Request logic from teste.py
            print("Tentando requisição API...")
            response = requests.post(
                url, 
                json=payload, 
                impersonate="chrome110",
                headers={
                    "Referer": "https://web.cvm.gov.br/sre-publico-cvm/",
                    "Origin": "https://web.cvm.gov.br",
                    "Content-Type": "application/json"
                },
                timeout=30
            )

            if response.status_code == 200:
                dados_api = response.json()
                
                # Update total count once
                if total_registros_api is None:
                    total_registros_api = dados_api.get('totalRegistros')
                    print(f"\nTotal de Registros na API: {total_registros_api}")
                
                registros = dados_api.get('registros', [])
                if not registros:
                    print(f"\nNenhum registro encontrado na página {current_page}. Encerrando loop.")
                    break
                
                page_new_count = 0
                page_updated_count = 0
                
                for item in registros:
                    try:
                        req_id = str(item.get('idRequerimento', '')).strip()
                        if not req_id: continue
                        
                        # Map API fields to JSON structure
                        # Use keys found via inspection
                        data = {
                            'pk': req_id,
                            'Link': f"https://web.cvm.gov.br/sre-publico-cvm/#/oferta-publica/{req_id}",
                            'Número do Registro': item.get('numeroRegistro', ''),
                            'Tipo': item.get('nomeTipoRequerimento', ''), # Likely mapping
                            'Status': item.get('statusDaOferta', ''),
                            'Tipo de Oferta': item.get('tipoDeOferta', ''),
                            'Valor Mobiliário': item.get('nomeValorMobiliario', ''),
                            'Valor Total em R$': item.get('valorTotalEmReais', ''),
                            'Emissor': item.get('nomeEmissor', ''),
                            'Coordenador Líder / Instituição Intermediária': item.get('nomeCoordenadorLider', ''),
                            'Data do Requerimento': item.get('data', '')
                        }
                        
                        # Update logic
                        if req_id in existing_map:
                            idx = existing_map[req_id]
                            old_row = all_data[idx]
                            
                            changed = False
                            for k, v in data.items():
                                old_v = old_row.get(k, '')
                                if str(v).strip() != str(old_v).strip():
                                    changed = True
                                    break
                            
                            if changed:
                                all_data[idx] = data
                                page_updated_count += 1
                        else:
                            all_data.append(data)
                            existing_map[req_id] = len(all_data) - 1
                            page_new_count += 1
                            
                    except Exception as loop_e:
                        print(f"Erro processando item: {loop_e}")
                        continue
                
                print(f"Página {current_page}: Novos: {page_new_count} | Atualizados: {page_updated_count}")

                # Save Incremental
                try:
                    with open(file_path, 'w', encoding='utf-8') as f:
                        json.dump(all_data, f, ensure_ascii=False, indent=2)
                except Exception as save_e:
                    print(f"Erro ao salvar: {save_e}")
                
                # Check if we reached the end (if fewer items returned than page size)
                # Note: 'tamanhoPagina' is "100".
                if len(registros) < 100:
                    print("Menos de 100 itens na página, fim da paginação.")
                    break
                    
                current_page += 1
                time.sleep(1) # Polite wait
                
            else:
                print(f"\nErro HTTP {response.status_code}")
                print(response.text)
                break
                
        except Exception as e:
            print(f"\nErro na requisição ou loop: {e}")
            break

    print("Finalizado.")

if __name__ == "__main__":
    run_scraper()

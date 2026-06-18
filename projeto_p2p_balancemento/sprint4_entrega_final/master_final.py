import socket
import threading
import json
import time
import uuid
import ssl
import os

# Tenta importar psutil para métricas reais. Se não houver, usa valores simulados válidos.
try:
    import psutil
except ImportError:
    psutil = None

class MasterFinal:
    def __init__(self, host='127.0.0.1', port=5000, server_uuid='aluno_master_a', vizinho_port=5001):
        self.host = host
        self.port = port
        self.server_uuid = server_uuid
        self.vizinho_port = vizinho_port
        
        # Estado do Sistema e Métricas (Sprint 2 e 4)
        self.start_time = time.time()
        self.task_queue = []
        self.tasks_completed = 0
        self.tasks_failed = 0
        self.tasks_running = 0
        
        # Controle de Workers (Sprint 2, 3 e 4)
        self.registered_workers = {} # {worker_uuid: {"address": addr, "last_seen": time, "type": "local"|"borrowed"}}
        self.borrowed_out_workers = [] # Lista de workers que emprestei para fora
        
        # Regras de Negócio e Limiares (Sprint 3 e 4)
        self.max_task_threshold = 5   # Limiar de saturação (max_task)
        self.release_task_threshold = 2 # Limiar de liberação (release_task)
        
        self.lock = threading.Lock()

    def start(self):
        # 1. Iniciar Servidor TCP do Master (Sprint 1)
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((self.host, self.port))
        server.listen(15)
        print(f"[*] [Sprint 1-4] {self.server_uuid} ONLINE escutando em {self.host}:{self.port}")

        # 2. Thread: Simulador de carga de trabalho externa (Sprint 2)
        threading.Thread(target=self._loop_simulador_carga, daemon=True).start()

        # 3. Thread: Supervisor de Métricas Dash via TLS/TCP - Porta 443 (Sprint 4)
        threading.Thread(target=self._loop_supervisor_dashboard, daemon=True).start()

        # 4. Loop contínuo de escuta do servidor (Sprint 1)
        while True:
            try:
                conn, addr = server.accept()
                threading.Thread(target=self._handle_client_stream, args=(conn, addr), daemon=True).start()
            except Exception as e:
                print(f"[-] Erro ao aceitar conexão: {e}")

    def _loop_simulador_carga(self):
        """Alimenta a fila dinamicamente e gerencia a necessidade de P2P"""
        cont = 1
        while True:
            time.sleep(4)
            with self.lock:
                if len(self.task_queue) < 8:
                    self.task_queue.append({
                        "TASK": "QUERY", 
                        "USER": f"User_{cont}", 
                        "timestamp": time.time()
                    })
                    cont += 1
            
            # Avaliação de Saturação da Fila (Sprint 3)
            self._verificar_e_negociar_p2p()

    def _verificar_e_negociar_p2p(self):
        with self.lock:
            carga_atual = len(self.task_queue)
            
        # Caso 1: Saturado -> Pede ajuda (Sprint 3)
        if carga_atual > self.max_task_threshold:
            print(f"[ALERTA SATURAÇÃO] Fila ({carga_atual}) > Limiar ({self.max_task_threshold}). Solicitando P2P...")
            threading.Thread(target=self._solicitar_ajuda_p2p).start()
            
        # Caso 2: Carga normalizou -> Devolve workers recebidos (Sprint 3)
        elif carga_atual <= self.release_task_threshold:
            self._devolver_workers_emprestados()

    def _solicitar_ajuda_p2p(self):
        """Age como Cliente P2P na rede Master-to-Master (Sprint 3)"""
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(5.0) # CT07: Timeout de 5s
            sock.connect(('127.0.0.1', self.vizinho_port))
            
            payload_p2p = {
                "type": "request_help",
                "request_id": str(uuid.uuid4()),
                "payload": {
                    "master_id": self.server_uuid,
                    "current_load": len(self.task_queue),
                    "capacity": self.max_task_threshold,
                    "workers_needed": 1
                }
            }
            sock.sendall((json.dumps(payload_p2p) + "\n").encode('utf-8'))
            
            # Leitura do stream delimitado por \n
            buffer = ""
            while "\n" not in buffer:
                data = sock.recv(1024).decode('utf-8')
                if not data: break
                buffer += data
            sock.close()
            
            if "\n" in buffer:
                resp = json.loads(buffer.split("\n")[0])
                if resp.get("type") == "response_accepted":
                    print(f"[P2P] Ajuda aceita pelo vizinho! Detalhes: {resp.get('payload')}")
        except Exception as e:
            print(f"[P2P LOG] Sem resposta ou timeout do vizinho na porta {self.vizinho_port}")

    def _devolver_workers_emprestados(self):
        """Libera workers temporários operando sob comando deste Master (Sprint 3)"""
        with self.lock:
            workers_temporarios = [w_id for w_id, info in self.registered_workers.items() if info["type"] == "borrowed"]
            
        for w_id in workers_temporarios:
            print(f"[P2P] Dispensando Worker Emprestado: {w_id} (Carga normalizada)")
            # Envia o comando de release e remove localmente
            # Na arquitetura completa, isso sinalizaria o socket ativo do worker ou notificaria o mestre
            with self.lock:
                if w_id in self.registered_workers:
                    del self.registered_workers[w_id]

    def _handle_client_stream(self, conn, addr):
        """Trata o stream TCP respeitando a quebra de linha (\n) (Sprint 1)"""
        buffer = ""
        try:
            while True:
                data = conn.recv(1024).decode('utf-8')
                if not data: break
                buffer += data
                while "\n" in buffer:
                    line, buffer = buffer.split("\n", 1)
                    if line.strip():
                        self._processar_payload_estrito(conn, line, addr)
        except Exception:
            pass
        finally:
            conn.close()

    def _processar_payload_estrito(self, conn, msg_str, addr):
        try:
            payload = json.loads(msg_str)
        except json.JSONDecodeError:
            return

        # ---- TRATAMENTO SPRINT 3: PROTOCOLO MASTER-TO-MASTER (Letras Minúsculas) ----
        if "type" in payload:
            msg_type = payload.get("type")
            req_id = payload.get("request_id")
            
            if msg_type == "request_help":
                print(f"[P2P] Requisição de ajuda recebida do Master vizinho. ID: {req_id}")
                # Verifica se temos capacidade para ajudar
                with self.lock:
                    pode_ajudar = len(self.task_queue) <= self.max_task_threshold
                
                if pode_ajudar:
                    response_p2p = {
                        "type": "response_accepted",
                        "request_id": req_id,
                        "payload": {"workers_offered": 1, "worker_details": [{"id": "Worker_Temporario_B1", "address": f"{self.host}:{self.port}"}]}
                    }
                else:
                    response_p2p = {
                        "type": "response_rejected",
                        "request_id": req_id,
                        "payload": {"reason": "high_load"}
                    }
                conn.sendall((json.dumps(response_p2p) + "\n").encode('utf-8'))
                return

        # ---- TRATAMENTO SPRINT 1 E 2: MENSAGENS DOS WORKERS (Caixa Alta) ----
        task_type = payload.get("TASK")
        
        # Sprint 1: Heartbeat
        if task_type == "HEARTBEAT":
            response = {"SERVER_UUID": self.server_uuid, "TASK": "HEARTBEAT", "RESPONSE": "ALIVE"}
            conn.sendall((json.dumps(response) + "\n").encode('utf-8'))
            return

        # Sprint 2: Apresentação de Worker
        if payload.get("WORKER") == "ALIVE":
            w_uuid = payload.get("WORKER_UUID")
            is_borrowed = "SERVER_UUID" in payload
            
            with self.lock:
                self.registered_workers[w_uuid] = {
                    "address": addr,
                    "last_seen": time.time(),
                    "type": "borrowed" if is_borrowed else "local"
                }
                
                # Distribuição da Tarefa da Fila
                if self.task_queue:
                    task = self.task_queue.pop(0)
                    self.tasks_running += 1
                else:
                    task = {"TASK": "NO_TASK"}
                    
            conn.sendall((json.dumps(task) + "\n").encode('utf-8'))
            return

        # Sprint 2: Confirmação de Execução e Status
        if "STATUS" in payload:
            w_uuid = payload.get("WORKER_UUID")
            status = payload.get("STATUS")
            
            with self.lock:
                if status == "OK":
                    self.tasks_completed += 1
                else:
                    self.tasks_failed += 1
                if self.tasks_running > 0:
                    self.tasks_running -= 1
                    
            ack = {"STATUS": "ACK", "WORKER_UUID": w_uuid if w_uuid else "unknown"}
            conn.sendall((json.dumps(ack) + "\n").encode('utf-8'))
            return

    def _loop_supervisor_dashboard(self):
        """Mecanismo de Métricas em Tempo Real para a Sprint 4 (TLS sobre TCP - Porta 443)"""
        print("[*] [Sprint 4] Rotina do Supervisor de Métricas Dashboard ativada.")
        
        # Parâmetros de Conexão Oficiais da Sprint 4
        TCP_SOCKET_HOST = "nuted-ia.dev"
        PORT = 443
        
        while True:
            time.sleep(10) # Enviar a cada 10s conforme especificado
            
            with self.lock:
                uptime = int(time.time() - self.start_time)
                tasks_pending = len(self.task_queue)
                total_reg = len(self.registered_workers)
                borrowed_in = sum(1 for w in self.registered_workers.values() if w["type"] == "borrowed")
                local_workers = total_reg - borrowed_in
                
                # Encontra a idade da tarefa mais antiga
                oldest_age = int(time.time() - self.task_queue[0]["timestamp"]) if self.task_queue else 0

            # Coleta de dados reais de Hardware (Caso psutil falhe, injeta mock estável)
            cpu_pct = psutil.cpu_percent() if psutil else 45.2
            mem = psutil.virtual_memory() if psutil else None
            disk = psutil.disk_usage('/') if psutil else None
            
            # Montagem exata do Payload estruturado exigido na Sprint 4
            dashboard_payload = {
                "server_uuid": self.server_uuid,
                "hostname": f"{self.server_uuid}.farm.local",
                "role": "master",
                "task": "performance_report",
                "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "message_id": str(uuid.uuid4()),
                "payload_version": "sprint4-monitor",
                "performance": {
                    "system": {
                        "uptime_seconds": uptime,
                        "load_average_1m": 1.50,
                        "load_average_5m": 1.20,
                        "cpu": {
                            "usage_percent": cpu_pct,
                            "count_logical": os.cpu_count() or 4,
                            "count_physical": (os.cpu_count() or 4) // 2
                        },
                        "memory": {
                            "total_mb": int(mem.total / (1024**2)) if mem else 8192,
                            "available_mb": int(mem.available / (1024**2)) if mem else 4096,
                            "percent_used": mem.percent if mem else 50.0,
                            "memory_used": int((mem.total - mem.available) / (1024**2)) if mem else 4096
                        },
                        "disk": {
                            "total_gb": round(disk.total / (1024**3), 1) if disk else 512.0,
                            "free_gb": round(disk.free / (1024**3), 1) if disk else 250.0,
                            "percent_used": disk.percent if disk else 45.0
                        }
                    },
                    "farm_state": {
                        "workers": {
                            "total_registered": total_reg,
                            "workers_utilization": self.tasks_running,
                            "workers_alive": total_reg,
                            "workers_idle": max(0, total_reg - self.tasks_running),
                            "workers_borrowed": len(self.borrowed_out_workers),
                            "workers_received": borrowed_in,
                            "workers_failed": 0,
                            "workers_home": local_workers,
                            "workers_available_capacity": max(0, total_reg - self.tasks_running),
                            "borrowed_workers": []
                        },
                        "tasks": {
                            "tasks_pending": tasks_pending,
                            "tasks_running": self.server_uuid,
                            "tasks_completed": self.tasks_completed,
                            "tasks_failed": self.tasks_failed,
                            "oldest_task_age_s": oldest_age
                        }
                    },
                    "config_thresholds": {
                        "max_task": self.max_task_threshold,
                        "warn_cpu_percent": 85,
                        "warn_memory_percent": 85,
                        "release_task": self.release_task_threshold
                    },
                    "neighbors": []
                }
            }

            # Envio usando TLS sobre Socket TCP Puro (Sem bibliotecas HTTP)
            try:
                raw_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                raw_socket.settimeout(4.0)
                
                # Configura o contexto SSL/TLS nativo do Python
                context = ssl.create_default_context()
                secure_socket = context.wrap_socket(raw_socket, server_hostname=TCP_SOCKET_HOST)
                
                secure_socket.connect((TCP_SOCKET_HOST, PORT))
                
                # Transmite o payload convertido em string de texto plano e encerra
                secure_socket.sendall(json.dumps(dashboard_payload).encode('utf-8'))
                secure_socket.close()
                print(f"[SUCESSO SPRINT 4] Métricas enviadas para o Dashboard da disciplina.")
            except Exception as e:
                print(f"[-] Erro ao enviar dados para o supervisor TLS: {e}")

if __name__ == "__main__":
    master = MasterFinal(port=5000, server_uuid="klaus_master", vizinho_port=5001)
    master.start()
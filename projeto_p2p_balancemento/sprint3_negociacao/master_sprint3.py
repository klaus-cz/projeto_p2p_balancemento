import socket
import threading
import json
import time

class MasterSprint3:
    def __init__(self, host='127.0.0.1', port=5000, master_id='Master_A', vizinho_port=5001):
        self.host = host
        self.port = port
        self.master_id = master_id
        self.vizinho_port = vizinho_port # Porta do Master do outro aluno
        
        self.task_queue = [] 
        self.threshold_saturacao = 5 # Regra de saturação do projeto
        self.lock = threading.Lock()

    def start(self):
        # Thread para simular a chegada rápida de tarefas (forçando a saturação)
        threading.Thread(target=self._simular_carga_pesada, daemon=True).start()

        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((self.host, self.port))
        server.listen(10)
        print(f"[*] {self.master_id} ONLINE (Sprint 3) na porta {self.port}")

        while True:
            conn, addr = server.accept()
            threading.Thread(target=self.handle_connection, args=(conn,), daemon=True).start()

    def _simular_carga_pesada(self):
        """Simula uma enxurrada de requisições para estourar o limite de 5 tarefas"""
        cont = 1
        while True:
            with self.lock:
                if len(self.task_queue) < 8:
                    self.task_queue.append({"TASK": "QUERY", "USER": f"Aluno_{cont}"})
                    cont += 1
            
            # Verifica se saturou
            self.verificar_e_negociar_p2p()
            time.sleep(3)

    def verificar_e_negociar_p2p(self):
        carga_atual = len(self.task_queue)
        print(f"[STATUS] Carga atual: {carga_atual}/{self.threshold_saturacao}")
        
        if carga_atual > self.threshold_saturacao:
            print(f"[ALERTA] Master saturado ({carga_atual} tarefas)! Iniciando negociação P2P...")
            # Dispara uma Thread para pedir ajuda ao vizinho sem travar o Master
            threading.Thread(target=self.pedir_ajuda_ao_vizinho).start()

    def pedir_ajuda_ao_vizinho(self):
        """Age como CLIENTE P2P enviando mensagem conforme a Sprint 3"""
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(5.0) # CT07: Timeout de negociação de 5 segundos
            sock.connect(('127.0.0.1', self.vizinho_port))
            
            # Mensagem com "type" em minúsculo e identificador único de requisição
            request_payload = {
                "type": "request_help",
                "request_id": f"REQ_{self.master_id}_{int(time.time())}"
            }
            
            print(f"[P2P -> Enviando] Pedido de ajuda para a porta {self.vizinho_port}")
            sock.sendall((json.dumps(request_payload) + "\n").encode('utf-8'))
            
            # Aguarda resposta delimitada por \n
            buffer = ""
            while "\n" not in buffer:
                data = sock.recv(1024).decode('utf-8')
                if not data: break
                buffer += data
            sock.close()
            
            if "\n" in buffer:
                response = json.loads(buffer.split("\n")[0])
                # Regra: Analisar o tipo em minúsculo
                if response.get("type") == "response_accepted":
                    print(f"[P2P <- Recebido] Ajuda ACEITA! Lista de workers recebidos: {response.get('workers')}")
                elif response.get("type") == "response_rejected":
                    print(f"[P2P <- Recebido] Ajuda REJEITADA pelo vizinho. Motivo: {response.get('reason', 'Não informado')}")
        except socket.timeout:
            print("[-] CT07: Timeout de negociação! O vizinho não respondeu em 5 segundos. Abortando.")
        except Exception as e:
            print(f"[-] Erro ao conectar no vizinho P2P: {e}")

    def handle_connection(self, conn):
        buffer = ""
        try:
            while True:
                data = conn.recv(1024).decode('utf-8')
                if not data: break
                buffer += data
                while "\n" in buffer:
                    line, buffer = buffer.split("\n", 1)
                    if line.strip():
                        self.processar_protocolo_completo(conn, line)
        except Exception:
            pass
        finally:
            conn.close()

    def processar_protocolo_completo(self, conn, msg_str):
        try:
            payload = json.loads(msg_str)
        except json.JSONDecodeError:
            print("[-] Erro de parsing: JSON inválido.")
            return

        # ---- SPRINT 3: NEGOCIAÇÃO MASTER-TO-MASTER (RECEPTOR) ----
        # CT09 / Strict Parsing: se vier com campos desconhecidos, o .get() ignora e funciona!
        if "type" in payload:
            msg_type = payload.get("type")
            
            if msg_type == "request_help":
                req_id = payload.get("request_id")
                print(f"[P2P <- Recebido] Master Vizinho pediu ajuda (ID: {req_id})")
                
                # Regra de negócio: Só aceita ajudar se a própria fila estiver tranquila
                with self.lock:
                    sou_estavel = len(self.task_queue) <= self.threshold_saturacao
                
                if sou_estavel:
                    # Envia resposta de aceitação estruturada com uma lista de workers fictícia
                    resposta = {
                        "type": "response_accepted",
                        "request_id": req_id,
                        "workers": [{"worker_uuid": "Worker_Emprestado_X1", "port": self.port}]
                    }
                    print("[P2P -> Enviando] Aceite de ajuda enviado.")
                else:
                    resposta = {
                        "type": "response_rejected",
                        "request_id": req_id,
                        "reason": "high_load"
                    }
                    print("[P2P -> Enviando] Recusa de ajuda enviada (Estou saturado também).")
                
                conn.sendall((json.dumps(resposta) + "\n").encode('utf-8'))
                return

        # ---- MANUTENÇÃO DAS SPRINTS 1 E 2 ----
        if payload.get("TASK") == "HEARTBEAT":
            res = {"SERVER_UUID": self.master_id, "TASK": "HEARTBEAT", "RESPONSE": "ALIVE"}
            conn.sendall((json.dumps(res) + "\n").encode('utf-8'))
        
        elif payload.get("WORKER") == "ALIVE":
            w_id = payload.get("WORKER_UUID")
            # Se tiver SERVER_UUID no payload, trata-se de um worker temporário emprestado
            if "SERVER_UUID" in payload:
                print(f"[FARM] Registrando Worker Temporário Emprestado: {w_id}")
            with self.lock:
                task = self.task_queue.pop(0) if self.task_queue else {"TASK": "NO_TASK"}
            conn.sendall((json.dumps(task) + "\n").encode('utf-8'))
            
        elif "STATUS" in payload:
            ack = {"STATUS": "ACK", "WORKER_UUID": payload.get("WORKER_UUID")}
            conn.sendall((json.dumps(ack) + "\n").encode('utf-8'))

if __name__ == "__main__":
    # Para testar localmente simulando duas equipes:
    # O seu Master roda na porta 5000 e tenta pedir ajuda para o do vizinho na 5001
    master = MasterSprint3(port=5000, master_id="Master_Equipe_A", vizinho_port=5001)
    master.start()  
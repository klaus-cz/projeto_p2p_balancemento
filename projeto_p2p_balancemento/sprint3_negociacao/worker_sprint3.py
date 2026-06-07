import socket
import json
import time
import threading

class WorkerSprint3:
    def __init__(self, host='127.0.0.1', port=5000, uuid="Worker_A1", origem_master=None):
        self.host = host
        self.port = port
        self.uuid = uuid
        self.origem_master = origem_master # Se preenchido, indica que ele é emprestado

    def comunicar(self, payload):
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(5.0)
            sock.connect((self.host, self.port))
            sock.sendall((json.dumps(payload) + "\n").encode('utf-8'))
            
            buffer = ""
            while "\n" not in buffer:
                data = sock.recv(1024).decode('utf-8')
                if not data: break
                buffer += data
            sock.close()
            return json.loads(buffer.split("\n")[0]) if "\n" in buffer else None
        except Exception:
            return None

    def loop_heartbeat(self):
        while True:
            res = self.comunicar({"SERVER_UUID": "Master_Generic", "TASK": "HEARTBEAT"})
            if res:
                print(f"[HB] Conexão com Master ativa: {res.get('RESPONSE')}")
            else:
                print("[HB LOG] Status: OFFLINE - Master inacessível.")
            time.sleep(30)

    def loop_tarefas(self):
        while True:
            # Payload de apresentação oficial
            presentation = {"WORKER": "ALIVE", "WORKER_UUID": self.uuid}
            
            # Regra Sprint 3: Se o worker foi emprestado, envia o SERVER_UUID de origem
            if self.origem_master:
                presentation["SERVER_UUID"] = self.origem_master

            res_tarefa = self.comunicar(presentation)
            
            if res_tarefa and res_tarefa.get("TASK") == "QUERY":
                print(f"[TAREFA] Processando requisição do usuário: {res_tarefa.get('USER')}")
                time.sleep(1.5) # Processamento
                
                # Reporte e Confirmação (ACK)
                status_payload = {"STATUS": "OK", "TASK": "QUERY", "WORKER_UUID": self.uuid}
                self.comunicar(status_payload)
            
            time.sleep(4)

    def start(self):
        threading.Thread(target=self.loop_heartbeat, daemon=True).start()
        print(f"[*] {self.uuid} rodando ciclos de trabalho e monitoramento...")
        self.loop_tarefas()

if __name__ == "__main__":
    worker = WorkerSprint3(port=5000, uuid="Worker_EquipeA_1")
    worker.start()
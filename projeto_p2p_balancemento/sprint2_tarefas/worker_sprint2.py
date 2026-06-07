import socket
import json
import time
import threading

class WorkerSprint2:
    def __init__(self, host='127.0.0.1', port=5000, uuid="W_Aluno_1"):
        self.host = host
        self.port = port
        self.uuid = uuid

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
        # Mantém a Sprint 1 rodando em segundo plano
        while True:
            res = self.comunicar({"SERVER_UUID": "Master_A", "TASK": "HEARTBEAT"})
            if res:
                print(f"[HB] Master verificado: {res.get('RESPONSE')}")
            time.sleep(30)

    def loop_tarefas(self):
        while True:
            print(f"\n[*] Solicitando tarefa...")
            # 1. Apresentação
            res_tarefa = self.comunicar({"WORKER": "ALIVE", "WORKER_UUID": self.uuid})
            
            if res_tarefa and res_tarefa.get("TASK") == "QUERY":
                print(f"[+] Executando QUERY para {res_tarefa.get('USER')}...")
                time.sleep(2) # Simula processamento
                
                # 2. Envio de Status e Espera do ACK
                res_ack = self.comunicar({"STATUS": "OK", "TASK": "QUERY", "WORKER_UUID": self.uuid})
                if res_ack and res_ack.get("STATUS") == "ACK":
                    print("[SUCESSO] Ciclo concluído com ACK!")
            else:
                print("[*] Nenhuma tarefa disponível. Aguardando...")
            
            time.sleep(4)

    def start(self):
        # Dispara o Heartbeat em uma Thread separada e roda as tarefas na principal
        threading.Thread(target=self.loop_heartbeat, daemon=True).start()
        self.loop_tarefas()

if __name__ == "__main__":
    WorkerSprint2().start()
import socket
import threading
import json
import time

class MasterSprint2:
    def __init__(self, host='127.0.0.1', port=5000):
        self.host = host
        self.port = port
        self.task_queue = [] # Fila de tarefas simulada
        self.lock = threading.Lock()

    def start(self):
        # Thread para alimentar a fila a cada 5 segundos
        threading.Thread(target=self._simular_carga, daemon=True).start()

        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((self.host, self.port))
        server.listen(5)
        print(f"[*] Master Sprint 2 ONLINE em {self.host}:{self.port}")

        while True:
            conn, addr = server.accept()
            threading.Thread(target=self.handle_client, args=(conn,), daemon=True).start()

    def _simular_carga(self):
        cont = 1
        while True:
            with self.lock:
                if len(self.task_queue) < 5:
                    self.task_queue.append({"TASK": "QUERY", "USER": f"Aluno_{cont}"})
                    cont += 1
            time.sleep(5)

    def handle_client(self, conn):
        buffer = ""
        try:
            while True:
                data = conn.recv(1024).decode('utf-8')
                if not data: break
                buffer += data
                while "\n" in buffer:
                    line, buffer = buffer.split("\n", 1)
                    if line.strip():
                        self.processar_protocolo(conn, line)
        except Exception:
            pass
        finally:
            conn.close()

    def processar_protocolo(self, conn, msg_str):
        payload = json.loads(msg_str)
        
        # Reaproveita Sprint 1
        if payload.get("TASK") == "HEARTBEAT":
            res = {"SERVER_UUID": "Master_A", "TASK": "HEARTBEAT", "RESPONSE": "ALIVE"}
            conn.sendall((json.dumps(res) + "\n").encode('utf-8'))
            return

        # Apresentação do Worker (Sprint 2)
        if payload.get("WORKER") == "ALIVE":
            w_id = payload.get("WORKER_UUID")
            print(f"[FARM] Worker {w_id} se apresentou.")
            with self.lock:
                task = self.task_queue.pop(0) if self.task_queue else {"TASK": "NO_TASK"}
            conn.sendall((json.dumps(task) + "\n").encode('utf-8'))
            return

        # Confirmação do Status da Tarefa (Sprint 2)
        if "STATUS" in payload:
            w_id = payload.get("WORKER_UUID")
            print(f"[LOG PERSISTÊNCIA] Worker {w_id} reportou STATUS: {payload.get('STATUS')}")
            ack = {"STATUS": "ACK", "WORKER_UUID": w_id}
            conn.sendall((json.dumps(ack) + "\n").encode('utf-8'))
            return

if __name__ == "__main__":
    MasterSprint2().start()
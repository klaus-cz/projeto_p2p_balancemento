import socket
import threading
import json

class MasterSprint1:
    def __init__(self, host='127.0.0.1', port=5000):
        self.host = host
        self.port = port

    def start(self):
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((self.host, self.port))
        server.listen(5)
        print(f"[*] Master Sprint 1 ONLINE em {self.host}:{self.port}")

        while True:
            conn, addr = server.accept()
            # Concorrência obrigatória: cada conexão ganha uma Thread
            threading.Thread(target=self.handle_worker, args=(conn,), daemon=True).start()

    def handle_worker(self, conn):
        buffer = ""
        try:
            while True:
                data = conn.recv(1024).decode('utf-8')
                if not data: break
                buffer += data
                while "\n" in buffer:
                    line, buffer = buffer.split("\n", 1)
                    if line.strip():
                        payload = json.loads(line)
                        # Validação do Heartbeat
                        if payload.get("TASK") == "HEARTBEAT":
                            response = {"SERVER_UUID": "Master_A", "TASK": "HEARTBEAT", "RESPONSE": "ALIVE"}
                            conn.sendall((json.dumps(response) + "\n").encode('utf-8'))
        except Exception:
            pass
        finally:
            conn.close()

if __name__ == "__main__":
    MasterSprint1().start()
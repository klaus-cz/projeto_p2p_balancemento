import socket
import json
import time

class WorkerSprint1:
    def __init__(self, host='127.0.0.1', port=5000):
        self.host = host
        self.port = port

    def disparar_heartbeat(self):
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(5.0) # Regra crítica: Timeout de 5s
            sock.connect((self.host, self.port))
            
            payload = {"SERVER_UUID": "Master_A", "TASK": "HEARTBEAT"}
            sock.sendall((json.dumps(payload) + "\n").encode('utf-8'))
            
            buffer = ""
            while "\n" not in buffer:
                data = sock.recv(1024).decode('utf-8')
                if not data: break
                buffer += data
            sock.close()
            
            if "\n" in buffer:
                line, _ = buffer.split("\n", 1)
                res = json.loads(line)
                print(f"[LOG] Status impresso: {res.get('RESPONSE')} (Confirmado por {res.get('SERVER_UUID')})")
        except Exception:
            print("[LOG] Status impresso: OFFLINE - Tentando Reconectar no próximo ciclo")

    def run(self):
        print("[*] Worker Sprint 1 iniciado. Enviando a cada 30 segundos...")
        while True:
            self.disparar_heartbeat()
            time.sleep(30) # Intervalo oficial do projeto

if __name__ == "__main__":
    WorkerSprint1().run()
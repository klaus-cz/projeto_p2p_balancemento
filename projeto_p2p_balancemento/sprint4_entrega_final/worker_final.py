import socket
import json
import time
import random
import threading

class WorkerFinal:
    def __init__(self, master_host='127.0.0.1', master_port=5000, worker_uuid='Worker_A1', origem_master=None):
        self.master_host = master_host
        self.master_port = master_port
        self.worker_uuid = worker_uuid
        self.origem_master = origem_master 

    def _comunicar_com_master(self, payload_dict):
        """Abre conexão, envia mensagem terminando em \\n e captura o retorno estrito"""
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(5.0) # Regra estrita de Timeout de 5s do documento
            sock.connect((self.master_host, self.master_port))
            
            msg = json.dumps(payload_dict) + "\n"
            sock.sendall(msg.encode('utf-8'))
            
            buffer = ""
            while "\n" not in buffer:
                data = sock.recv(1024).decode('utf-8')
                if not data: break
                buffer += data
                
            sock.close()
            if "\n" in buffer:
                return json.loads(buffer.split("\n")[0])
        except Exception:
            pass
        return None

    def _loop_heartbeat_sprint1(self):
        """Mantém a rotina de verificação de atividade ativa a cada 30 segundos (Sprint 1)"""
        while True:
            hb_payload = {"SERVER_UUID": "Master_A", "TASK": "HEARTBEAT"}
            resposta = self._comunicar_com_master(hb_payload)
            
            if resposta and resposta.get("RESPONSE") == "ALIVE":
                print(f"[HB LOG] Status: ALIVE (Confirmado pelo Master)")
            else:
                print(f"[HB LOG] Status: OFFLINE - Tentando Reconectar...")
            time.sleep(30)

    def _loop_ciclo_tarefas_sprint2(self):
        """Executa consecutivamente pedidos de tarefas, processamentos e envio de ACK"""
        while True:
            # Apresentação Inicial
            presentation = {"WORKER": "ALIVE", "WORKER_UUID": self.worker_uuid}
            if self.origem_master:
                presentation["SERVER_UUID"] = self.origem_master
                
            resposta_tarefa = self._comunicar_com_master(presentation)
            
            if resposta_tarefa:
                task_type = resposta_tarefa.get("TASK")
                
                if task_type == "QUERY":
                    usuario = resposta_tarefa.get("USER")
                    print(f"[TAREFA] Processando Query recebida para o usuário: {usuario}")
                    
                    # Simulação de carga computacional (sleep aleatório)
                    time.sleep(random.uniform(1.0, 2.5))
                    
                    # Envia Reporte de Status de Conclusão
                    status_payload = {
                        "STATUS": "OK", 
                        "TASK": "QUERY", 
                        "WORKER_UUID": self.uuid
                    }
                    ack_resposta = self._comunicar_com_master(status_payload)
                    if ack_resposta and ack_resposta.get("STATUS") == "ACK":
                        print("[SUCESSO] Tarefa concluída e liberada com ACK pelo Master.")
                        
                elif task_type == "NO_TASK":
                    print("[INFO] Fila vazia no Master. Aguardando trabalho...")
            
            time.sleep(4)

    def run(self):
        # Dispara o Heartbeat (Sprint 1) em paralelo e assume o ciclo de processamentos
        threading.Thread(target=self._loop_heartbeat_sprint1, daemon=True).start()
        print(f"[*] {self.worker_uuid} operacional executando rotinas integradas.")
        self._loop_ciclo_tarefas_sprint2()

if __name__ == "__main__":
    worker = WorkerFinal(worker_uuid="Worker_klaus")
    worker.run()
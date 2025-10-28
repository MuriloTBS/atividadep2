import pika
import json
import os
import time
import signal
import sys

class RabbitMQConsumer:
    def __init__(self):
        self.RABBITMQ_HOST = os.getenv('RABBITMQ_HOST', 'rabbitmq')
        self.RABBITMQ_QUEUE = os.getenv('RABBITMQ_QUEUE', 'message_queue')
        self.connection = None
        self.channel = None
        self.shutdown = False
        
        # Configurar handler para SIGTERM
        signal.signal(signal.SIGTERM, self.signal_handler)
        signal.signal(signal.SIGINT, self.signal_handler)

    def signal_handler(self, signum, frame):
        print(f"\nRecebido sinal {signum}. Finalizando consumidor...")
        self.shutdown = True
        if self.connection:
            self.connection.close()

    def connect(self):
        """Conecta ao RabbitMQ com retry"""
        print("Iniciando consumidor RabbitMQ...")
        
        while not self.shutdown:
            try:
                self.connection = pika.BlockingConnection(
                    pika.ConnectionParameters(
                        host=self.RABBITMQ_HOST,
                        connection_attempts=5,
                        retry_delay=5
                    )
                )
                self.channel = self.connection.channel()
                
                # Declara a fila como durável
                self.channel.queue_declare(
                    queue=self.RABBITMQ_QUEUE, 
                    durable=True
                )
                
                print("Conectado ao RabbitMQ!")
                return True
                
            except Exception as e:
                print(f"Falha ao conectar no RabbitMQ: {e}. Tentando novamente em 5s...")
                time.sleep(5)
        
        return False

    def message_callback(self, ch, method, properties, body):
        """Callback para processar mensagens recebidas"""
        try:
            message_data = json.loads(body)
            print("\n" + "="*60)
            print("NOVA MENSAGEM RECEBIDA:")
            print(f"Nome: {message_data.get('nome', 'N/A')}")
            print(f"Texto: {message_data.get('texto', 'N/A')}")
            print(f"Timestamp: {time.strftime('%Y-%m-%d %H:%M:%S')}")
            print("="*60)
            
            # Confirma o processamento da mensagem
            ch.basic_ack(delivery_tag=method.delivery_tag)
            
        except json.JSONDecodeError as e:
            print(f"Erro ao decodificar JSON: {e}")
            # Rejeita a mensagem corrompida
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        except Exception as e:
            print(f"Erro ao processar mensagem: {e}")
            # Rejeita a mensagem para reprocessamento
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

    def start_consuming(self):
        """Inicia o consumo de mensagens"""
        if not self.connect():
            return

        # Configura QoS para processar uma mensagem por vez
        self.channel.basic_qos(prefetch_count=1)
        
        # Configura o consumidor
        self.channel.basic_consume(
            queue=self.RABBITMQ_QUEUE,
            on_message_callback=self.message_callback,
            auto_ack=False  # Confirmação manual
        )
        
        print("Consumidor aguardando mensagens...")
        print("Acesse http://localhost:8000/docs para testar a API")
        print("Pressione CTRL+C para parar\n")

        try:
            while not self.shutdown:
                try:
                    # Processa mensagens por um tempo limitado
                    self.connection.process_data_events(time_limit=1)
                except Exception as e:
                    if not self.shutdown:
                        print(f"Erro no processamento: {e}. Reconectando...")
                        if not self.connect():
                            break
                
        except KeyboardInterrupt:
            print("\n Consumidor interrompido pelo usuário!")
        finally:
            self.cleanup()

    def cleanup(self):
        """Limpeza de recursos"""
        try:
            if self.connection and not self.connection.is_closed:
                self.connection.close()
                print("Conexão fechada.")
        except Exception as e:
            print(f"Erro ao fechar conexão: {e}")

def main():
    consumer = RabbitMQConsumer()
    consumer.start_consuming()

if __name__ == "__main__":
    main()
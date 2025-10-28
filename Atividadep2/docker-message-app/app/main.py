from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import pika
import json
import os

app = FastAPI(title="Message API")

# Modelo de dados para a mensagem
class Message(BaseModel):
    nome: str
    texto: str

# Configuração do RabbitMQ
RABBITMQ_HOST = os.getenv('RABBITMQ_HOST', 'rabbitmq')
RABBITMQ_QUEUE = 'message_queue'

def get_rabbitmq_connection():
    """Estabelece conexão com RabbitMQ"""
    try:
        connection = pika.BlockingConnection(
            pika.ConnectionParameters(host=RABBITMQ_HOST)
        )
        return connection
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Erro ao conectar com RabbitMQ: {str(e)}")

@app.on_event("startup")
async def startup_event():
    """Garante que a fila existe ao iniciar a aplicação"""
    try:
        connection = get_rabbitmq_connection()
        channel = connection.channel()
        channel.queue_declare(queue=RABBITMQ_QUEUE, durable=True)
        connection.close()
        print("✅ Fila RabbitMQ criada/verificada com sucesso!")
    except Exception as e:
        print(f"❌ Erro ao configurar fila RabbitMQ: {e}")

@app.get("/")
async def root():
    return {"message": "API de Mensagens com RabbitMQ", "status": "online"}

@app.post("/enviar")
async def enviar_mensagem(message: Message):
    """
    Endpoint para enviar mensagens para a fila RabbitMQ
    """
    try:
        # Converte a mensagem para JSON
        message_data = message.dict()
        
        # Conecta ao RabbitMQ e envia a mensagem
        connection = get_rabbitmq_connection()
        channel = connection.channel()
        
        channel.basic_publish(
            exchange='',
            routing_key=RABBITMQ_QUEUE,
            body=json.dumps(message_data),
            properties=pika.BasicProperties(
                delivery_mode=2,  # torna a mensagem persistente
            )
        )
        
        connection.close()
        
        return {
            "status": "sucesso",
            "mensagem": "Mensagem enviada para a fila",
            "dados": message_data
        }
        
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Erro ao enviar mensagem: {str(e)}")

@app.get("/health")
async def health_check():
    """Endpoint para verificar saúde da aplicação"""
    try:
        connection = get_rabbitmq_connection()
        connection.close()
        return {"status": "healthy", "rabbitmq": "connected"}
    except Exception as e:
        return {"status": "unhealthy", "rabbitmq": "disconnected", "error": str(e)}
        
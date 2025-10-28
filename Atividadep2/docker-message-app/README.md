# 1. Criar e executar os containers
docker-compose up -d --build

# 2. Verificar status
docker-compose ps

# 3. Testar a API
curl -X POST "http://localhost:8000/enviar" \
  -H "Content-Type: application/json" \
  -d '{"nome": "Maria", "texto": "Teste da mensagem corrigida!"}'

# 4. Ver logs do consumer
docker-compose logs rabbitmq-consumer -f

# 5. Acessar interface web
# FastAPI Docs: http://localhost:8000/docs
# RabbitMQ Admin: http://localhost:15672 (guest/guest)
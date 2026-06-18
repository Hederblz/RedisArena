#!/bin/bash
echo "⏳ Aguardando os nós do Redis subirem..."
sleep 5

echo "🔗 Criando o Redis Cluster..."
docker exec redis-node-1 redis-cli --cluster create \
  127.0.0.1:6381 \
  127.0.0.1:6382 \
  127.0.0.1:6383 \
  127.0.0.1:6384 \
  127.0.0.1:6385 \
  127.0.0.1:6386 \
  --cluster-replicas 1 --cluster-yes

echo ""
echo "✅ Cluster criado! Verificando status..."
echo ""
docker exec redis-node-1 redis-cli -p 6381 cluster info
echo ""
docker exec redis-node-1 redis-cli -p 6381 cluster nodes
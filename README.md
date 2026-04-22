# samp-py-realtime-chat-rabbitmq

Python equivalent of `maz/nodejs/samp-node-realtime-chat-rabbitmq`.

Features:
- WebSockets (join/message/history)
- JWT auth (query param `token=` or `Authorization: Bearer ...`)
- RabbitMQ fanout (optional; if configured, messages are published so multiple instances can deliver)
- Append-only JSONL persistence (`chat_messages.jsonl`)

## Run
```powershell
cd maz\python\samp-py-realtime-chat-rabbitmq
python -m venv .venv
.\.venv\Scripts\pip install -r requirements.txt
$env:JWT_SECRET="dev-secret"
# optional
# $env:RABBITMQ_URL="amqp://guest:guest@localhost:5672/"
.\.venv\Scripts\python -m app.main
```

## WebSocket
Connect:
- `ws://localhost:3000/ws?token=<JWT>`

Messages:
- `{ "type": "join", "roomId": "room-1" }`
- `{ "type": "message", "roomId": "room-1", "text": "hello" }`
- `{ "type": "history", "roomId": "room-1", "limit": 20 }`

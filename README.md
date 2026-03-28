# PL2 Chat App

Rust async TCP chat server+client.

## Запуск

### Сервер

```bash
cargo run -- server --port 8080
```

### Клиент

```bash
cargo run -- client --address 127.0.0.1:8080 --username Alice
```

## Описание

- Сервер слушает порт, принимает клиентов и ретранслирует сообщения всем подключенным.
- Клиент читает stdin и отправляет на сервер.
- Подсветка сообщений, содержащих `@username`.

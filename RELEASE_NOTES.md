# Nibiru Xtreme 0.3.6

## Português brasileiro

- A retomada HTTP confere o total de bytes indicado pelo servidor mesmo quando a resposta não inclui Content-Length. Uma desconexão antes do primeiro byte deixa o destino livre para outra tentativa.
- A gravação e a limpeza de arquivos parciais usam o mesmo bloqueio de destino.
- A interface RPC rejeita limites inválidos e informa os recursos disponíveis, as tentativas de reconexão, os intervalos por conexão e a estimativa de tempo restante.

## English

- Resumed HTTP downloads check the full size from Content-Range even without Content-Length. Disconnects before the first byte no longer leave an empty file blocking retries.
- Writers and partial file cleanup share the same destination lock.
- RPC rejects invalid limits and reports capabilities, retries, worker ranges and estimated time remaining.

## 简体中文

- HTTP 续传在缺少 Content-Length 时仍会根据 Content-Range 验证文件大小。收到首字节前断开连接不会留下阻止重试的空文件。
- 写入与清理临时文件共用目标文件锁。
- RPC 拒绝无效限速设置，并提供功能、重试、分段和剩余时间估算信息。
